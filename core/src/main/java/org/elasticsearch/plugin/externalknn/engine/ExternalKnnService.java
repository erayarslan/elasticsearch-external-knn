/*
 * Copyright 2026 Eray Arslan and contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.elasticsearch.plugin.externalknn.engine;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.SecureSettings;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.externalknn.es.ExternalScoreQueryBuilder;
import org.elasticsearch.plugin.externalknn.es.ShardCancellationContext;
import org.elasticsearch.plugin.externalknn.es.ShardPartitioner;
import org.elasticsearch.plugin.externalknn.model.ExecutionMode;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.KnnSearchRequest;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;
import org.elasticsearch.plugin.externalknn.model.ShardContext;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;
import org.elasticsearch.plugin.externalknn.spi.DriverContext;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryValidationException;
import org.elasticsearch.plugin.externalknn.spi.DriverRegistry;
import org.elasticsearch.plugin.externalknn.spi.KnnDriver;
import org.elasticsearch.plugin.externalknn.spi.KnnDriverFactory;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.threadpool.ThreadPool;

import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Node-level lifecycle component managing named external KNN providers ({@link KnnDriver} instances),
 * dynamic cluster settings updates, keystore credential reloads, Murmur3 shard partitioning, and
 * RFC 7234 / {@code X-External-Knn-Degraded} degradation headers.
 */
public class ExternalKnnService extends AbstractLifecycleComponent {

    private static final Logger logger = LogManager.getLogger(ExternalKnnService.class);

    public static final String EXECUTOR_NAME = "external_knn";

    public static final String SELECTOR_EXECUTOR_NAME = "external_knn_selector";

    // Keep the existing limit on configured Redis providers. A full replacement can temporarily
    // double the number of live selectors while requests on the previous providers finish.
    private static final int RESERVED_CALLBACK_THREADS = 3;

    public static int selectorPoolSize(int workerThreads) {
        return 2 * Math.min(ExternalKnnSettings.MAX_PROVIDERS, Math.max(1, workerThreads - RESERVED_CALLBACK_THREADS));
    }

    /** Minimum grace window before forcing close on a retired provider with active in-flight searches. */
    private static final long MIN_PROVIDER_RETIRE_GRACE_MS = 5_000L;
    private static final long PROVIDER_RETIRE_TIMEOUT_MARGIN_MS = 2_000L;

    /** Standard RFC 7234 HTTP Warning response header emitted on graceful degradation. */
    public static final String WARNING_HEADER = "Warning";
    /** Machine-readable response header flag ({@code "true"}) emitted when {@code external_knn} degrades. */
    public static final String DEGRADED_HEADER = "X-External-Knn-Degraded";
    /** Sanitized degradation reason header emitted alongside {@link #DEGRADED_HEADER}. */
    public static final String DEGRADED_REASON_HEADER = "X-External-Knn-Degraded-Reason";
    private static final int MAX_DEGRADED_REASON_HEADERS = 3;
    private static final int MAX_DEGRADED_REASON_LENGTH = 512;

    /**
     * Owned, reference-counted in-memory snapshot of registered {@code external_knn} keystore entries.
     *
     * <p>Elasticsearch closes its {@code KeyStoreWrapper} immediately after node bootstrap and after
     * {@code ReloadablePlugin.reload(Settings)}. Snapshotting registered secure entries into an owned
     * buffer ensures subsequent dynamic {@code PUT /_cluster/settings} updates, dynamic provider creation,
     * and multi-provider reload rollbacks never fail with {@code IllegalStateException("Keystore is closed")},
     * while deterministically zeroing secret {@code char[]} buffers upon rotation or node shutdown.
     */
    private static final class SecureSettingsSnapshot implements SecureSettings {
        private final Map<String, char[]> entries;
        private final Set<String> keyNames;
        private final AtomicInteger refCount = new AtomicInteger(1);
        private final Settings settingsView;

        SecureSettingsSnapshot(Map<String, char[]> copiedEntries) {
            this.entries = Collections.unmodifiableMap(copiedEntries);
            this.keyNames = Collections.unmodifiableSet(this.entries.keySet());
            this.settingsView = Settings.builder().setSecureSettings(this).build();
        }

        static SecureSettingsSnapshot empty() {
            return new SecureSettingsSnapshot(Map.of());
        }

        Settings asSettings() {
            return settingsView;
        }

        boolean tryRetain() {
            while (true) {
                int cur = refCount.get();
                if (cur <= 0) {
                    return false;
                }
                if (refCount.compareAndSet(cur, cur + 1)) {
                    return true;
                }
            }
        }

        void release() {
            while (true) {
                int cur = refCount.get();
                if (cur <= 0) {
                    return;
                }
                if (refCount.compareAndSet(cur, cur - 1)) {
                    if (cur == 1) {
                        for (char[] chars : entries.values()) {
                            Arrays.fill(chars, '\0');
                        }
                    }
                    return;
                }
            }
        }

        @Override
        public boolean isLoaded() {
            return refCount.get() > 0;
        }

        @Override
        public Set<String> getSettingNames() {
            return keyNames;
        }

        @Override
        public SecureString getString(String setting) {
            if (refCount.get() <= 0) {
                throw new IllegalStateException("ExternalKnn secure settings snapshot is closed");
            }
            char[] chars = entries.get(setting);
            return chars != null ? new SecureString(chars.clone()) : null;
        }

        @Override
        public InputStream getFile(String setting) throws GeneralSecurityException {
            throw new GeneralSecurityException("Secure file settings are not supported by external_knn");
        }

        @Override
        public byte[] getSHA256Digest(String setting) throws GeneralSecurityException {
            if (refCount.get() <= 0) {
                throw new IllegalStateException("ExternalKnn secure settings snapshot is closed");
            }
            char[] chars = entries.get(setting);
            if (chars == null) {
                return null;
            }
            ByteBuffer bb = StandardCharsets.UTF_8.encode(CharBuffer.wrap(chars));
            byte[] bytes = new byte[bb.remaining()];
            bb.get(bytes);
            try {
                return MessageDigest.getInstance("SHA-256").digest(bytes);
            } finally {
                Arrays.fill(bytes, (byte) 0);
                if (bb.hasArray()) {
                    Arrays.fill(bb.array(), (byte) 0);
                }
            }
        }

        @Override
        public void close() {
            release();
        }

        @Override
        public void writeTo(StreamOutput out) {
            throw new UnsupportedOperationException("SecureSettingsSnapshot is in-memory only");
        }
    }

    /**
     * Active provider entry holding its live {@link KnnDriver}, last applied plain settings,
     * optional per-provider policy overrides, and dispatch reference count for graceful retirement.
     */
    public static final class ManagedProvider {
        private final String name;
        private final String type;
        private final KnnDriver driver;
        private volatile Boolean fallbackOnErrorOverride;
        private volatile ExecutionMode executionModeOverride;
        private volatile Settings appliedSettings;
        private final AtomicInteger activeDispatches = new AtomicInteger(0);
        private final AtomicBoolean retired = new AtomicBoolean(false);
        private final AtomicBoolean closeInitiated = new AtomicBoolean(false);
        private volatile Runnable onDrained;

        ManagedProvider(
            String name,
            String type,
            KnnDriver driver,
            @Nullable Boolean fallbackOnErrorOverride,
            @Nullable ExecutionMode executionModeOverride,
            Settings appliedSettings
        ) {
            this.name = Objects.requireNonNull(name, "name must not be null");
            this.type = Objects.requireNonNull(type, "type must not be null");
            this.driver = Objects.requireNonNull(driver, "driver must not be null");
            this.fallbackOnErrorOverride = fallbackOnErrorOverride;
            this.executionModeOverride = executionModeOverride;
            this.appliedSettings = Objects.requireNonNull(appliedSettings, "appliedSettings must not be null");
        }

        public String name() {
            return name;
        }

        public String type() {
            return type;
        }

        public KnnDriver driver() {
            return driver;
        }

        @Nullable
        public Boolean fallbackOnErrorOverride() {
            return fallbackOnErrorOverride;
        }

        @Nullable
        public ExecutionMode executionModeOverride() {
            return executionModeOverride;
        }

        Settings appliedSettings() {
            return appliedSettings;
        }

        void updateOverridesAndSettings(
            @Nullable Boolean fallbackOverride,
            @Nullable ExecutionMode modeOverride,
            Settings newAppliedSettings
        ) {
            this.fallbackOnErrorOverride = fallbackOverride;
            this.executionModeOverride = modeOverride;
            this.appliedSettings = newAppliedSettings;
        }

        boolean tryAcquireDispatch() {
            while (true) {
                if (retired.get()) {
                    return false;
                }
                int cur = activeDispatches.get();
                if (activeDispatches.compareAndSet(cur, cur + 1)) {
                    if (retired.get()) {
                        releaseDispatch();
                        return false;
                    }
                    return true;
                }
            }
        }

        void releaseDispatch() {
            int remaining = activeDispatches.decrementAndGet();
            if (remaining == 0 && retired.get()) {
                triggerCloseOnce();
            }
        }

        void markRetired(Runnable onDrained) {
            this.onDrained = onDrained;
            retired.set(true);
            if (activeDispatches.get() == 0) {
                triggerCloseOnce();
            }
        }

        void markClosedWithoutCallback() {
            this.onDrained = null;
            retired.set(true);
            closeInitiated.set(true);
        }

        void forceCloseNow() {
            retired.set(true);
            triggerCloseOnce();
        }

        boolean isCloseInitiated() {
            return closeInitiated.get();
        }

        private void triggerCloseOnce() {
            if (closeInitiated.compareAndSet(false, true)) {
                Runnable cb = this.onDrained;
                if (cb != null) {
                    cb.run();
                }
            }
        }
    }

    /**
     * Result of searching an external KNN provider and partitioning into {@link ExternalScoreQueryBuilder},
     * including an optional partial-failure/coverage message.
     */
    public record PartitionResult(ExternalScoreQueryBuilder scoreQuery, @Nullable String partialFailureMessage) {}

    private final DriverRegistry driverRegistry;
    private final List<AffixSetting<?>> dynamicAffixSettings;
    private final List<AffixSetting<SecureString>> secureAffixSettings;
    private final Settings nodeSettings;
    private final int maxWorkerThreads;
    private final int maxRedisProviders;
    private final AtomicReference<SecureSettingsSnapshot> latestSecureSnapshot;
    @Nullable
    private final DriverContext driverContext;
    private final Executor retirementExecutor;
    private final Supplier<ClusterState> clusterStateSupplier;
    @Nullable
    private final ThreadContext threadContext;
    private final AtomicReference<String> defaultProvider;
    private final AtomicBoolean fallbackOnError;
    private final AtomicReference<ExecutionMode> executionMode;
    private final ConcurrentHashMap<String, ManagedProvider> providers = new ConcurrentHashMap<>();
    private final Set<ManagedProvider> retiringProviders = ConcurrentHashMap.newKeySet();
    private final Set<ScheduledFuture<?>> retirementFutures = ConcurrentHashMap.newKeySet();
    private final Object providerLifecycleLock = new Object();
    private final AtomicBoolean stopped = new AtomicBoolean(false);

    public ExternalKnnService(
        Settings settings,
        ClusterService clusterService,
        ThreadPool threadPool,
        DriverRegistry driverRegistry
    ) {
        this(settings, clusterService, threadPool, driverRegistry, null);
    }

    public ExternalKnnService(
        Settings settings,
        ClusterService clusterService,
        ThreadPool threadPool,
        DriverRegistry driverRegistry,
        @Nullable Executor sharedBoundedSelectorExecutor
    ) {
        Objects.requireNonNull(settings, "settings must not be null");
        Objects.requireNonNull(clusterService, "clusterService must not be null");
        Objects.requireNonNull(threadPool, "threadPool must not be null");
        this.driverRegistry = Objects.requireNonNull(driverRegistry, "driverRegistry must not be null");
        this.dynamicAffixSettings = ExternalKnnSettings.getDynamicProviderAffixSettings(driverRegistry);
        this.secureAffixSettings = ExternalKnnSettings.getSecureProviderAffixSettings(driverRegistry);
        this.nodeSettings = settings;
        this.maxWorkerThreads = resolveMaxWorkerThreads(threadPool, settings);
        this.latestSecureSnapshot = new AtomicReference<>(snapshotSecureSettings(settings));
        // Leave at least two workers for callbacks even when DNS lookups block.
        int sharedDnsPermits = Math.max(1, Math.min(8, this.maxWorkerThreads - 2));
        this.retirementExecutor = threadPool.generic();
        ThreadPool.Info selectorPool = threadPool.info(SELECTOR_EXECUTOR_NAME);
        // Embedders with only the original pool must also isolate long-running selectors.
        Executor workers = selectorPool == null ? threadPool.generic() : threadPool.executor(EXECUTOR_NAME);
        int selectorLimit = selectorPool == null ? maxWorkerThreads : selectorPool.getMax();
        Executor boundedSelectors;
        if (sharedBoundedSelectorExecutor != null) {
            boundedSelectors = sharedBoundedSelectorExecutor;
        } else {
            Executor selectors;
            if (selectorPool != null) {
                selectors = threadPool.executor(SELECTOR_EXECUTOR_NAME);
            } else if (threadPool.info(EXECUTOR_NAME) != null) {
                selectors = threadPool.executor(EXECUTOR_NAME);
            } else {
                selectors = threadPool.generic();
            }
            boundedSelectors = boundedSelectorExecutor(selectors, Math.max(1, selectorLimit));
        }
        // Reserve 2x selector slot headroom for live provider hot-swap overlaps when selector pool is configured.
        int selectorBackedLimit = selectorPool != null ? Math.max(1, selectorLimit / 2) : selectorLimit;
        this.maxRedisProviders = Math.min(selectorBackedLimit, Math.max(0, maxWorkerThreads - RESERVED_CALLBACK_THREADS));
        this.driverContext = new DriverContext(
            workers,
            threadPool.getThreadContext(),
            threadPool.scheduler(),
            this.maxWorkerThreads,
            new Semaphore(sharedDnsPermits),
            boundedSelectors
        );
        this.clusterStateSupplier = clusterService::state;
        this.threadContext = threadPool.getThreadContext();
        this.defaultProvider = new AtomicReference<>(ExternalKnnSettings.DEFAULT_PROVIDER.get(settings));
        this.fallbackOnError = new AtomicBoolean(ExternalKnnSettings.FALLBACK_ON_ERROR.get(settings));
        this.executionMode = new AtomicReference<>(ExternalKnnSettings.EXECUTION_MODE.get(settings));

        try {
            initializeNodeProviders(settings);

            ClusterSettings clusterSettings = clusterService.getClusterSettings();
            clusterSettings.addSettingsUpdateConsumer(ExternalKnnSettings.DEFAULT_PROVIDER, defaultProvider::set);
            clusterSettings.addSettingsUpdateConsumer(ExternalKnnSettings.FALLBACK_ON_ERROR, fallbackOnError::set);
            clusterSettings.addSettingsUpdateConsumer(ExternalKnnSettings.EXECUTION_MODE, executionMode::set);
            // Single atomic batch consumer validates and reconciles ALL provider namespaces in deterministic
            // phase order (removals -> in-place updates & redis->non-redis -> additions & non-redis->redis),
            // preventing HashMap apply-order drops when replacing providers at MAX_PROVIDERS or maxRedisProviders.
            clusterSettings.addSettingsUpdateConsumer(
                this::applyAllProviderUpdates,
                dynamicAffixSettings,
                this::validateAllProviderUpdates
            );
        } catch (Throwable t) {
            closeAllProviders();
            releaseSecureSnapshot();
            throw t;
        }
    }

    /**
     * Constructor for unit tests with pre-built drivers and custom cluster state supplier.
     */
    public ExternalKnnService(
        DriverRegistry driverRegistry,
        Map<String, KnnDriver> initialDrivers,
        @Nullable String defaultProvider,
        Supplier<ClusterState> clusterStateSupplier,
        @Nullable ThreadContext threadContext
    ) {
        this.driverRegistry = Objects.requireNonNull(driverRegistry, "driverRegistry must not be null");
        this.dynamicAffixSettings = ExternalKnnSettings.getDynamicProviderAffixSettings(driverRegistry);
        this.secureAffixSettings = ExternalKnnSettings.getSecureProviderAffixSettings(driverRegistry);
        this.nodeSettings = Settings.EMPTY;
        this.maxWorkerThreads = DriverContext.DEFAULT_MAX_WORKER_THREADS;
        this.maxRedisProviders = ExternalKnnSettings.MAX_PROVIDERS;
        this.latestSecureSnapshot = new AtomicReference<>(SecureSettingsSnapshot.empty());
        this.driverContext = null;
        this.retirementExecutor = Runnable::run;
        this.clusterStateSupplier = Objects.requireNonNull(clusterStateSupplier, "clusterStateSupplier must not be null");
        this.threadContext = threadContext;
        this.defaultProvider = new AtomicReference<>(defaultProvider != null ? defaultProvider : "");
        this.fallbackOnError = new AtomicBoolean(true);
        this.executionMode = new AtomicReference<>(ExecutionMode.COORDINATOR);
        for (Map.Entry<String, KnnDriver> entry : initialDrivers.entrySet()) {
            String name = entry.getKey();
            QueryValidation.validateProviderName("provider", name);
            KnnDriver driver = Objects.requireNonNull(entry.getValue(), "driver must not be null");
            this.providers.put(name, new ManagedProvider(name, driver.type(), driver, null, null, Settings.EMPTY));
        }
    }

    /**
     * Creates a single shared bounded selector {@link Executor} guarding the {@code external_knn_selector}
     * pool with one {@link Semaphore} across both {@link ExternalKnnService} and
     * {@code ExternalRescoreService}, preventing over-admission and silent unbounded queuing.
     */
    public static Executor createSharedBoundedSelectorExecutor(ThreadPool threadPool, Settings settings) {
        ThreadPool.Info selectorPool = threadPool.info(SELECTOR_EXECUTOR_NAME);
        int maxWorkers = resolveMaxWorkerThreads(threadPool, settings);
        Executor selectors;
        int selectorLimit;
        if (selectorPool != null) {
            selectors = threadPool.executor(SELECTOR_EXECUTOR_NAME);
            selectorLimit = Math.max(1, selectorPool.getMax());
        } else if (threadPool.info(EXECUTOR_NAME) != null) {
            selectors = threadPool.executor(EXECUTOR_NAME);
            selectorLimit = Math.max(1, maxWorkers);
        } else {
            selectors = threadPool.generic();
            selectorLimit = Math.max(1, maxWorkers);
        }
        return boundedSelectorExecutor(selectors, selectorLimit);
    }

    private SecureSettingsSnapshot snapshotSecureSettings(Settings source) {
        Map<String, char[]> copied = new HashMap<>();
        try {
            for (AffixSetting<SecureString> affix : secureAffixSettings) {
                Set<String> namespaces = affix.getNamespaces(source);
                for (String ns : namespaces) {
                    Setting<SecureString> concrete = affix.getConcreteSettingForNamespace(ns);
                    if (concrete.exists(source) == false) {
                        continue;
                    }
                    try (SecureString val = concrete.get(source)) {
                        if (val != null) {
                            copied.put(concrete.getKey(), val.getChars().clone());
                        }
                    }
                }
            }
            return new SecureSettingsSnapshot(copied);
        } catch (Throwable t) {
            for (char[] chars : copied.values()) {
                Arrays.fill(chars, '\0');
            }
            throw t;
        }
    }

    @Nullable
    private SecureSettingsSnapshot retainLatestSecureSnapshot() {
        while (true) {
            SecureSettingsSnapshot snap = latestSecureSnapshot.get();
            if (snap == null) {
                return null;
            }
            if (snap.tryRetain()) {
                return snap;
            }
        }
    }

    private void releaseSecureSnapshot() {
        SecureSettingsSnapshot prev = latestSecureSnapshot.getAndSet(null);
        if (prev != null) {
            prev.release();
        }
    }

    private void initializeNodeProviders(Settings startupSettings) {
        // Discover ONLY from plain dynamic provider settings — never from SecureSettings (keystore)
        // or node-only static tuning settings — so dynamic cluster providers with pre-staged keystore
        // secrets or node-level tuning never crash node startup before cluster state recovery.
        Set<String> namespaces = discoverDynamicProviderNamespaces(startupSettings);
        validateProviderCountAndThreadHeadroom(namespaces, startupSettings);

        SecureSettingsSnapshot snap = retainLatestSecureSnapshot();
        Settings secureView = snap != null ? snap.asSettings() : Settings.EMPTY;
        try {
            synchronized (providerLifecycleLock) {
                List<KnnDriver> created = new ArrayList<>();
                try {
                    for (String name : namespaces) {
                        QueryValidation.validateProviderName("provider", name);
                        Settings providerSlice = extractPlainDynamicProviderSettings(startupSettings, name);
                        String type = ExternalKnnSettings.PROVIDER_TYPE.getConcreteSettingForNamespace(name).get(providerSlice);
                        if (type.isEmpty()) {
                            throw new IllegalArgumentException(
                                "Provider [" + name + "] requires [" + ExternalKnnSettings.PROVIDERS_PREFIX + name + ".type]"
                            );
                        }
                        KnnDriverFactory factory = driverRegistry.requireFactory(type);
                        factory.validateProviderSettings(name, providerSlice);
                        factory.validateSecureSettings(name, secureView);
                        KnnDriver driver = factory.create(name, startupSettings, providerSlice, secureView, driverContext);
                        created.add(driver);
                        Boolean fallbackOverride = ExternalKnnSettings.parseOptionalBoolean(
                            ExternalKnnSettings.PROVIDER_FALLBACK_ON_ERROR.getConcreteSettingForNamespace(name).get(providerSlice)
                        );
                        ExecutionMode modeOverride = ExternalKnnSettings.parseOptionalExecutionMode(
                            ExternalKnnSettings.PROVIDER_EXECUTION_MODE.getConcreteSettingForNamespace(name).get(providerSlice)
                        );
                        providers.put(
                            name,
                            new ManagedProvider(name, factory.type(), driver, fallbackOverride, modeOverride, providerSlice)
                        );
                    }
                } catch (Throwable ex) {
                    for (KnnDriver d : created) {
                        closeQuietly(d);
                    }
                    providers.clear();
                    throw ex;
                }
            }
        } finally {
            if (snap != null) {
                snap.release();
            }
        }
    }

    private Set<String> discoverDynamicProviderNamespaces(Settings settings) {
        Set<String> namespaces = new LinkedHashSet<>();
        for (AffixSetting<?> affix : dynamicAffixSettings) {
            namespaces.addAll(affix.getNamespaces(settings));
        }
        return namespaces;
    }

    /**
     * Extracts ONLY plain (non-secure) dynamic settings for {@code providerName}, preserving native
     * Elasticsearch scalar and list representations while excluding keystore {@code SecureSettings}
     * and node-only static tuning settings.
     */
    private Settings extractPlainDynamicProviderSettings(Settings source, String providerName) {
        Set<String> allowedKeys = new HashSet<>(dynamicAffixSettings.size() * 2);
        for (AffixSetting<?> affix : dynamicAffixSettings) {
            allowedKeys.add(affix.getConcreteSettingForNamespace(providerName).getKey());
        }
        // copySecureSettings=false preserves native scalar and List<String> entries while
        // excluding any keystore SecureSettings reference.
        return Settings.builder()
            .put(source.filter(key -> isAllowedDynamicKey(key, allowedKeys)), false)
            .build();
    }

    private static boolean isAllowedDynamicKey(String key, Set<String> allowedKeys) {
        if (allowedKeys.contains(key)) {
            return true;
        }
        int lastDot = key.lastIndexOf('.');
        if (lastDot > 0 && lastDot + 1 < key.length()) {
            for (int i = lastDot + 1; i < key.length(); i++) {
                char c = key.charAt(i);
                if (c < '0' || c > '9') {
                    return false;
                }
            }
            return allowedKeys.contains(key.substring(0, lastDot));
        }
        return false;
    }

    private Settings mergeProviderSettings(String providerName, Settings effectiveDynamicSettings) {
        // ClusterSettings already merges nodeSettings + dynamic cluster overrides (including properly
        // replacing shorter list settings like nodes/endpoints). Extract plain settings directly.
        return extractPlainDynamicProviderSettings(effectiveDynamicSettings, providerName);
    }

    private void validateProviderCountAndThreadHeadroom(Set<String> namespaces, Settings settings) {
        int activeCount = 0;
        int redisCount = 0;
        for (String name : namespaces) {
            String type = ExternalKnnSettings.PROVIDER_TYPE.getConcreteSettingForNamespace(name).get(settings);
            if (type.isEmpty() == false) {
                activeCount++;
                if ("redis".equals(type)) {
                    redisCount++;
                }
            }
        }
        enforceProviderLimits(activeCount, redisCount);
    }

    private static int resolveMaxWorkerThreads(ThreadPool threadPool, Settings settings) {
        try {
            ThreadPool.Info info = threadPool.info(EXECUTOR_NAME);
            if (info != null && info.getMax() > 0) {
                return info.getMax();
            }
        } catch (IllegalArgumentException ignored) {
            // Fall back to plugin setting if executor info is unavailable in minimal test ThreadPools.
        }
        return ExternalKnnSettings.MAX_WORKER_THREADS.get(settings);
    }

    /**
     * A scaling executor queues tasks when full. A selector can run for the provider's lifetime,
     * so a queued start might never run, even to enforce its own request timeout. Hold a permit
     * until the loop actually exits, including during graceful retirement.
     */
    private static Executor boundedSelectorExecutor(Executor selectors, int capacity) {
        Semaphore slots = new Semaphore(capacity);
        return loop -> {
            if (slots.tryAcquire() == false) {
                boolean acquired = false;
                try {
                    acquired = slots.tryAcquire(50, TimeUnit.MILLISECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                if (acquired == false) {
                    throw new RejectedExecutionException("All external_knn selector slots are in use");
                }
            }
            try {
                selectors.execute(() -> {
                    try {
                        loop.run();
                    } finally {
                        slots.release();
                    }
                });
            } catch (RuntimeException | Error e) {
                slots.release();
                throw e;
            }
        };
    }

    private void enforceProviderLimits(int activeCount, int redisCount) {
        if (activeCount > ExternalKnnSettings.MAX_PROVIDERS) {
            throw new IllegalArgumentException(
                "Configured external_knn providers [" + activeCount + "] exceed maximum [" + ExternalKnnSettings.MAX_PROVIDERS + "]"
            );
        }
        if (redisCount > maxRedisProviders) {
            throw new IllegalArgumentException(
                "Configured Redis providers ["
                    + redisCount
                    + "] exceed safe limit ["
                    + maxRedisProviders
                    + "] for external_knn thread pool max ["
                    + maxWorkerThreads
                    + "] (check external_knn.max_worker_threads and thread_pool.external_knn_selector.max)"
            );
        }
    }

    private void validateAllProviderUpdates(Settings effectiveSettings) {
        Set<String> namespaces = new LinkedHashSet<>();
        namespaces.addAll(providers.keySet());
        namespaces.addAll(discoverDynamicProviderNamespaces(nodeSettings));
        namespaces.addAll(discoverDynamicProviderNamespaces(effectiveSettings));

        Map<String, Settings> mergedByName = new LinkedHashMap<>(namespaces.size() * 2);
        Map<String, String> typeByName = new LinkedHashMap<>(namespaces.size() * 2);
        int activeCount = 0;
        int redisCount = 0;

        for (String name : namespaces) {
            QueryValidation.validateProviderName("provider", name);
            Settings merged = mergeProviderSettings(name, effectiveSettings);
            String type = ExternalKnnSettings.PROVIDER_TYPE.getConcreteSettingForNamespace(name).get(merged);
            mergedByName.put(name, merged);
            typeByName.put(name, type);
            if (type.isEmpty() == false) {
                activeCount++;
                if ("redis".equals(type)) {
                    redisCount++;
                }
            }
        }
        enforceProviderLimits(activeCount, redisCount);

        SecureSettingsSnapshot snap = retainLatestSecureSnapshot();
        Settings secureView = snap != null ? snap.asSettings() : Settings.EMPTY;
        try {
            for (String name : namespaces) {
                Settings merged = mergedByName.get(name);
                String type = typeByName.get(name);
                ManagedProvider existing = providers.get(name);
                if (existing != null && type.equals(existing.type()) && merged.equals(existing.appliedSettings())) {
                    continue; // Untouched provider in this batch
                }
                if (type.isEmpty()) {
                    if (merged.isEmpty() == false) {
                        throw new IllegalArgumentException(
                            "Provider [" + name + "] requires [" + ExternalKnnSettings.PROVIDERS_PREFIX + name + ".type]"
                        );
                    }
                    continue; // Clean removal
                }
                KnnDriverFactory factory = driverRegistry.requireFactory(type);
                factory.validateProviderSettings(name, merged);
                // Validate owned keystore snapshot now so applyAllProviderUpdates cannot fail on cluster applier thread.
                factory.validateSecureSettings(name, secureView);
            }
        } finally {
            if (snap != null) {
                snap.release();
            }
        }
    }

    private void applyAllProviderUpdates(Settings effectiveDynamic) {
        List<ManagedProvider> providersToRetire = new ArrayList<>();
        synchronized (providerLifecycleLock) {
            if (stopped.get()) {
                return;
            }
            Set<String> namespaces = new LinkedHashSet<>();
            namespaces.addAll(providers.keySet());
            namespaces.addAll(discoverDynamicProviderNamespaces(nodeSettings));
            namespaces.addAll(discoverDynamicProviderNamespaces(effectiveDynamic));

            Map<String, Settings> mergedByName = new LinkedHashMap<>();
            Map<String, String> desiredTypeByName = new LinkedHashMap<>();
            List<String> phase1Removals = new ArrayList<>();
            List<String> phase2UpdatesAndRedisDowngrades = new ArrayList<>();
            List<String> phase3AdditionsAndRedisUpgrades = new ArrayList<>();

            for (String name : namespaces) {
                Settings merged = mergeProviderSettings(name, effectiveDynamic);
                String desiredType = ExternalKnnSettings.PROVIDER_TYPE.getConcreteSettingForNamespace(name).get(merged);
                ManagedProvider existing = providers.get(name);
                if (existing != null && desiredType.equals(existing.type()) && merged.equals(existing.appliedSettings())) {
                    continue; // No-op for untouched providers
                }
                if (existing == null && desiredType.isEmpty()) {
                    continue;
                }
                mergedByName.put(name, merged);
                desiredTypeByName.put(name, desiredType);
                if (desiredType.isEmpty()) {
                    phase1Removals.add(name);
                } else if (existing != null
                    && (desiredType.equals(existing.type()) || ("redis".equals(existing.type()) && "redis".equals(desiredType) == false))) {
                    phase2UpdatesAndRedisDowngrades.add(name);
                } else {
                    phase3AdditionsAndRedisUpgrades.add(name);
                }
            }

            if (phase1Removals.isEmpty()
                && phase2UpdatesAndRedisDowngrades.isEmpty()
                && phase3AdditionsAndRedisUpgrades.isEmpty()) {
                return;
            }

            SecureSettingsSnapshot snap = retainLatestSecureSnapshot();
            Settings secureView = snap != null ? snap.asSettings() : Settings.EMPTY;
            try {
                // Phase 1: remove deleted providers and initiate retirement immediately so idle
                // removed providers release selector permits before Phase 2/3 create replacements.
                for (String name : phase1Removals) {
                    ManagedProvider removed = providers.remove(name);
                    if (removed != null) {
                        retiringProviders.add(removed);
                        retireProvider(removed);
                    }
                }
                // Phase 2: in-place updates and Redis to non-Redis type swaps
                for (String name : phase2UpdatesAndRedisDowngrades) {
                    applySingleProviderLocked(name, mergedByName.get(name), desiredTypeByName.get(name), secureView, providersToRetire);
                }
                // Phase 3: new additions and non-redis -> redis swaps
                for (String name : phase3AdditionsAndRedisUpgrades) {
                    applySingleProviderLocked(name, mergedByName.get(name), desiredTypeByName.get(name), secureView, providersToRetire);
                }
            } finally {
                if (snap != null) {
                    snap.release();
                }
            }
        }
        // Retire removed/replaced providers outside providerLifecycleLock and off the cluster applier thread.
        for (ManagedProvider retired : providersToRetire) {
            retireProvider(retired);
        }
    }

    private void applySingleProviderLocked(
        String providerName,
        Settings merged,
        String desiredType,
        Settings secureView,
        List<ManagedProvider> providersToRetire
    ) {
        try {
            ManagedProvider existing = providers.get(providerName);
            KnnDriverFactory factory = driverRegistry.requireFactory(desiredType);
            Boolean fallbackOverride = ExternalKnnSettings.parseOptionalBoolean(
                ExternalKnnSettings.PROVIDER_FALLBACK_ON_ERROR.getConcreteSettingForNamespace(providerName).get(merged)
            );
            ExecutionMode modeOverride = ExternalKnnSettings.parseOptionalExecutionMode(
                ExternalKnnSettings.PROVIDER_EXECUTION_MODE.getConcreteSettingForNamespace(providerName).get(merged)
            );
            if (existing != null && existing.type().equals(factory.type())) {
                // Apply driver settings BEFORE updating overrides so a failed update leaves state consistent.
                factory.validateProviderSettings(providerName, merged);
                existing.driver().updateDynamicSettings(merged);
                existing.updateOverridesAndSettings(fallbackOverride, modeOverride, merged);
            } else {
                int projectedActive = providers.size() + (existing == null ? 1 : 0);
                int projectedRedis = 0;
                for (ManagedProvider mp : providers.values()) {
                    if ("redis".equals(mp.type())) {
                        projectedRedis++;
                    }
                }
                if (existing != null && "redis".equals(existing.type())) {
                    projectedRedis--;
                }
                if ("redis".equals(factory.type())) {
                    projectedRedis++;
                }
                enforceProviderLimits(projectedActive, projectedRedis);
                factory.validateProviderSettings(providerName, merged);
                factory.validateSecureSettings(providerName, secureView);
                KnnDriver replacement = factory.create(providerName, nodeSettings, merged, secureView, driverContext);
                ManagedProvider managed = new ManagedProvider(
                    providerName,
                    factory.type(),
                    replacement,
                    fallbackOverride,
                    modeOverride,
                    merged
                );
                providers.put(providerName, managed);
                if (existing != null) {
                    retiringProviders.add(existing);
                    providersToRetire.add(existing);
                }
            }
        } catch (Exception ex) {
            logger.error(
                "Failed to apply dynamic settings update for external_knn provider [{}]; retaining previous state",
                providerName,
                ex
            );
        }
    }

    private void retireProvider(ManagedProvider retired) {
        if (stopped.get() || retired.isCloseInitiated()) {
            return;
        }
        AtomicReference<ScheduledFuture<?>> safetyFutureRef = new AtomicReference<>();
        Runnable doCloseDriver = () -> {
            ScheduledFuture<?> sf = safetyFutureRef.get();
            if (sf != null) {
                sf.cancel(false);
                retirementFutures.remove(sf);
            }
            closeAsyncOrQuietly(retired.driver(), () -> retiringProviders.remove(retired));
        };
        retired.markRetired(doCloseDriver);
        if (retired.isCloseInitiated()) {
            return; // No in-flight dispatches; already closing cleanly
        }
        if (stopped.get()) {
            retired.forceCloseNow();
            return;
        }
        long graceMs = Math.max(
            MIN_PROVIDER_RETIRE_GRACE_MS,
            TimeUnit.NANOSECONDS.toMillis(Math.max(0L, retired.driver().timeoutNanos())) + PROVIDER_RETIRE_TIMEOUT_MARGIN_MS
        );
        if (driverContext != null && driverContext.scheduler() != null) {
            try {
                ScheduledFuture<?> sf = driverContext.scheduler().schedule(
                    retired::forceCloseNow,
                    graceMs,
                    TimeUnit.MILLISECONDS
                );
                safetyFutureRef.set(sf);
                retirementFutures.add(sf);
                if (stopped.get() || retired.isCloseInitiated() || sf.isDone()) {
                    sf.cancel(false);
                    retirementFutures.remove(sf);
                    if (stopped.get()) {
                        retired.forceCloseNow();
                    }
                }
                return;
            } catch (RejectedExecutionException ignored) {
                retired.forceCloseNow();
                return;
            }
        }
        CompletableFuture.delayedExecutor(graceMs, TimeUnit.MILLISECONDS).execute(() -> {
            if (stopped.get() == false && retired.isCloseInitiated() == false) {
                retired.forceCloseNow();
            }
        });
    }

    public boolean isStopped() {
        return stopped.get();
    }

    public DriverRegistry driverRegistry() {
        return driverRegistry;
    }

    public Set<String> configuredProviders() {
        return Collections.unmodifiableSet(providers.keySet());
    }

    /**
     * Resolves the target {@link ManagedProvider} for a query.
     * Throws {@link ClientClosedException} when the service is stopped/shutting down (never misclassified
     * as HTTP 400), and {@link DriverQueryValidationException} (HTTP 400) for unknown/missing/ambiguous
     * provider configuration.
     */
    public ManagedProvider resolveProvider(@Nullable String requestedProvider) throws ClientClosedException {
        if (stopped.get()) {
            throw new ClientClosedException("ExternalKnnService is stopped");
        }
        if (requestedProvider != null && requestedProvider.isBlank() == false) {
            ManagedProvider provider = providers.get(requestedProvider);
            if (provider == null) {
                if (stopped.get()) {
                    throw new ClientClosedException("ExternalKnnService is stopped");
                }
                throw new DriverQueryValidationException("Unknown external_knn provider [" + requestedProvider + "]");
            }
            return provider;
        }
        String def = defaultProvider.get();
        if (def != null && def.isBlank() == false) {
            ManagedProvider provider = providers.get(def);
            if (provider == null) {
                if (stopped.get()) {
                    throw new ClientClosedException("ExternalKnnService is stopped");
                }
                throw new DriverQueryValidationException(
                    "Configured external_knn.default_provider [" + def + "] is not defined"
                );
            }
            return provider;
        }
        // Snapshot safely via iterator to avoid ConcurrentHashMap size()==1 -> next() TOCTOU race.
        Iterator<ManagedProvider> it = providers.values().iterator();
        if (it.hasNext() == false) {
            if (stopped.get()) {
                throw new ClientClosedException("ExternalKnnService is stopped");
            }
            throw new DriverQueryValidationException(
                "No external_knn providers are configured (define external_knn.providers.<name>.type)"
            );
        }
        ManagedProvider first = it.next();
        if (it.hasNext() == false) {
            return first;
        }
        throw new DriverQueryValidationException(
            "Multiple external_knn providers are configured; specify [provider] in query or set [external_knn.default_provider]"
        );
    }

    public ExecutionMode resolveDefaultExecutionMode(@Nullable ManagedProvider provider) {
        if (provider != null && provider.executionModeOverride() != null) {
            return provider.executionModeOverride();
        }
        return executionMode.get();
    }

    public boolean resolveDefaultFallbackOnError(@Nullable ManagedProvider provider) {
        if (provider != null && provider.fallbackOnErrorOverride() != null) {
            return provider.fallbackOnErrorOverride();
        }
        return fallbackOnError.get();
    }

    public boolean fallbackOnError() {
        return fallbackOnError.get();
    }

    public void setFallbackOnError(boolean fallbackOnError) {
        this.fallbackOnError.set(fallbackOnError);
    }

    public ExecutionMode executionMode() {
        return executionMode.get();
    }

    public void setExecutionMode(ExecutionMode mode) {
        this.executionMode.set(Objects.requireNonNull(mode, "executionMode must not be null"));
    }

    public String defaultProvider() {
        return defaultProvider.get();
    }

    public void setDefaultProvider(@Nullable String providerName) {
        this.defaultProvider.set(providerName != null ? providerName.trim() : "");
    }

    /**
     * Attaches RFC 7234 {@code Warning} and {@code X-External-Knn-Degraded} headers to the active
     * request's {@link ThreadContext} so callers receive an explicit degradation indicator on HTTP 200 OK.
     */
    public void recordDegradationWarning(String sanitizedReason) {
        if (threadContext == null || sanitizedReason == null || sanitizedReason.isBlank()) {
            return;
        }
        String safe = sanitizeHeaderValue(sanitizedReason);
        if (safe.isBlank()) {
            return;
        }
        threadContext.addResponseHeader(DEGRADED_HEADER, "true");
        var existingReasons = threadContext.getResponseHeaders().get(DEGRADED_REASON_HEADER);
        if (existingReasons != null && existingReasons.size() >= MAX_DEGRADED_REASON_HEADERS) {
            return;
        }
        threadContext.addResponseHeader(WARNING_HEADER, "299 Elasticsearch-external-knn \"" + safe + "\"");
        threadContext.addResponseHeader(DEGRADED_REASON_HEADER, safe);
    }

    public static String sanitizeHeaderValue(String raw) {
        int len = Math.min(raw.length(), MAX_DEGRADED_REASON_LENGTH);
        StringBuilder sb = new StringBuilder(len);
        for (int i = 0; i < len; i++) {
            char c = raw.charAt(i);
            if (c < 0x20 || c > 0x7E || c == '"' || c == '\\') {
                sb.append(' ');
            } else {
                sb.append(c);
            }
        }
        return sb.toString().trim();
    }

    @Nullable
    public ThreadContext threadContext() {
        return threadContext;
    }

    /**
     * Executes a targeted single-shard search for {@code execution_mode=shard} without cross-shard
     * scatter-gather and returns sorted, deduplicated hits ready for {@code ExternalSliceQuery}.
     */
    public ShardPartitioner.PartitionedHits searchShardBlocking(
        ManagedProvider provider,
        ShardContext shard,
        KnnSearchRequest request
    ) throws Exception {
        return searchShardBlocking(provider, shard, request, null, null);
    }

    /**
     * Executes a targeted single-shard search for {@code execution_mode=shard} with cooperative
     * task-cancellation and request-timeout checks so blackholed backends never pin ES {@code search}
     * threads past {@code _tasks/_cancel} or {@code ?timeout=...}.
     */
    public ShardPartitioner.PartitionedHits searchShardBlocking(
        ManagedProvider provider,
        ShardContext shard,
        KnnSearchRequest request,
        @Nullable Runnable cancellationChecker,
        @Nullable ShardCancellationContext cancelCtx
    ) throws Exception {
        if (stopped.get()) {
            throw new ClientClosedException("ExternalKnnService is stopped");
        }
        if (cancellationChecker != null) {
            cancellationChecker.run();
        }
        ManagedProvider active = provider;
        if (active.tryAcquireDispatch() == false) {
            // Re-resolve once in case a live driver-type replacement swapped the provider concurrently.
            ManagedProvider refreshed = providers.get(provider.name());
            if (refreshed != null && refreshed != active && refreshed.type().equals(active.type()) && refreshed.tryAcquireDispatch()) {
                active = refreshed;
            } else {
                throw new ClientClosedException("external_knn provider [" + provider.name() + "] was replaced or removed");
            }
        }
        final ManagedProvider boundProvider = active;
        AtomicBoolean dispatchReleased = new AtomicBoolean(false);
        Runnable releaseOnce = () -> {
            if (dispatchReleased.compareAndSet(false, true)) {
                boundProvider.releaseDispatch();
            }
        };
        KnnDriver driver = boundProvider.driver();
        CompletableFuture<KnnHitList> future = new CompletableFuture<>();
        if (cancelCtx != null) {
            cancelCtx.addCancelListener(
                () -> future.completeExceptionally(
                    cancelCtx.newCancelledException(
                        "Cancelled waiting for external_knn provider [" + provider.name() + "] shard [" + shard.shardId() + "] search"
                    )
                )
            );
        }
        if (future.isDone() == false) {
            try {
                driver.searchShard(shard, request, new ActionListener<>() {
                    @Override
                    public void onResponse(KnnHitList hits) {
                        releaseOnce.run();
                        future.complete(hits);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        releaseOnce.run();
                        future.completeExceptionally(e);
                    }
                });
            } catch (Throwable t) {
                releaseOnce.run();
                throw t;
            }
        } else {
            releaseOnce.run();
        }
        long outerWaitNanos = Math.max(TimeUnit.SECONDS.toNanos(1), driver.timeoutNanos() + TimeUnit.SECONDS.toNanos(2));
        if (cancelCtx != null && cancelCtx.hasDeadline()) {
            outerWaitNanos = Math.min(outerWaitNanos, cancelCtx.remainingTimeoutNanos());
        }
        long deadlineNanos = System.nanoTime() + Math.max(0L, outerWaitNanos);
        long pollSliceNanos = TimeUnit.MILLISECONDS.toNanos(25);
        KnnHitList hits;
        try {
            while (true) {
                if (cancellationChecker != null) {
                    cancellationChecker.run();
                }
                long remaining = deadlineNanos - System.nanoTime();
                if (remaining <= 0L) {
                    if (cancellationChecker != null) {
                        cancellationChecker.run();
                    }
                    throw new TimeoutException(
                        "Timed out waiting for external_knn provider [" + provider.name() + "] shard [" + shard.shardId() + "] search"
                    );
                }
                long wait = cancellationChecker != null ? Math.min(remaining, pollSliceNanos) : remaining;
                try {
                    hits = future.get(wait, TimeUnit.NANOSECONDS);
                    break;
                } catch (TimeoutException sliceTimeout) {
                    if (cancellationChecker == null || (deadlineNanos - System.nanoTime()) <= 0L) {
                        if (cancellationChecker != null) {
                            cancellationChecker.run();
                        }
                        throw new TimeoutException(
                            "Timed out waiting for external_knn provider [" + provider.name() + "] shard [" + shard.shardId() + "] search"
                        );
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TaskCancelledException(
                "Interrupted waiting for external_knn provider [" + provider.name() + "] shard [" + shard.shardId() + "] search"
            );
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception ex) {
                throw ex;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw new IllegalStateException("Unexpected external_knn shard search failure", cause);
        }
        if (hits != null && hits.partialFailureMessage() != null) {
            logger.warn(
                "external_knn provider [{}] partial degradation on shard [{}], index [{}], field [{}]: {}",
                provider.name(),
                shard.shardId(),
                request.index(),
                request.vectorField(),
                hits.partialFailureMessage()
            );
            recordDegradationWarning(
                "external_knn provider ["
                    + provider.name()
                    + "] shard ["
                    + shard.shardId()
                    + "] partial degradation for index ["
                    + request.index()
                    + "], field ["
                    + request.vectorField()
                    + "]: partial backend coverage"
            );
        }
        if (hits == null || hits.isEmpty()) {
            return ShardPartitioner.PartitionedHits.EMPTY;
        }
        return ShardPartitioner.sortAndDeduplicate(hits.ids(), hits.scores(), hits.size());
    }

    /**
     * Asynchronously queries the resolved external KNN provider and partitions results into an
     * {@link ExternalScoreQueryBuilder} using Murmur3 shard offsets when applicable.
     */
    public void searchAndPartitionWithDiagnostics(
        ManagedProvider provider,
        KnnSearchRequest request,
        @Nullable String targetIndex,
        ActionListener<PartitionResult> listener
    ) {
        if (stopped.get()) {
            listener.onFailure(new ClientClosedException("ExternalKnnService is stopped"));
            return;
        }
        ManagedProvider active = provider;
        if (active.tryAcquireDispatch() == false) {
            ManagedProvider refreshed = providers.get(provider.name());
            if (refreshed != null && refreshed != active && refreshed.type().equals(active.type()) && refreshed.tryAcquireDispatch()) {
                active = refreshed;
            } else {
                listener.onFailure(
                    new ClientClosedException("external_knn provider [" + provider.name() + "] was replaced or removed")
                );
                return;
            }
        }
        final ManagedProvider boundProvider = active;
        AtomicBoolean dispatchReleased = new AtomicBoolean(false);
        Runnable releaseOnce = () -> {
            if (dispatchReleased.compareAndSet(false, true)) {
                boundProvider.releaseDispatch();
            }
        };
        try {
            boundProvider.driver().searchGlobal(
                request,
                new ActionListener<>() {
                    @Override
                    public void onResponse(KnnHitList hits) {
                        releaseOnce.run();
                        try {
                            String partialMsg = hits != null ? hits.partialFailureMessage() : null;
                            PartitionResult result;
                            if (hits == null || hits.isEmpty()) {
                                result = new PartitionResult(ExternalScoreQueryBuilder.empty(request.idField()), partialMsg);
                            } else {
                                ClusterState state = clusterStateSupplier.get();
                                ShardPartitioner.PartitionedHits partitioned = ShardPartitioner.partition(
                                    hits, state, targetIndex, request.idField()
                                );
                                result = new PartitionResult(
                                    ExternalScoreQueryBuilder.fromPartitionedHits(request.idField(), partitioned),
                                    partialMsg
                                );
                            }
                            listener.onResponse(result);
                        } catch (Exception ex) {
                            listener.onFailure(ex);
                        }
                    }

                    @Override
                    public void onFailure(Exception e) {
                        releaseOnce.run();
                        listener.onFailure(e);
                    }
                }
            );
        } catch (Throwable t) {
            releaseOnce.run();
            throw t;
        }
    }

    public void validateCredentials(Settings settingsToLoad) {
        Objects.requireNonNull(settingsToLoad, "settingsToLoad must not be null");
        synchronized (providerLifecycleLock) {
            if (stopped.get()) {
                return;
            }
            SecureSettingsSnapshot nextSnapshot = snapshotSecureSettings(settingsToLoad);
            try {
                Settings nextSecureView = nextSnapshot.asSettings();
                for (ManagedProvider managed : providers.values()) {
                    KnnDriverFactory factory = driverRegistry.requireFactory(managed.type());
                    factory.validateSecureSettings(managed.name(), nextSecureView);
                }
            } finally {
                nextSnapshot.release();
            }
        }
    }

    /**
     * Two-phase reload transaction handle enabling cross-service atomic keystore reload with
     * rollback while keeping the prior {@link SecureSettingsSnapshot} intact until {@link #commit()}.
     */
    public final class ReloadHandle {
        private final SecureSettingsSnapshot previousSnapshot;
        private final SecureSettingsSnapshot nextSnapshot;
        private final List<ManagedProvider> rotated;
        private final AtomicBoolean finalized = new AtomicBoolean(false);

        private ReloadHandle(
            @Nullable SecureSettingsSnapshot previousSnapshot,
            SecureSettingsSnapshot nextSnapshot,
            List<ManagedProvider> rotated
        ) {
            this.previousSnapshot = previousSnapshot;
            this.nextSnapshot = nextSnapshot;
            this.rotated = rotated;
        }

        public void commit() {
            if (finalized.compareAndSet(false, true) == false) {
                return;
            }
            if (previousSnapshot != null) {
                previousSnapshot.release();
            }
        }

        public void rollback() {
            if (finalized.compareAndSet(false, true) == false) {
                return;
            }
            synchronized (providerLifecycleLock) {
                Settings previousSecureView = previousSnapshot != null ? previousSnapshot.asSettings() : Settings.EMPTY;
                for (ManagedProvider managed : rotated) {
                    try {
                        managed.driver().reloadCredentials(previousSecureView);
                    } catch (Throwable rollbackEx) {
                        logger.error(
                            "Failed to roll back credentials for external_knn provider [{}] after cross-service reload failure",
                            managed.name(),
                            rollbackEx
                        );
                    }
                }
                latestSecureSnapshot.compareAndSet(nextSnapshot, previousSnapshot);
                nextSnapshot.release();
            }
        }
    }

    /**
     * Two-phase reload of secure keystore credentials: snapshots registered secure entries before
     * Elasticsearch closes {@code KeyStoreWrapper}, validates ALL active providers first so invalid
     * certificates or secrets fail {@code POST /_nodes/reload_secure_settings} without poisoning
     * {@link #latestSecureSnapshot} or partially applying credentials, and returns a {@link ReloadHandle}
     * keeping the prior snapshot alive until {@link ReloadHandle#commit()} or {@link ReloadHandle#rollback()}.
     */
    @Nullable
    public ReloadHandle beginCredentialsReload(Settings settingsToLoad) {
        Objects.requireNonNull(settingsToLoad, "settingsToLoad must not be null");
        synchronized (providerLifecycleLock) {
            if (stopped.get()) {
                return null;
            }
            SecureSettingsSnapshot nextSnapshot = snapshotSecureSettings(settingsToLoad);
            Settings nextSecureView = nextSnapshot.asSettings();
            boolean handedOff = false;
            try {
                for (ManagedProvider managed : providers.values()) {
                    KnnDriverFactory factory = driverRegistry.requireFactory(managed.type());
                    factory.validateSecureSettings(managed.name(), nextSecureView);
                }
                SecureSettingsSnapshot previousSnapshot = latestSecureSnapshot.get();
                Settings previousSecureView = previousSnapshot != null ? previousSnapshot.asSettings() : Settings.EMPTY;
                List<ManagedProvider> rotated = new ArrayList<>(providers.size());
                try {
                    for (ManagedProvider managed : providers.values()) {
                        managed.driver().reloadCredentials(nextSecureView);
                        rotated.add(managed);
                    }
                    latestSecureSnapshot.set(nextSnapshot);
                    handedOff = true;
                    return new ReloadHandle(previousSnapshot, nextSnapshot, rotated);
                } catch (Throwable ex) {
                    for (ManagedProvider managed : rotated) {
                        try {
                            managed.driver().reloadCredentials(previousSecureView);
                        } catch (Throwable rollbackEx) {
                            ex.addSuppressed(rollbackEx);
                            logger.error(
                                "Failed to roll back credentials for external_knn provider [{}] after reload failure",
                                managed.name(),
                                rollbackEx
                            );
                        }
                    }
                    throw ex;
                }
            } finally {
                if (handedOff == false) {
                    nextSnapshot.release();
                }
            }
        }
    }

    public void reloadCredentials(Settings settingsToLoad) {
        ReloadHandle handle = beginCredentialsReload(settingsToLoad);
        if (handle != null) {
            handle.commit();
        }
    }

    @Override
    protected void doStart() {
        stopped.set(false);
    }

    @Override
    protected void doStop() {
        stopped.set(true);
    }

    @Override
    protected void doClose() {
        closeAllProviders();
        releaseSecureSnapshot();
    }

    private void closeAllProviders() {
        List<ManagedProvider> toClose;
        synchronized (providerLifecycleLock) {
            stopped.set(true);
            for (ScheduledFuture<?> sf : retirementFutures) {
                try {
                    sf.cancel(false);
                } catch (Throwable ignored) {}
            }
            retirementFutures.clear();

            toClose = new ArrayList<>(providers.size() + retiringProviders.size());
            toClose.addAll(providers.values());
            providers.clear();
            toClose.addAll(retiringProviders);
            retiringProviders.clear();
            for (ManagedProvider managed : toClose) {
                managed.markClosedWithoutCallback();
            }
        }
        Set<KnnDriver> closedDrivers = Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        for (ManagedProvider managed : toClose) {
            if (closedDrivers.add(managed.driver())) {
                closeQuietly(managed.driver());
            }
        }
    }

    private void closeAsyncOrQuietly(KnnDriver driver, @Nullable Runnable afterClose) {
        Runnable task = () -> {
            try {
                closeQuietly(driver);
            } finally {
                if (afterClose != null) {
                    afterClose.run();
                }
            }
        };
        try {
            retirementExecutor.execute(task);
        } catch (RejectedExecutionException ignored) {
            task.run();
        }
    }

    private static void closeQuietly(KnnDriver driver) {
        try {
            driver.close();
        } catch (Exception ex) {
            logger.warn("Error closing external_knn driver [{}]", driver.type(), ex);
        }
    }
}
