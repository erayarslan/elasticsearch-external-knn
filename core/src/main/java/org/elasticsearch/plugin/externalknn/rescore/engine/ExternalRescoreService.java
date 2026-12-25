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

package org.elasticsearch.plugin.externalknn.rescore.engine;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.SearchContextId;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesReference;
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
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnSettings;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;
import org.elasticsearch.plugin.externalknn.rescore.model.MissingScorePolicy;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreRequest;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreScoreNormalization;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreDriver;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreDriverFactory;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreDriverRegistry;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreValidationException;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;
import org.elasticsearch.plugin.externalknn.spi.DriverContext;
import org.elasticsearch.search.SearchPhaseResult;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.query.QuerySearchResult;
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
import java.util.IdentityHashMap;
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
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Node-level lifecycle component managing named {@code external_rescore} providers ({@link RescoreDriver}),
 * dynamic cluster settings updates, owned keystore snapshots, graceful retirement, search-pool-aware sync
 * fallback concurrency caps, and {@code X-External-Knn-Degraded} response headers.
 */
public class ExternalRescoreService extends AbstractLifecycleComponent {

    private static final Logger logger = LogManager.getLogger(ExternalRescoreService.class);

    public static final String SELECTOR_EXECUTOR_NAME = "external_rescore_selector";

    private static final long MIN_PROVIDER_RETIRE_GRACE_MS = 5_000L;
    private static final long PROVIDER_RETIRE_TIMEOUT_MARGIN_MS = 2_000L;
    private static final int RESERVED_CALLBACK_THREADS = 3;
    private static final int MAX_DEGRADED_REASON_HEADERS = 3;

    /**
     * Dedicated scaling selector pool size for {@code external_rescore} NIO drivers (isolated from
     * {@code external_knn_selector} so gRPC rescore providers can never starve Redis KNN providers),
     * provisioned with 2x headroom for live provider hot-swaps and credential reloads.
     */
    public static int selectorPoolSize(int maxWorkerThreads) {
        return 2 * Math.min(32, Math.max(4, maxWorkerThreads));
    }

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
                throw new IllegalStateException("ExternalRescore secure settings snapshot is closed");
            }
            char[] chars = entries.get(setting);
            return chars != null ? new SecureString(chars.clone()) : null;
        }

        @Override
        public InputStream getFile(String setting) throws GeneralSecurityException {
            throw new GeneralSecurityException("Secure file settings are not supported by external_rescore");
        }

        @Override
        public byte[] getSHA256Digest(String setting) throws GeneralSecurityException {
            if (refCount.get() <= 0) {
                throw new IllegalStateException("ExternalRescore secure settings snapshot is closed");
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
     * Active rescore provider holding its live {@link RescoreDriver}, defaults, and dispatch refcount.
     */
    public static final class ManagedRescoreProvider {
        private final String name;
        private final String type;
        private final RescoreDriver driver;
        private volatile String defaultIdField;
        private volatile RescoreScoreNormalization defaultNormalization;
        private volatile MissingScorePolicy defaultMissingScorePolicy;
        private volatile Boolean fallbackOnErrorOverride;
        private volatile Settings appliedSettings;
        private final AtomicInteger activeDispatches = new AtomicInteger(0);
        private final AtomicBoolean retired = new AtomicBoolean(false);
        private final AtomicBoolean closeInitiated = new AtomicBoolean(false);
        private volatile Runnable onDrained;

        ManagedRescoreProvider(
            String name,
            String type,
            RescoreDriver driver,
            String defaultIdField,
            RescoreScoreNormalization defaultNormalization,
            MissingScorePolicy defaultMissingScorePolicy,
            @Nullable Boolean fallbackOnErrorOverride,
            Settings appliedSettings
        ) {
            this.name = Objects.requireNonNull(name, "name must not be null");
            this.type = Objects.requireNonNull(type, "type must not be null");
            this.driver = Objects.requireNonNull(driver, "driver must not be null");
            this.defaultIdField = defaultIdField != null ? defaultIdField : "";
            this.defaultNormalization = Objects.requireNonNull(defaultNormalization, "defaultNormalization must not be null");
            this.defaultMissingScorePolicy = Objects.requireNonNull(defaultMissingScorePolicy, "defaultMissingScorePolicy must not be null");
            this.fallbackOnErrorOverride = fallbackOnErrorOverride;
            this.appliedSettings = Objects.requireNonNull(appliedSettings, "appliedSettings must not be null");
        }

        public String name() {
            return name;
        }

        public String type() {
            return type;
        }

        public RescoreDriver driver() {
            return driver;
        }

        public String defaultIdField() {
            return defaultIdField;
        }

        public RescoreScoreNormalization defaultNormalization() {
            return defaultNormalization;
        }

        public MissingScorePolicy defaultMissingScorePolicy() {
            return defaultMissingScorePolicy;
        }

        @Nullable
        public Boolean fallbackOnErrorOverride() {
            return fallbackOnErrorOverride;
        }

        Settings appliedSettings() {
            return appliedSettings;
        }

        void updateMetadataAndSettings(
            String newIdField,
            RescoreScoreNormalization newNorm,
            MissingScorePolicy newMissingPolicy,
            @Nullable Boolean newFallbackOverride,
            Settings newAppliedSettings
        ) {
            this.defaultIdField = newIdField != null ? newIdField : "";
            this.defaultNormalization = Objects.requireNonNull(newNorm);
            this.defaultMissingScorePolicy = Objects.requireNonNull(newMissingPolicy);
            this.fallbackOnErrorOverride = newFallbackOverride;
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

    private final RescoreDriverRegistry driverRegistry;
    private final List<AffixSetting<?>> dynamicAffixSettings;
    private final List<AffixSetting<SecureString>> secureAffixSettings;
    private final Settings nodeSettings;
    private final int searchPoolMax;
    private final int maxSelectorSlots;
    private final AtomicReference<SecureSettingsSnapshot> latestSecureSnapshot;
    @Nullable
    private final DriverContext driverContext;
    private final Executor completionExecutor;
    private final Executor retirementExecutor;
    @Nullable
    private final Client nodeClient;
    @Nullable
    private final ThreadContext threadContext;
    private final AtomicReference<String> defaultProvider;
    private final AtomicBoolean fallbackOnError;
    private final AtomicReference<TimeValue> defaultSearchTimeout;
    private final ConcurrentHashMap<String, ManagedRescoreProvider> providers = new ConcurrentHashMap<>();
    private final Set<ManagedRescoreProvider> retiringProviders = ConcurrentHashMap.newKeySet();
    private final Set<ScheduledFuture<?>> retirementFutures = ConcurrentHashMap.newKeySet();
    private final Object providerLifecycleLock = new Object();
    private final AtomicInteger activeSyncFallbacks = new AtomicInteger(0);
    private final AtomicBoolean stopped = new AtomicBoolean(false);

    public ExternalRescoreService(
        Settings settings,
        ClusterService clusterService,
        ThreadPool threadPool,
        @Nullable Client nodeClient,
        RescoreDriverRegistry driverRegistry
    ) {
        this(settings, clusterService, threadPool, nodeClient, driverRegistry, null);
    }

    public ExternalRescoreService(
        Settings settings,
        ClusterService clusterService,
        ThreadPool threadPool,
        @Nullable Client nodeClient,
        RescoreDriverRegistry driverRegistry,
        @Nullable Executor sharedBoundedSelectorExecutor
    ) {
        Objects.requireNonNull(settings, "settings must not be null");
        Objects.requireNonNull(clusterService, "clusterService must not be null");
        Objects.requireNonNull(threadPool, "threadPool must not be null");
        this.driverRegistry = Objects.requireNonNull(driverRegistry, "driverRegistry must not be null");
        this.dynamicAffixSettings = ExternalRescoreSettings.getDynamicProviderAffixSettings(driverRegistry);
        this.secureAffixSettings = ExternalRescoreSettings.getSecureProviderAffixSettings(driverRegistry);
        this.nodeSettings = settings;
        this.searchPoolMax = resolveSearchPoolMax(threadPool);
        this.latestSecureSnapshot = new AtomicReference<>(snapshotSecureSettings(settings));
        int maxWorkerThreads = resolveMaxWorkerThreads(threadPool, settings);
        int sharedDnsPermits = Math.max(1, Math.min(8, maxWorkerThreads - 2));
        this.completionExecutor = threadPool.generic();
        this.retirementExecutor = threadPool.generic();
        this.nodeClient = nodeClient;
        ThreadPool.Info rescoreSelectorPool = threadPool.info(SELECTOR_EXECUTOR_NAME);
        ThreadPool.Info knnSelectorPool = threadPool.info(ExternalKnnService.SELECTOR_EXECUTOR_NAME);
        Executor workers = (rescoreSelectorPool == null && knnSelectorPool == null)
            ? threadPool.generic()
            : (threadPool.info(ExternalKnnService.EXECUTOR_NAME) != null
                ? threadPool.executor(ExternalKnnService.EXECUTOR_NAME)
                : threadPool.generic());
        int selectorLimit;
        Executor boundedSelectors;
        if (sharedBoundedSelectorExecutor != null) {
            selectorLimit = rescoreSelectorPool != null
                ? Math.max(1, rescoreSelectorPool.getMax())
                : (knnSelectorPool != null ? Math.max(1, knnSelectorPool.getMax()) : Math.max(1, maxWorkerThreads));
            boundedSelectors = sharedBoundedSelectorExecutor;
        } else if (rescoreSelectorPool != null) {
            selectorLimit = Math.max(1, rescoreSelectorPool.getMax());
            boundedSelectors = boundedSelectorExecutor(threadPool.executor(SELECTOR_EXECUTOR_NAME), selectorLimit);
        } else if (knnSelectorPool != null) {
            selectorLimit = Math.max(1, knnSelectorPool.getMax());
            boundedSelectors = boundedSelectorExecutor(threadPool.executor(ExternalKnnService.SELECTOR_EXECUTOR_NAME), selectorLimit);
        } else {
            selectorLimit = Math.max(1, maxWorkerThreads);
            boundedSelectors = boundedSelectorExecutor(threadPool.generic(), selectorLimit);
        }
        // Reserve 2x headroom so simultaneous live updates or credential reloads never exhaust selector permits.
        this.maxSelectorSlots = Math.max(1, selectorLimit / 2);
        this.driverContext = new DriverContext(
            workers,
            threadPool.getThreadContext(),
            threadPool.scheduler(),
            maxWorkerThreads,
            new Semaphore(sharedDnsPermits),
            boundedSelectors
        );
        this.threadContext = threadPool.getThreadContext();
        this.defaultProvider = new AtomicReference<>(ExternalRescoreSettings.DEFAULT_PROVIDER.get(settings));
        this.fallbackOnError = new AtomicBoolean(ExternalRescoreSettings.FALLBACK_ON_ERROR.get(settings));
        this.defaultSearchTimeout = new AtomicReference<>(SearchService.DEFAULT_SEARCH_TIMEOUT_SETTING.get(settings));

        try {
            initializeNodeProviders(settings);
            ClusterSettings clusterSettings = clusterService.getClusterSettings();
            clusterSettings.addSettingsUpdateConsumer(ExternalRescoreSettings.DEFAULT_PROVIDER, defaultProvider::set);
            clusterSettings.addSettingsUpdateConsumer(ExternalRescoreSettings.FALLBACK_ON_ERROR, fallbackOnError::set);
            if (clusterSettings.get(SearchService.DEFAULT_SEARCH_TIMEOUT_SETTING.getKey())
                == SearchService.DEFAULT_SEARCH_TIMEOUT_SETTING) {
                clusterSettings.addSettingsUpdateConsumer(SearchService.DEFAULT_SEARCH_TIMEOUT_SETTING, defaultSearchTimeout::set);
            }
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
     * Unit-test constructor with pre-built drivers.
     */
    public ExternalRescoreService(
        RescoreDriverRegistry driverRegistry,
        Map<String, RescoreDriver> initialDrivers,
        @Nullable String defaultProvider,
        @Nullable String defaultIdField,
        int searchPoolMax,
        @Nullable ThreadContext threadContext
    ) {
        this.driverRegistry = Objects.requireNonNull(driverRegistry, "driverRegistry must not be null");
        this.dynamicAffixSettings = ExternalRescoreSettings.getDynamicProviderAffixSettings(driverRegistry);
        this.secureAffixSettings = ExternalRescoreSettings.getSecureProviderAffixSettings(driverRegistry);
        this.nodeSettings = Settings.EMPTY;
        this.searchPoolMax = Math.max(1, searchPoolMax);
        this.maxSelectorSlots = Integer.MAX_VALUE;
        this.latestSecureSnapshot = new AtomicReference<>(SecureSettingsSnapshot.empty());
        this.driverContext = null;
        this.completionExecutor = Runnable::run;
        this.retirementExecutor = Runnable::run;
        this.nodeClient = null;
        this.threadContext = threadContext;
        this.defaultProvider = new AtomicReference<>(defaultProvider != null ? defaultProvider : "");
        this.fallbackOnError = new AtomicBoolean(true);
        this.defaultSearchTimeout = new AtomicReference<>(SearchService.NO_TIMEOUT);
        for (Map.Entry<String, RescoreDriver> entry : initialDrivers.entrySet()) {
            String name = entry.getKey();
            QueryValidation.validateProviderName("provider", name);
            RescoreDriver driver = Objects.requireNonNull(entry.getValue());
            this.providers.put(
                name,
                new ManagedRescoreProvider(
                    name,
                    driver.type(),
                    driver,
                    defaultIdField != null ? defaultIdField : "",
                    RescoreScoreNormalization.COSINE_ES,
                    MissingScorePolicy.ZERO,
                    null,
                    Settings.EMPTY
                )
            );
        }
    }

    private static int resolveSearchPoolMax(ThreadPool threadPool) {
        try {
            ThreadPool.Info info = threadPool.info(ThreadPool.Names.SEARCH);
            if (info != null && info.getMax() > 0) {
                return info.getMax();
            }
        } catch (IllegalArgumentException ignored) {}
        return Math.max(1, Runtime.getRuntime().availableProcessors());
    }

    private static int resolveMaxWorkerThreads(ThreadPool threadPool, Settings settings) {
        try {
            ThreadPool.Info info = threadPool.info(ExternalKnnService.EXECUTOR_NAME);
            if (info != null && info.getMax() > 0) {
                return info.getMax();
            }
        } catch (IllegalArgumentException ignored) {}
        return ExternalKnnSettings.MAX_WORKER_THREADS.get(settings);
    }

    private static Executor boundedSelectorExecutor(Executor selectors, int capacity) {
        Semaphore slots = new Semaphore(capacity);
        return loop -> {
            if (slots.tryAcquire() == false) {
                boolean acquired = false;
                try {
                    acquired = slots.tryAcquire(500, TimeUnit.MILLISECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                if (acquired == false) {
                    throw new RejectedExecutionException("All external_rescore selector slots are in use");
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

    private SecureSettingsSnapshot snapshotSecureSettings(Settings source) {
        Map<String, char[]> copied = new HashMap<>();
        try {
            for (AffixSetting<SecureString> affix : secureAffixSettings) {
                for (String ns : affix.getNamespaces(source)) {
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
        Set<String> namespaces = discoverDynamicProviderNamespaces(startupSettings);
        validateProviderCount(namespaces, startupSettings);
        SecureSettingsSnapshot snap = retainLatestSecureSnapshot();
        Settings secureView = snap != null ? snap.asSettings() : Settings.EMPTY;
        try {
            synchronized (providerLifecycleLock) {
                List<RescoreDriver> created = new ArrayList<>();
                try {
                    for (String name : namespaces) {
                        QueryValidation.validateProviderName("provider", name);
                        Settings providerSlice = extractPlainDynamicProviderSettings(startupSettings, name);
                        String type = ExternalRescoreSettings.PROVIDER_TYPE.getConcreteSettingForNamespace(name).get(providerSlice);
                        if (type.isEmpty()) {
                            throw new IllegalArgumentException(
                                "Rescore provider [" + name + "] requires [" + ExternalRescoreSettings.PROVIDERS_PREFIX + name + ".type]"
                            );
                        }
                        RescoreDriverFactory factory = driverRegistry.requireFactory(type);
                        factory.validateProviderSettings(name, providerSlice);
                        factory.validateSecureSettings(name, secureView);
                        RescoreDriver driver = factory.create(name, startupSettings, providerSlice, secureView, driverContext);
                        created.add(driver);
                        providers.put(name, buildManagedProvider(name, factory.type(), driver, providerSlice));
                    }
                } catch (Throwable ex) {
                    for (RescoreDriver d : created) {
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

    private static ManagedRescoreProvider buildManagedProvider(
        String name,
        String type,
        RescoreDriver driver,
        Settings providerSlice
    ) {
        String idField = ExternalRescoreSettings.PROVIDER_ID_FIELD.getConcreteSettingForNamespace(name).get(providerSlice);
        RescoreScoreNormalization norm = ExternalRescoreSettings.PROVIDER_SCORE_NORMALIZATION
            .getConcreteSettingForNamespace(name)
            .get(providerSlice);
        MissingScorePolicy missingPolicy = ExternalRescoreSettings.PROVIDER_MISSING_SCORE_POLICY
            .getConcreteSettingForNamespace(name)
            .get(providerSlice);
        Boolean fallbackOverride = ExternalRescoreSettings.parseOptionalBoolean(
            ExternalRescoreSettings.PROVIDER_FALLBACK_ON_ERROR.getConcreteSettingForNamespace(name).get(providerSlice)
        );
        return new ManagedRescoreProvider(name, type, driver, idField, norm, missingPolicy, fallbackOverride, providerSlice);
    }

    private Set<String> discoverDynamicProviderNamespaces(Settings settings) {
        Set<String> namespaces = new LinkedHashSet<>();
        for (AffixSetting<?> affix : dynamicAffixSettings) {
            namespaces.addAll(affix.getNamespaces(settings));
        }
        return namespaces;
    }

    private Settings extractPlainDynamicProviderSettings(Settings source, String providerName) {
        Set<String> allowedKeys = new HashSet<>(dynamicAffixSettings.size() * 2);
        for (AffixSetting<?> affix : dynamicAffixSettings) {
            allowedKeys.add(affix.getConcreteSettingForNamespace(providerName).getKey());
        }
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

    private void validateProviderCount(Set<String> namespaces, Settings settings) {
        int activeCount = 0;
        int totalSelectorSlots = 0;
        for (String name : namespaces) {
            String type = ExternalRescoreSettings.PROVIDER_TYPE.getConcreteSettingForNamespace(name).get(settings);
            if (type.isEmpty() == false) {
                activeCount++;
                RescoreDriverFactory factory = driverRegistry.requireFactory(type);
                totalSelectorSlots += Math.max(0, factory.selectorSlotsRequired(name, nodeSettings, settings));
            }
        }
        if (activeCount > ExternalRescoreSettings.MAX_PROVIDERS) {
            throw new IllegalArgumentException(
                "Configured external_rescore providers [" + activeCount + "] exceed maximum [" + ExternalRescoreSettings.MAX_PROVIDERS + "]"
            );
        }
        if (totalSelectorSlots > maxSelectorSlots) {
            throw new IllegalArgumentException(
                "Configured external_rescore providers require ["
                    + totalSelectorSlots
                    + "] selector slots, exceeding available active budget ["
                    + maxSelectorSlots
                    + "] (increase external_knn.max_worker_threads or reduce providers/connections_per_endpoint)"
            );
        }
    }

    private void validateAllProviderUpdates(Settings effectiveSettings) {
        Set<String> namespaces = new LinkedHashSet<>();
        namespaces.addAll(providers.keySet());
        namespaces.addAll(discoverDynamicProviderNamespaces(nodeSettings));
        namespaces.addAll(discoverDynamicProviderNamespaces(effectiveSettings));

        Map<String, Settings> mergedByName = new LinkedHashMap<>();
        Map<String, String> typeByName = new LinkedHashMap<>();
        int activeCount = 0;
        int totalSelectorSlots = 0;
        for (String name : namespaces) {
            QueryValidation.validateProviderName("provider", name);
            Settings merged = extractPlainDynamicProviderSettings(effectiveSettings, name);
            String type = ExternalRescoreSettings.PROVIDER_TYPE.getConcreteSettingForNamespace(name).get(merged);
            mergedByName.put(name, merged);
            typeByName.put(name, type);
            if (type.isEmpty() == false) {
                activeCount++;
            }
        }
        if (activeCount > ExternalRescoreSettings.MAX_PROVIDERS) {
            throw new IllegalArgumentException(
                "Configured external_rescore providers [" + activeCount + "] exceed maximum [" + ExternalRescoreSettings.MAX_PROVIDERS + "]"
            );
        }

        SecureSettingsSnapshot snap = retainLatestSecureSnapshot();
        Settings secureView = snap != null ? snap.asSettings() : Settings.EMPTY;
        try {
            for (String name : namespaces) {
                Settings merged = mergedByName.get(name);
                String type = typeByName.get(name);
                ManagedRescoreProvider existing = providers.get(name);
                if (type.isEmpty() == false) {
                    RescoreDriverFactory factory = driverRegistry.requireFactory(type);
                    if (existing == null || type.equals(existing.type()) == false || merged.equals(existing.appliedSettings()) == false) {
                        factory.validateProviderSettings(name, merged);
                        factory.validateSecureSettings(name, secureView);
                    }
                    totalSelectorSlots += Math.max(0, factory.selectorSlotsRequired(name, nodeSettings, merged));
                } else {
                    if (existing != null && type.equals(existing.type()) && merged.equals(existing.appliedSettings())) {
                        continue;
                    }
                    if (merged.isEmpty() == false) {
                        throw new IllegalArgumentException(
                            "Rescore provider [" + name + "] requires [" + ExternalRescoreSettings.PROVIDERS_PREFIX + name + ".type]"
                        );
                    }
                }
            }
            if (totalSelectorSlots > maxSelectorSlots) {
                throw new IllegalArgumentException(
                    "Configured external_rescore providers require ["
                        + totalSelectorSlots
                        + "] selector slots, exceeding available active budget ["
                        + maxSelectorSlots
                        + "] (increase external_knn.max_worker_threads or reduce providers/connections_per_endpoint)"
                );
            }
        } finally {
            if (snap != null) {
                snap.release();
            }
        }
    }

    private void applyAllProviderUpdates(Settings effectiveDynamic) {
        List<ManagedRescoreProvider> providersToRetire = new ArrayList<>();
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
            List<String> removals = new ArrayList<>();
            List<String> updatesAndAdditions = new ArrayList<>();

            for (String name : namespaces) {
                Settings merged = extractPlainDynamicProviderSettings(effectiveDynamic, name);
                String desiredType = ExternalRescoreSettings.PROVIDER_TYPE.getConcreteSettingForNamespace(name).get(merged);
                ManagedRescoreProvider existing = providers.get(name);
                if (existing != null && desiredType.equals(existing.type()) && merged.equals(existing.appliedSettings())) {
                    continue;
                }
                if (existing == null && desiredType.isEmpty()) {
                    continue;
                }
                mergedByName.put(name, merged);
                desiredTypeByName.put(name, desiredType);
                if (desiredType.isEmpty()) {
                    removals.add(name);
                } else {
                    updatesAndAdditions.add(name);
                }
            }

            if (removals.isEmpty() && updatesAndAdditions.isEmpty()) {
                return;
            }

            SecureSettingsSnapshot snap = retainLatestSecureSnapshot();
            Settings secureView = snap != null ? snap.asSettings() : Settings.EMPTY;
            try {
                // Phase 1: remove deleted providers and initiate retirement immediately so idle
                // removed providers release selector permits before Phase 2 creates replacements.
                for (String name : removals) {
                    ManagedRescoreProvider removed = providers.remove(name);
                    if (removed != null) {
                        retiringProviders.add(removed);
                        retireProvider(removed);
                    }
                }
                for (String name : updatesAndAdditions) {
                    applySingleProviderLocked(name, mergedByName.get(name), desiredTypeByName.get(name), secureView, providersToRetire);
                }
            } finally {
                if (snap != null) {
                    snap.release();
                }
            }
        }
        for (ManagedRescoreProvider retired : providersToRetire) {
            retireProvider(retired);
        }
    }

    private void applySingleProviderLocked(
        String name,
        Settings merged,
        String desiredType,
        Settings secureView,
        List<ManagedRescoreProvider> providersToRetire
    ) {
        try {
            ManagedRescoreProvider existing = providers.get(name);
            RescoreDriverFactory factory = driverRegistry.requireFactory(desiredType);
            String idField = ExternalRescoreSettings.PROVIDER_ID_FIELD.getConcreteSettingForNamespace(name).get(merged);
            RescoreScoreNormalization norm = ExternalRescoreSettings.PROVIDER_SCORE_NORMALIZATION
                .getConcreteSettingForNamespace(name)
                .get(merged);
            MissingScorePolicy missingPolicy = ExternalRescoreSettings.PROVIDER_MISSING_SCORE_POLICY
                .getConcreteSettingForNamespace(name)
                .get(merged);
            Boolean fallbackOverride = ExternalRescoreSettings.parseOptionalBoolean(
                ExternalRescoreSettings.PROVIDER_FALLBACK_ON_ERROR.getConcreteSettingForNamespace(name).get(merged)
            );
            if (existing != null && existing.type().equals(factory.type())) {
                factory.validateProviderSettings(name, merged);
                existing.driver().updateDynamicSettings(merged);
                existing.updateMetadataAndSettings(idField, norm, missingPolicy, fallbackOverride, merged);
            } else {
                factory.validateProviderSettings(name, merged);
                factory.validateSecureSettings(name, secureView);
                RescoreDriver replacement = factory.create(name, nodeSettings, merged, secureView, driverContext);
                ManagedRescoreProvider managed = new ManagedRescoreProvider(
                    name,
                    factory.type(),
                    replacement,
                    idField,
                    norm,
                    missingPolicy,
                    fallbackOverride,
                    merged
                );
                providers.put(name, managed);
                if (existing != null) {
                    retiringProviders.add(existing);
                    providersToRetire.add(existing);
                }
            }
        } catch (Exception ex) {
            logger.error(
                "Failed to apply dynamic settings update for external_rescore provider [{}]; retaining previous state",
                name,
                ex
            );
        }
    }

    private void retireProvider(ManagedRescoreProvider retired) {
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
            return;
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

    @Nullable
    public ThreadContext threadContext() {
        return threadContext;
    }

    public Executor completionExecutor() {
        return completionExecutor;
    }

    @Nullable
    public ScheduledExecutorService scheduler() {
        return driverContext != null ? driverContext.scheduler() : null;
    }

    public TimeValue defaultSearchTimeout() {
        return defaultSearchTimeout.get();
    }

    /**
     * Releases an ephemeral shard {@code ReaderContext} owned by a multi-shard {@code query_then_fetch}
     * {@link QuerySearchResult} when Stage 2 async rescoring aborts (or drops 100% of hits so
     * {@code qsr.hasSearchContext()} flips to {@code false}). Callers must invoke this under the
     * restored request {@link ThreadContext} so X-Pack Security authorizes the close action.
     */
    public void freeAbandonedQueryContext(QuerySearchResult qsr) {
        if (nodeClient == null || qsr == null || qsr.getContextId() == null) {
            return;
        }
        QuerySearchResult localTemp = null;
        try {
            SearchPhaseResult targetResult = qsr;
            SearchShardTarget origTarget = qsr.getSearchShardTarget();
            // Strip any CCS clusterAlias so ClearScrollController closes the local shard context directly
            // without attempting a remote-cluster lookup on a CCS data node.
            if (origTarget != null && origTarget.getClusterAlias() != null) {
                SearchShardTarget localTarget = new SearchShardTarget(origTarget.getNodeId(), origTarget.getShardId(), null);
                localTemp = new QuerySearchResult(qsr.getContextId(), localTarget, null);
                targetResult = localTemp;
            }
            BytesReference encoded = SearchContextId.encode(
                List.of(targetResult),
                Map.of(),
                TransportVersion.current(),
                ShardSearchFailure.EMPTY_ARRAY
            );
            nodeClient.execute(
                TransportClosePointInTimeAction.TYPE,
                new ClosePointInTimeRequest(encoded),
                ActionListener.wrap(
                    resp -> {},
                    ex -> logger.debug("Best-effort free of abandoned external_rescore reader context failed", ex)
                )
            );
        } catch (Throwable t) {
            logger.debug("Best-effort free of abandoned external_rescore reader context failed", t);
        } finally {
            if (localTemp != null) {
                localTemp.decRef();
            }
        }
    }

    public int syncFallbackConcurrencyCap(ManagedRescoreProvider provider) {
        int headroom = Math.max(1, searchPoolMax - 2);
        return Math.min(provider.driver().maxConcurrentRequests(), headroom);
    }

    private boolean tryAcquireNodeSyncSlot(int limit) {
        while (true) {
            int cur = activeSyncFallbacks.get();
            if (cur >= limit) {
                return false;
            }
            if (activeSyncFallbacks.compareAndSet(cur, cur + 1)) {
                return true;
            }
        }
    }

    private void releaseNodeSyncSlot() {
        activeSyncFallbacks.decrementAndGet();
    }

    public ManagedRescoreProvider resolveProvider(@Nullable String requestedProvider) throws ClientClosedException {
        if (stopped.get()) {
            throw new ClientClosedException("ExternalRescoreService is stopped");
        }
        if (requestedProvider != null && requestedProvider.isBlank() == false) {
            ManagedRescoreProvider provider = providers.get(requestedProvider);
            if (provider == null) {
                if (stopped.get()) {
                    throw new ClientClosedException("ExternalRescoreService is stopped");
                }
                throw new RescoreValidationException("Unknown external_rescore provider [" + requestedProvider + "]");
            }
            return provider;
        }
        String def = defaultProvider.get();
        if (def != null && def.isBlank() == false) {
            ManagedRescoreProvider provider = providers.get(def);
            if (provider == null) {
                if (stopped.get()) {
                    throw new ClientClosedException("ExternalRescoreService is stopped");
                }
                throw new RescoreValidationException(
                    "Configured external_rescore.default_provider [" + def + "] is not defined"
                );
            }
            return provider;
        }
        Iterator<ManagedRescoreProvider> it = providers.values().iterator();
        if (it.hasNext() == false) {
            if (stopped.get()) {
                throw new ClientClosedException("ExternalRescoreService is stopped");
            }
            throw new RescoreValidationException(
                "No external_rescore providers are configured (define external_rescore.providers.<name>.type)"
            );
        }
        ManagedRescoreProvider first = it.next();
        if (it.hasNext() == false) {
            return first;
        }
        throw new RescoreValidationException(
            "Multiple external_rescore providers are configured; specify [provider] in external_rescore or set [external_rescore.default_provider]"
        );
    }

    public boolean resolveDefaultFallbackOnError(@Nullable ManagedRescoreProvider provider) {
        if (provider != null && provider.fallbackOnErrorOverride() != null) {
            return provider.fallbackOnErrorOverride();
        }
        return fallbackOnError.get();
    }

    public CompletableFuture<RescoreResponse> rescoreAsync(ManagedRescoreProvider provider, RescoreRequest request) {
        if (stopped.get()) {
            return CompletableFuture.failedFuture(new ClientClosedException("ExternalRescoreService is stopped"));
        }
        ManagedRescoreProvider active = provider;
        if (active.tryAcquireDispatch() == false) {
            // Re-resolve once in case a live settings or keystore reload swapped the provider concurrently
            // between Stage 1 (innerBuildContext) and Stage 2 (async transport dispatch).
            ManagedRescoreProvider refreshed = providers.get(provider.name());
            if (refreshed != null && refreshed != active && refreshed.type().equals(active.type()) && refreshed.tryAcquireDispatch()) {
                active = refreshed;
            } else {
                return CompletableFuture.failedFuture(
                    new ClientClosedException("external_rescore provider [" + provider.name() + "] was replaced or removed")
                );
            }
        }
        final ManagedRescoreProvider boundProvider = active;
        AtomicBoolean released = new AtomicBoolean(false);
        Runnable releaseOnce = () -> {
            if (released.compareAndSet(false, true)) {
                boundProvider.releaseDispatch();
            }
        };
        try {
            CompletableFuture<RescoreResponse> driverFuture = boundProvider.driver().rescoreAsync(request);
            CompletableFuture<RescoreResponse> outer = new CompletableFuture<>();
            driverFuture.whenComplete((resp, err) -> {
                releaseOnce.run();
                if (err != null) {
                    outer.completeExceptionally(err);
                } else {
                    outer.complete(resp);
                }
            });
            outer.whenComplete((resp, err) -> {
                if (outer.isCancelled()) {
                    driverFuture.cancel(true);
                }
            });
            return outer;
        } catch (Throwable t) {
            releaseOnce.run();
            return CompletableFuture.failedFuture(t);
        }
    }

    public RescoreResponse rescoreBlocking(ManagedRescoreProvider provider, RescoreRequest request) throws Exception {
        return rescoreBlocking(provider, request, null);
    }

    /**
     * Synchronous fallback path used only when the two-stage async transport handoff is not eligible
     * (1-shard query+fetch, {@code collapse}, {@code explain: true}, {@code profile: true}, or non-tail
     * chained rescorer). Protected by a node-wide {@code min(max_concurrent_requests, max(1, searchPoolMax - 2))}
     * concurrency cap and cooperative search cancellation polling so sync fallback never starves
     * unrelated Elasticsearch searches or ignores {@code _tasks/_cancel}.
     */
    public RescoreResponse rescoreBlocking(
        ManagedRescoreProvider provider,
        RescoreRequest request,
        @Nullable Runnable cancellationChecker
    ) throws Exception {
        int syncCap = syncFallbackConcurrencyCap(provider);
        if (tryAcquireNodeSyncSlot(syncCap) == false) {
            throw new RejectedExecutionException(
                "external_rescore sync fallback concurrency limit [" + syncCap + "] reached for provider [" + provider.name() + "]"
            );
        }
        try {
            if (cancellationChecker != null) {
                cancellationChecker.run();
            }
            CompletableFuture<RescoreResponse> future = rescoreAsync(provider, request);
            long outerWaitNanos = Math.max(TimeUnit.SECONDS.toNanos(1), provider.driver().timeoutNanos() + TimeUnit.SECONDS.toNanos(2));
            long deadlineNanos = System.nanoTime() + outerWaitNanos;
            long pollSliceNanos = TimeUnit.MILLISECONDS.toNanos(25);
            try {
                while (true) {
                    if (cancellationChecker != null) {
                        try {
                            cancellationChecker.run();
                        } catch (Throwable cancelEx) {
                            future.cancel(true);
                            throw cancelEx;
                        }
                    }
                    long remaining = deadlineNanos - System.nanoTime();
                    if (remaining <= 0L) {
                        future.cancel(true);
                        throw new TimeoutException("Timed out waiting for external_rescore provider [" + provider.name() + "]");
                    }
                    long wait = cancellationChecker != null ? Math.min(remaining, pollSliceNanos) : remaining;
                    try {
                        return future.get(wait, TimeUnit.NANOSECONDS);
                    } catch (TimeoutException sliceTimeout) {
                        if (cancellationChecker == null || (deadlineNanos - System.nanoTime()) <= 0L) {
                            future.cancel(true);
                            throw new TimeoutException("Timed out waiting for external_rescore provider [" + provider.name() + "]");
                        }
                    }
                }
            } catch (InterruptedException e) {
                future.cancel(true);
                Thread.currentThread().interrupt();
                throw new TaskCancelledException("Interrupted waiting for external_rescore provider [" + provider.name() + "]");
            } catch (java.util.concurrent.CancellationException e) {
                future.cancel(true);
                throw new TaskCancelledException("Cancelled waiting for external_rescore provider [" + provider.name() + "]");
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof Exception ex) {
                    throw ex;
                }
                if (cause instanceof Error err) {
                    throw err;
                }
                throw new IllegalStateException("Unexpected external_rescore failure", cause);
            }
        } finally {
            releaseNodeSyncSlot();
        }
    }

    public void recordDegradationWarning(String sanitizedReason) {
        if (threadContext == null || sanitizedReason == null || sanitizedReason.isBlank()) {
            return;
        }
        String safe = ExternalKnnService.sanitizeHeaderValue(sanitizedReason);
        if (safe.isBlank()) {
            return;
        }
        threadContext.addResponseHeader(ExternalKnnService.DEGRADED_HEADER, "true");
        var existingReasons = threadContext.getResponseHeaders().get(ExternalKnnService.DEGRADED_REASON_HEADER);
        if (existingReasons != null && existingReasons.size() >= MAX_DEGRADED_REASON_HEADERS) {
            return;
        }
        threadContext.addResponseHeader(ExternalKnnService.WARNING_HEADER, "299 Elasticsearch-external-knn \"" + safe + "\"");
        threadContext.addResponseHeader(ExternalKnnService.DEGRADED_REASON_HEADER, safe);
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
                for (ManagedRescoreProvider managed : providers.values()) {
                    RescoreDriverFactory factory = driverRegistry.requireFactory(managed.type());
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
        private final List<ManagedRescoreProvider> rotated;
        private final AtomicBoolean finalized = new AtomicBoolean(false);

        private ReloadHandle(
            @Nullable SecureSettingsSnapshot previousSnapshot,
            SecureSettingsSnapshot nextSnapshot,
            List<ManagedRescoreProvider> rotated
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
                for (ManagedRescoreProvider managed : rotated) {
                    try {
                        managed.driver().reloadCredentials(previousSecureView);
                    } catch (Throwable rollbackEx) {
                        logger.error(
                            "Failed to roll back credentials for external_rescore provider [{}] after cross-service reload failure",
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
                for (ManagedRescoreProvider managed : providers.values()) {
                    RescoreDriverFactory factory = driverRegistry.requireFactory(managed.type());
                    factory.validateSecureSettings(managed.name(), nextSecureView);
                }
                SecureSettingsSnapshot previousSnapshot = latestSecureSnapshot.get();
                Settings previousSecureView = previousSnapshot != null ? previousSnapshot.asSettings() : Settings.EMPTY;
                List<ManagedRescoreProvider> rotated = new ArrayList<>(providers.size());
                try {
                    for (ManagedRescoreProvider managed : providers.values()) {
                        managed.driver().reloadCredentials(nextSecureView);
                        rotated.add(managed);
                    }
                    latestSecureSnapshot.set(nextSnapshot);
                    handedOff = true;
                    return new ReloadHandle(previousSnapshot, nextSnapshot, rotated);
                } catch (Throwable ex) {
                    for (ManagedRescoreProvider managed : rotated) {
                        try {
                            managed.driver().reloadCredentials(previousSecureView);
                        } catch (Throwable rollbackEx) {
                            ex.addSuppressed(rollbackEx);
                            logger.error(
                                "Failed to roll back credentials for external_rescore provider [{}] after reload failure",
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
        List<ManagedRescoreProvider> toClose;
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
            for (ManagedRescoreProvider managed : toClose) {
                managed.markClosedWithoutCallback();
            }
        }
        Set<RescoreDriver> closedDrivers = Collections.newSetFromMap(new IdentityHashMap<>());
        for (ManagedRescoreProvider managed : toClose) {
            if (closedDrivers.add(managed.driver())) {
                closeQuietly(managed.driver());
            }
        }
    }

    private void closeAsyncOrQuietly(RescoreDriver driver, @Nullable Runnable afterClose) {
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

    private static void closeQuietly(RescoreDriver driver) {
        try {
            driver.close();
        } catch (Exception ex) {
            logger.warn("Error closing external_rescore driver [{}]", driver.type(), ex);
        }
    }
}
