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
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.externalknn.es.ExternalScoreQueryBuilder;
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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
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

    /** Minimum non-selector worker threads reserved in {@code external_knn} for callbacks, DNS, and HTTP/2. */
    private static final int RESERVED_CALLBACK_THREADS = 3;

    /** Standard RFC 7234 HTTP Warning response header emitted on graceful degradation. */
    public static final String WARNING_HEADER = "Warning";
    /** Machine-readable response header flag ({@code "true"}) emitted when {@code external_knn} degrades. */
    public static final String DEGRADED_HEADER = "X-External-Knn-Degraded";
    /** Sanitized degradation reason header emitted alongside {@link #DEGRADED_HEADER}. */
    public static final String DEGRADED_REASON_HEADER = "X-External-Knn-Degraded-Reason";
    private static final int MAX_DEGRADED_REASON_HEADERS = 3;
    private static final int MAX_DEGRADED_REASON_LENGTH = 512;

    /**
     * Active provider entry holding its live {@link KnnDriver} and optional per-provider policy overrides.
     */
    public static final class ManagedProvider {
        private final String name;
        private final String type;
        private final KnnDriver driver;
        private volatile Boolean fallbackOnErrorOverride;
        private volatile ExecutionMode executionModeOverride;

        ManagedProvider(
            String name,
            String type,
            KnnDriver driver,
            @Nullable Boolean fallbackOnErrorOverride,
            @Nullable ExecutionMode executionModeOverride
        ) {
            this.name = Objects.requireNonNull(name, "name must not be null");
            this.type = Objects.requireNonNull(type, "type must not be null");
            this.driver = Objects.requireNonNull(driver, "driver must not be null");
            this.fallbackOnErrorOverride = fallbackOnErrorOverride;
            this.executionModeOverride = executionModeOverride;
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

        void updateOverrides(@Nullable Boolean fallbackOverride, @Nullable ExecutionMode modeOverride) {
            this.fallbackOnErrorOverride = fallbackOverride;
            this.executionModeOverride = modeOverride;
        }
    }

    /**
     * Result of searching an external KNN provider and partitioning into {@link ExternalScoreQueryBuilder},
     * including an optional partial-failure/coverage message.
     */
    public record PartitionResult(ExternalScoreQueryBuilder scoreQuery, @Nullable String partialFailureMessage) {}

    private final DriverRegistry driverRegistry;
    private final List<AffixSetting<?>> dynamicAffixSettings;
    private final Settings nodeSettings;
    private final int maxWorkerThreads;
    private final AtomicReference<Settings> latestSecureSettings;
    @Nullable
    private final DriverContext driverContext;
    private final Supplier<ClusterState> clusterStateSupplier;
    @Nullable
    private final ThreadContext threadContext;
    private final AtomicReference<String> defaultProvider;
    private final AtomicBoolean fallbackOnError;
    private final AtomicReference<ExecutionMode> executionMode;
    private final ConcurrentHashMap<String, ManagedProvider> providers = new ConcurrentHashMap<>();
    private final Object providerLifecycleLock = new Object();
    private final AtomicBoolean stopped = new AtomicBoolean(false);

    public ExternalKnnService(
        Settings settings,
        ClusterService clusterService,
        ThreadPool threadPool,
        DriverRegistry driverRegistry
    ) {
        Objects.requireNonNull(settings, "settings must not be null");
        Objects.requireNonNull(clusterService, "clusterService must not be null");
        Objects.requireNonNull(threadPool, "threadPool must not be null");
        this.driverRegistry = Objects.requireNonNull(driverRegistry, "driverRegistry must not be null");
        this.dynamicAffixSettings = ExternalKnnSettings.getDynamicProviderAffixSettings(driverRegistry);
        this.nodeSettings = settings;
        this.maxWorkerThreads = resolveMaxWorkerThreads(threadPool, settings);
        this.latestSecureSettings = new AtomicReference<>(settings);
        int maxPossibleSelectors = Math.min(
            ExternalKnnSettings.MAX_PROVIDERS,
            Math.max(0, this.maxWorkerThreads - RESERVED_CALLBACK_THREADS)
        );
        int guaranteedNonSelectorThreads = Math.max(1, this.maxWorkerThreads - maxPossibleSelectors);
        int sharedDnsPermits = Math.max(1, Math.min(8, guaranteedNonSelectorThreads - 2));
        this.driverContext = new DriverContext(
            threadPool.executor(EXECUTOR_NAME),
            threadPool.getThreadContext(),
            threadPool.scheduler(),
            this.maxWorkerThreads,
            new Semaphore(sharedDnsPermits)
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
            // Batch-level validation across ALL provider namespaces before individual affix updates apply,
            // preventing batch MAX_PROVIDERS bypass and shared-pool Redis selector thread exhaustion.
            clusterSettings.addSettingsUpdateConsumer(
                ignored -> {},
                List.of(ExternalKnnSettings.PROVIDER_TYPE),
                this::validateGlobalProviderBatchLimits
            );
            clusterSettings.addAffixGroupUpdateConsumer(dynamicAffixSettings, this::applyProviderUpdate, this::validateProviderUpdate);
        } catch (Throwable t) {
            closeAllProviders();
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
        this.nodeSettings = Settings.EMPTY;
        this.maxWorkerThreads = 64;
        this.latestSecureSettings = new AtomicReference<>(Settings.EMPTY);
        this.driverContext = null;
        this.clusterStateSupplier = Objects.requireNonNull(clusterStateSupplier, "clusterStateSupplier must not be null");
        this.threadContext = threadContext;
        this.defaultProvider = new AtomicReference<>(defaultProvider != null ? defaultProvider : "");
        this.fallbackOnError = new AtomicBoolean(true);
        this.executionMode = new AtomicReference<>(ExecutionMode.COORDINATOR);
        for (Map.Entry<String, KnnDriver> entry : initialDrivers.entrySet()) {
            String name = entry.getKey();
            QueryValidation.validateProviderName("provider", name);
            KnnDriver driver = Objects.requireNonNull(entry.getValue(), "driver must not be null");
            this.providers.put(name, new ManagedProvider(name, driver.type(), driver, null, null));
        }
    }

    private void initializeNodeProviders(Settings startupSettings) {
        // Discover ONLY from plain dynamic provider settings — never from SecureSettings (keystore)
        // or node-only static tuning settings — so dynamic cluster providers with pre-staged keystore
        // secrets or node-level tuning never crash node startup before cluster state recovery.
        Set<String> namespaces = discoverDynamicProviderNamespaces(startupSettings);
        validateProviderCountAndThreadHeadroom(namespaces, startupSettings);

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
                    factory.validateSecureSettings(name, startupSettings);
                    KnnDriver driver = factory.create(name, startupSettings, providerSlice, startupSettings, driverContext);
                    created.add(driver);
                    Boolean fallbackOverride = ExternalKnnSettings.parseOptionalBoolean(
                        ExternalKnnSettings.PROVIDER_FALLBACK_ON_ERROR.getConcreteSettingForNamespace(name).get(providerSlice)
                    );
                    ExecutionMode modeOverride = ExternalKnnSettings.parseOptionalExecutionMode(
                        ExternalKnnSettings.PROVIDER_EXECUTION_MODE.getConcreteSettingForNamespace(name).get(providerSlice)
                    );
                    providers.put(name, new ManagedProvider(name, factory.type(), driver, fallbackOverride, modeOverride));
                }
            } catch (Throwable ex) {
                for (KnnDriver d : created) {
                    closeQuietly(d);
                }
                providers.clear();
                throw ex;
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
        return source.filter(key -> isAllowedDynamicKey(key, allowedKeys));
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

    private Settings mergeProviderSettings(String providerName, Settings dynamicForProvider) {
        Settings nodeDynamic = extractPlainDynamicProviderSettings(nodeSettings, providerName);
        Settings incomingDynamic = extractPlainDynamicProviderSettings(dynamicForProvider, providerName);
        if (nodeDynamic.isEmpty()) {
            return incomingDynamic;
        }
        if (incomingDynamic.isEmpty()) {
            return nodeDynamic;
        }
        return Settings.builder().put(nodeDynamic).put(incomingDynamic).build();
    }

    private void validateGlobalProviderBatchLimits(Settings effectiveSettings) {
        Set<String> namespaces = new LinkedHashSet<>();
        namespaces.addAll(ExternalKnnSettings.PROVIDER_TYPE.getNamespaces(nodeSettings));
        namespaces.addAll(ExternalKnnSettings.PROVIDER_TYPE.getNamespaces(effectiveSettings));

        int activeCount = 0;
        int redisCount = 0;
        for (String name : namespaces) {
            QueryValidation.validateProviderName("provider", name);
            String type = ExternalKnnSettings.PROVIDER_TYPE.getConcreteSettingForNamespace(name).get(effectiveSettings);
            if (type.isEmpty()) {
                continue;
            }
            activeCount++;
            if ("redis".equals(type)) {
                redisCount++;
            }
        }
        enforceProviderLimits(activeCount, redisCount);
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

    private void enforceProviderLimits(int activeCount, int redisCount) {
        if (activeCount > ExternalKnnSettings.MAX_PROVIDERS) {
            throw new IllegalArgumentException(
                "Configured external_knn providers [" + activeCount + "] exceed maximum [" + ExternalKnnSettings.MAX_PROVIDERS + "]"
            );
        }
        int maxRedisProviders = Math.max(0, maxWorkerThreads - RESERVED_CALLBACK_THREADS);
        if (redisCount > maxRedisProviders) {
            throw new IllegalArgumentException(
                "Configured Redis providers ["
                    + redisCount
                    + "] exceed safe limit ["
                    + maxRedisProviders
                    + "] for external_knn thread pool max ["
                    + maxWorkerThreads
                    + "] (each Redis provider pins 1 selector thread; increase external_knn.max_worker_threads)"
            );
        }
    }

    private void validateProviderUpdate(String providerName, Settings dynamicForProvider) {
        QueryValidation.validateProviderName("provider", providerName);
        Settings merged = mergeProviderSettings(providerName, dynamicForProvider);
        String type = ExternalKnnSettings.PROVIDER_TYPE.getConcreteSettingForNamespace(providerName).get(merged);
        if (type.isEmpty()) {
            if (merged.isEmpty()) {
                return; // Dynamic provider removal (keystore & node-only settings are ignored safely)
            }
            throw new IllegalArgumentException(
                "Provider [" + providerName + "] requires [" + ExternalKnnSettings.PROVIDERS_PREFIX + providerName + ".type]"
            );
        }
        KnnDriverFactory factory = driverRegistry.requireFactory(type);
        factory.validateProviderSettings(providerName, merged);
        // Validate keystore secrets now so applyProviderUpdate cannot fail on the cluster applier thread.
        factory.validateSecureSettings(providerName, latestSecureSettings.get());
    }

    private void applyProviderUpdate(String providerName, Settings dynamicForProvider) {
        KnnDriver driverToClose = null;
        synchronized (providerLifecycleLock) {
            if (stopped.get()) {
                return;
            }
            try {
                Settings merged = mergeProviderSettings(providerName, dynamicForProvider);
                String type = ExternalKnnSettings.PROVIDER_TYPE.getConcreteSettingForNamespace(providerName).get(merged);
                ManagedProvider existing = providers.get(providerName);
                if (type.isEmpty()) {
                    if (existing != null) {
                        providers.remove(providerName);
                        driverToClose = existing.driver();
                    }
                } else {
                    KnnDriverFactory factory = driverRegistry.requireFactory(type);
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
                        existing.updateOverrides(fallbackOverride, modeOverride);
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
                        Settings secure = latestSecureSettings.get();
                        factory.validateSecureSettings(providerName, secure);
                        KnnDriver replacement = factory.create(providerName, nodeSettings, merged, secure, driverContext);
                        ManagedProvider managed = new ManagedProvider(providerName, factory.type(), replacement, fallbackOverride, modeOverride);
                        providers.put(providerName, managed);
                        if (existing != null) {
                            driverToClose = existing.driver();
                        }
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
        // Close replaced/removed driver outside providerLifecycleLock and off the cluster applier thread.
        if (driverToClose != null) {
            closeAsyncOrQuietly(driverToClose);
        }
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

    /**
     * Executes a targeted single-shard search for {@code execution_mode=shard} without cross-shard
     * scatter-gather and returns sorted, deduplicated hits ready for {@code ExternalSliceQuery}.
     */
    public ShardPartitioner.PartitionedHits searchShardBlocking(
        ManagedProvider provider,
        ShardContext shard,
        KnnSearchRequest request
    ) throws Exception {
        if (stopped.get()) {
            throw new ClientClosedException("ExternalKnnService is stopped");
        }
        KnnDriver driver = provider.driver();
        CompletableFuture<KnnHitList> future = new CompletableFuture<>();
        driver.searchShard(shard, request, new ActionListener<>() {
            @Override
            public void onResponse(KnnHitList hits) {
                future.complete(hits);
            }

            @Override
            public void onFailure(Exception e) {
                future.completeExceptionally(e);
            }
        });
        long outerWaitNanos = Math.max(TimeUnit.SECONDS.toNanos(1), driver.timeoutNanos() + TimeUnit.SECONDS.toNanos(2));
        final KnnHitList hits;
        try {
            hits = future.get(outerWaitNanos, TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TaskCancelledException(
                "Interrupted waiting for external_knn provider [" + provider.name() + "] shard [" + shard.shardId() + "] search"
            );
        } catch (TimeoutException e) {
            throw new TimeoutException(
                "Timed out waiting for external_knn provider [" + provider.name() + "] shard [" + shard.shardId() + "] search"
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
        provider.driver().searchGlobal(
            request,
            listener.delegateFailure((l, hits) -> {
                String partialMsg = hits != null ? hits.partialFailureMessage() : null;
                PartitionResult result;
                if (hits == null || hits.isEmpty()) {
                    result = new PartitionResult(ExternalScoreQueryBuilder.empty(request.idField()), partialMsg);
                } else {
                    ClusterState state = clusterStateSupplier.get();
                    ShardPartitioner.PartitionedHits partitioned = ShardPartitioner.partition(hits, state, targetIndex);
                    result = new PartitionResult(
                        ExternalScoreQueryBuilder.fromPartitionedHits(request.idField(), partitioned),
                        partialMsg
                    );
                }
                l.onResponse(result);
            })
        );
    }

    /**
     * Two-phase reload of secure keystore credentials: validates ALL active providers first so
     * invalid certificates or secrets fail {@code POST /_nodes/reload_secure_settings} without
     * poisoning {@link #latestSecureSettings} or partially applying credentials.
     */
    public void reloadCredentials(Settings settingsToLoad) {
        Objects.requireNonNull(settingsToLoad, "settingsToLoad must not be null");
        synchronized (providerLifecycleLock) {
            if (stopped.get()) {
                return;
            }
            for (ManagedProvider managed : providers.values()) {
                KnnDriverFactory factory = driverRegistry.requireFactory(managed.type());
                factory.validateSecureSettings(managed.name(), settingsToLoad);
            }
            Settings previousSecure = latestSecureSettings.get();
            List<ManagedProvider> rotated = new ArrayList<>(providers.size());
            try {
                for (ManagedProvider managed : providers.values()) {
                    managed.driver().reloadCredentials(settingsToLoad);
                    rotated.add(managed);
                }
                latestSecureSettings.set(settingsToLoad);
            } catch (Throwable ex) {
                for (ManagedProvider managed : rotated) {
                    try {
                        managed.driver().reloadCredentials(previousSecure);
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
    }

    private void closeAllProviders() {
        List<KnnDriver> toClose;
        synchronized (providerLifecycleLock) {
            stopped.set(true);
            toClose = new ArrayList<>(providers.size());
            for (ManagedProvider managed : providers.values()) {
                toClose.add(managed.driver());
            }
            providers.clear();
        }
        for (KnnDriver driver : toClose) {
            closeQuietly(driver);
        }
    }

    private void closeAsyncOrQuietly(KnnDriver driver) {
        if (driverContext != null) {
            try {
                driverContext.executor().execute(() -> closeQuietly(driver));
                return;
            } catch (RejectedExecutionException ignored) {
                // Fall back to synchronous close if executor is shutting down
            }
        }
        closeQuietly(driver);
    }

    private static void closeQuietly(KnnDriver driver) {
        try {
            driver.close();
        } catch (Exception ex) {
            logger.warn("Error closing external_knn driver [{}]", driver.providerName(), ex);
        }
    }
}
