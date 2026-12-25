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

package org.elasticsearch.plugin.externalknn.driver.qdrant;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.externalknn.http.BoundedByteArraySubscriber;
import org.elasticsearch.plugin.externalknn.http.HttpClientSupport;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;
import org.elasticsearch.plugin.externalknn.util.HitGatherer;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Supplier;
import javax.net.ssl.SSLContext;

/**
 * Fully non-blocking Qdrant REST client built purely on JDK 21's {@link java.net.http.HttpClient}
 * (zero third-party runtime dependencies).
 * <p>
 * Supports both:
 * <ul>
 *   <li>Single-node / Qdrant Cloud / Qdrant distributed cluster routing ({@code scatter_gather=false},
 *       default): round-robin with failover retry on transient failures in coordinator mode, plus
 *       deterministic 1-hop endpoint routing ({@code endpoints[shardId % N]}) + {@code shard_key}
 *       in shard mode.</li>
 *   <li>Direct 2-hop standalone shard scatter-gather ({@code scatter_gather=true}): parallel async
 *       fanout across all configured Qdrant shards in coordinator mode with top-k merge and optional
 *       partial-result degradation.</li>
 * </ul>
 */
public final class AsyncQdrantClient implements AutoCloseable {

    private static final Logger logger = LogManager.getLogger(AsyncQdrantClient.class);

    private static final long MIN_RETRY_BUDGET_NANOS = TimeUnit.MILLISECONDS.toNanos(2);

    public static final class QdrantSaturatedException extends IOException {
        public QdrantSaturatedException(String message) {
            super(message);
        }
    }

    private record ConfigSnapshot(
        List<QdrantEndpoint> endpoints,
        QdrantHttpVersion httpVersion,
        long timeoutNanos,
        long connectTimeoutNanos,
        int maxConcurrentRequests,
        boolean scatterGather,
        boolean allowPartialResults,
        int defaultHnswEf,
        boolean defaultExact,
        boolean defaultIndexedOnly,
        boolean defaultIdFromPointId,
        @Nullable String defaultConsistency,
        String authHeader,
        String authScheme,
        @Nullable String apiKey,
        @Nullable byte[] caCertDigest,
        HttpClientSupport.ClientLease clientLease
    ) {}

    private record QuerySpec(
        String collection,
        String idField,
        int k,
        boolean idFromPointId,
        DistanceMetric metric,
        @Nullable String consistency,
        byte[] payload
    ) {}

    private final Executor executor;
    @Nullable
    private final ThreadContext threadContext;
    @Nullable
    private final ScheduledExecutorService scheduler;
    private final AtomicReference<ConfigSnapshot> configRef;
    private final Set<HttpClient> retiringClients = ConcurrentHashMap.newKeySet();
    private final Set<ScheduledFuture<?>> retirementFutures = ConcurrentHashMap.newKeySet();
    private final AtomicInteger roundRobin = new AtomicInteger(0);
    private final AtomicInteger inFlight = new AtomicInteger(0);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Object configLock = new Object();

    public AsyncQdrantClient(
        Executor executor,
        @Nullable ThreadContext threadContext,
        @Nullable ScheduledExecutorService scheduler,
        List<String> endpointSpecs,
        QdrantHttpVersion httpVersion,
        TimeValue timeout,
        TimeValue connectTimeout,
        int maxConcurrentRequests,
        boolean scatterGather,
        boolean allowPartialResults,
        int defaultHnswEf,
        boolean defaultExact,
        boolean defaultIndexedOnly,
        boolean defaultIdFromPointId,
        @Nullable String defaultConsistency,
        String authHeader,
        String authScheme,
        @Nullable SecureString apiKey,
        @Nullable SecureString tlsCaCert
    ) {
        this.executor = Objects.requireNonNull(executor, "executor must not be null");
        this.threadContext = threadContext;
        this.scheduler = scheduler;
        Objects.requireNonNull(httpVersion, "httpVersion must not be null");
        Objects.requireNonNull(timeout, "timeout must not be null");
        Objects.requireNonNull(connectTimeout, "connectTimeout must not be null");
        Objects.requireNonNull(authHeader, "authHeader must not be null");
        if (maxConcurrentRequests < 1) {
            throw new IllegalArgumentException("maxConcurrentRequests must be >= 1, got [" + maxConcurrentRequests + "]");
        }

        List<QdrantEndpoint> endpoints = parseNonEmptyEndpoints(endpointSpecs);
        String resolvedApiKey = extractOptionalApiKey(apiKey);
        byte[] caCertPem = HttpClientSupport.extractOptionalPemBytes(tlsCaCert);
        byte[] caDigest = caCertPem != null ? sha256(caCertPem) : null;
        SSLContext sslContext = null;
        try {
            if (caCertPem != null) {
                sslContext = HttpClientSupport.buildSslContextFromPem(caCertPem, "qdrant tls.ca_cert");
            }
        } finally {
            if (caCertPem != null) {
                Arrays.fill(caCertPem, (byte) 0);
            }
        }

        warnIfPlaintextApiKey(endpoints, resolvedApiKey);

        HttpClient client = buildHttpClient(httpVersion, connectTimeout.nanos(), sslContext);
        this.configRef = new AtomicReference<>(
            new ConfigSnapshot(
                endpoints,
                httpVersion,
                timeout.nanos(),
                connectTimeout.nanos(),
                maxConcurrentRequests,
                scatterGather,
                allowPartialResults,
                defaultHnswEf,
                defaultExact,
                defaultIndexedOnly,
                defaultIdFromPointId,
                normalizeOptional(defaultConsistency),
                authHeader,
                authScheme != null ? authScheme : "",
                resolvedApiKey,
                caDigest,
                new HttpClientSupport.ClientLease(client)
            )
        );
    }

    public static void validateCredentials(@Nullable SecureString apiKey, @Nullable SecureString tlsCaCert) {
        extractOptionalApiKey(apiKey);
        byte[] caCertPem = HttpClientSupport.extractOptionalPemBytes(tlsCaCert);
        if (caCertPem != null) {
            try {
                HttpClientSupport.buildSslContextFromPem(caCertPem, "qdrant tls.ca_cert");
            } finally {
                Arrays.fill(caCertPem, (byte) 0);
            }
        }
    }

    public long timeoutNanos() {
        return configRef.get().timeoutNanos();
    }

    public int inFlightRequests() {
        return inFlight.get();
    }

    public void updateSettings(
        List<String> endpointSpecs,
        QdrantHttpVersion httpVersion,
        TimeValue timeout,
        TimeValue connectTimeout,
        int maxConcurrentRequests,
        boolean scatterGather,
        boolean allowPartialResults,
        int defaultHnswEf,
        boolean defaultExact,
        boolean defaultIndexedOnly,
        boolean defaultIdFromPointId,
        @Nullable String defaultConsistency,
        String authHeader,
        String authScheme
    ) {
        List<QdrantEndpoint> endpoints = parseNonEmptyEndpoints(endpointSpecs);
        Objects.requireNonNull(httpVersion, "httpVersion must not be null");
        Objects.requireNonNull(timeout, "timeout must not be null");
        Objects.requireNonNull(connectTimeout, "connectTimeout must not be null");
        Objects.requireNonNull(authHeader, "authHeader must not be null");
        if (maxConcurrentRequests < 1) {
            throw new IllegalArgumentException("maxConcurrentRequests must be >= 1, got [" + maxConcurrentRequests + "]");
        }
        HttpClientSupport.ClientLease oldLeaseToRetire = null;
        long prevTimeoutNanos = 0L;
        synchronized (configLock) {
            if (closed.get()) {
                return;
            }
            ConfigSnapshot prev = configRef.get();
            warnIfPlaintextApiKey(endpoints, prev.apiKey());
            boolean rebuildTransport = prev.httpVersion() != httpVersion || prev.connectTimeoutNanos() != connectTimeout.nanos();
            HttpClientSupport.ClientLease nextLease = prev.clientLease();
            if (rebuildTransport) {
                SSLContext existingSsl = prev.clientLease().client().sslContext();
                HttpClient nextClient = buildHttpClient(httpVersion, connectTimeout.nanos(), prev.caCertDigest() != null ? existingSsl : null);
                nextLease = new HttpClientSupport.ClientLease(nextClient);
                oldLeaseToRetire = prev.clientLease();
                prevTimeoutNanos = prev.timeoutNanos();
            }
            configRef.set(
                new ConfigSnapshot(
                    endpoints,
                    httpVersion,
                    timeout.nanos(),
                    connectTimeout.nanos(),
                    maxConcurrentRequests,
                    scatterGather,
                    allowPartialResults,
                    defaultHnswEf,
                    defaultExact,
                    defaultIndexedOnly,
                    defaultIdFromPointId,
                    normalizeOptional(defaultConsistency),
                    authHeader,
                    authScheme != null ? authScheme : "",
                    prev.apiKey(),
                    prev.caCertDigest(),
                    nextLease
                )
            );
            if (oldLeaseToRetire != null) {
                HttpClientSupport.beginClientRetirement(oldLeaseToRetire, retiringClients);
            }
        }
        if (oldLeaseToRetire != null) {
            HttpClientSupport.scheduleClientForcedShutdown(
                oldLeaseToRetire.client(),
                retiringClients,
                retirementFutures,
                closed,
                scheduler,
                prevTimeoutNanos,
                "qdrant",
                logger
            );
        }
    }

    public void reloadCredentials(@Nullable SecureString apiKey, @Nullable SecureString tlsCaCert) {
        String resolvedApiKey = extractOptionalApiKey(apiKey);
        byte[] caCertPem = HttpClientSupport.extractOptionalPemBytes(tlsCaCert);
        byte[] nextDigest = caCertPem != null ? sha256(caCertPem) : null;
        HttpClientSupport.ClientLease oldLeaseToRetire = null;
        long prevTimeoutNanos = 0L;
        try {
            synchronized (configLock) {
                if (closed.get()) {
                    return;
                }
                ConfigSnapshot prev = configRef.get();
                warnIfPlaintextApiKey(prev.endpoints(), resolvedApiKey);
                boolean caChanged = Arrays.equals(prev.caCertDigest(), nextDigest) == false;
                HttpClientSupport.ClientLease nextLease = prev.clientLease();
                if (caChanged) {
                    SSLContext nextSsl = caCertPem != null
                        ? HttpClientSupport.buildSslContextFromPem(caCertPem, "qdrant tls.ca_cert")
                        : null;
                    HttpClient nextClient = buildHttpClient(prev.httpVersion(), prev.connectTimeoutNanos(), nextSsl);
                    nextLease = new HttpClientSupport.ClientLease(nextClient);
                    oldLeaseToRetire = prev.clientLease();
                    prevTimeoutNanos = prev.timeoutNanos();
                }
                configRef.set(
                    new ConfigSnapshot(
                        prev.endpoints(),
                        prev.httpVersion(),
                        prev.timeoutNanos(),
                        prev.connectTimeoutNanos(),
                        prev.maxConcurrentRequests(),
                        prev.scatterGather(),
                        prev.allowPartialResults(),
                        prev.defaultHnswEf(),
                        prev.defaultExact(),
                        prev.defaultIndexedOnly(),
                        prev.defaultIdFromPointId(),
                        prev.defaultConsistency(),
                        prev.authHeader(),
                        prev.authScheme(),
                        resolvedApiKey,
                        nextDigest,
                        nextLease
                    )
                );
                if (oldLeaseToRetire != null) {
                    HttpClientSupport.beginClientRetirement(oldLeaseToRetire, retiringClients);
                }
            }
        } finally {
            if (caCertPem != null) {
                Arrays.fill(caCertPem, (byte) 0);
            }
        }
        if (oldLeaseToRetire != null) {
            HttpClientSupport.scheduleClientForcedShutdown(
                oldLeaseToRetire.client(),
                retiringClients,
                retirementFutures,
                closed,
                scheduler,
                prevTimeoutNanos,
                "qdrant",
                logger
            );
        }
    }

    public boolean defaultIdFromPointId() {
        return configRef.get().defaultIdFromPointId();
    }

    public void searchGlobal(
        String collection,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String filterJson,
        DistanceMetric metric,
        QdrantQueryOptions options,
        ActionListener<KnnHitList> listener
    ) {
        dispatchSearch(null, collection, vectorField, vector, idField, k, filterJson, metric, options, listener);
    }

    public void searchShard(
        int shardId,
        String collection,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String filterJson,
        DistanceMetric metric,
        QdrantQueryOptions options,
        ActionListener<KnnHitList> listener
    ) {
        dispatchSearch(shardId, collection, vectorField, vector, idField, k, filterJson, metric, options, listener);
    }

    private void dispatchSearch(
        @Nullable Integer shardId,
        String collection,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String filterJson,
        DistanceMetric metric,
        QdrantQueryOptions options,
        ActionListener<KnnHitList> listener
    ) {
        if (closed.get()) {
            listener.onFailure(new ClientClosedException("Qdrant KNN client is closed"));
            return;
        }
        ConfigSnapshot cfg = configRef.get();
        List<QdrantEndpoint> endpoints = cfg.endpoints();
        boolean doScatterGather = shardId == null && cfg.scatterGather() && endpoints.size() > 1;
        int requiredPermits = doScatterGather ? endpoints.size() : 1;

        Supplier<ThreadContext.StoredContext> restorableContext = threadContext != null ? threadContext.newRestorableContext(true) : null;

        if (tryAcquirePermits(requiredPermits, cfg.maxConcurrentRequests()) == false) {
            listener.onFailure(
                new QdrantSaturatedException(
                    "Qdrant client saturated (max_concurrent_requests=" + cfg.maxConcurrentRequests() + ")"
                )
            );
            return;
        }

        AtomicBoolean completed = new AtomicBoolean(false);
        ActionListener<KnnHitList> guardedListener = new ActionListener<>() {
            @Override
            public void onResponse(KnnHitList hits) {
                if (completed.compareAndSet(false, true) == false) {
                    return;
                }
                inFlight.addAndGet(-requiredPermits);
                invokeWithContext(restorableContext, () -> listener.onResponse(hits));
            }

            @Override
            public void onFailure(Exception e) {
                if (completed.compareAndSet(false, true) == false) {
                    return;
                }
                inFlight.addAndGet(-requiredPermits);
                invokeWithContext(restorableContext, () -> listener.onFailure(e));
            }
        };

        try {
            Integer effectiveHnswEf = options.hnswEf() != null
                ? options.hnswEf()
                : (cfg.defaultHnswEf() > 0 ? cfg.defaultHnswEf() : null);
            Boolean effectiveExact = options.exact() != null ? options.exact() : (cfg.defaultExact() ? Boolean.TRUE : null);
            Boolean effectiveIndexedOnly = options.indexedOnly() != null
                ? options.indexedOnly()
                : (cfg.defaultIndexedOnly() ? Boolean.TRUE : null);
            boolean idFromPointId = options.idFromPointId() != null ? options.idFromPointId() : cfg.defaultIdFromPointId();
            boolean usingDefaultVector = Boolean.TRUE.equals(options.usingDefaultVector());
            String effectiveConsistency = options.consistency() != null ? options.consistency() : cfg.defaultConsistency();
            String resolvedShardKey = options.shardKey();
            if (resolvedShardKey != null && shardId != null) {
                resolvedShardKey = org.elasticsearch.plugin.externalknn.model.QueryValidation.resolveShardIdTemplate(
                    resolvedShardKey,
                    shardId
                );
            }

            byte[] payload = QdrantCodec.buildQueryRequestJson(
                vectorField,
                usingDefaultVector,
                vector,
                idField,
                k,
                filterJson,
                effectiveHnswEf,
                effectiveExact,
                effectiveIndexedOnly,
                options.scoreThreshold(),
                resolvedShardKey,
                idFromPointId
            );

            QuerySpec spec = new QuerySpec(collection, idField, k, idFromPointId, metric, effectiveConsistency, payload);
            long deadlineNanos = System.nanoTime() + cfg.timeoutNanos();

            if (doScatterGather) {
                executeScatterGather(endpoints, deadlineNanos, cfg.allowPartialResults(), spec, guardedListener);
            } else {
                int startIndex = shardId != null
                    ? Math.floorMod(shardId, endpoints.size())
                    : Math.floorMod(roundRobin.getAndIncrement(), endpoints.size());
                int maxAttempts = shardId != null ? 1 : Math.min(2, endpoints.size());
                executeAttempt(endpoints, startIndex, 0, maxAttempts, deadlineNanos, spec, guardedListener);
            }
        } catch (Throwable ex) {
            guardedListener.onFailure(asException(ex));
        }
    }

    private void executeScatterGather(
        List<QdrantEndpoint> endpoints,
        long deadlineNanos,
        boolean allowPartialResults,
        QuerySpec spec,
        ActionListener<KnnHitList> listener
    ) {
        int total = endpoints.size();
        KnnHitList[] shardHits = new KnnHitList[total];
        Exception[] shardErrors = new Exception[total];
        AtomicInteger remaining = new AtomicInteger(total);
        AtomicBoolean failedFast = new AtomicBoolean(false);
        AtomicReferenceArray<Runnable> cancelHandles = new AtomicReferenceArray<>(total);

        Runnable cancelAllSiblings = () -> {
            for (int j = 0; j < total; j++) {
                Runnable h = cancelHandles.get(j);
                if (h != null) {
                    try {
                        h.run();
                    } catch (Throwable ignored) {}
                }
            }
        };

        for (int i = 0; i < total; i++) {
            if (failedFast.get()) {
                return;
            }
            final int idx = i;
            Runnable handle = executeSingleEndpoint(endpoints.get(i), deadlineNanos, spec, new ActionListener<>() {
                @Override
                public void onResponse(KnnHitList hits) {
                    if (failedFast.get()) {
                        return;
                    }
                    shardHits[idx] = hits;
                    if (remaining.decrementAndGet() == 0) {
                        completeScatterGather(endpoints, shardHits, shardErrors, allowPartialResults, spec.k(), failedFast, listener);
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    shardErrors[idx] = e;
                    if (allowPartialResults == false) {
                        if (failedFast.compareAndSet(false, true)) {
                            cancelAllSiblings.run();
                            listener.onFailure(e);
                        }
                        return;
                    }
                    if (remaining.decrementAndGet() == 0) {
                        completeScatterGather(endpoints, shardHits, shardErrors, allowPartialResults, spec.k(), failedFast, listener);
                    }
                }
            });
            cancelHandles.set(idx, handle);
            if (failedFast.get()) {
                handle.run();
                return;
            }
        }
    }

    private static void completeScatterGather(
        List<QdrantEndpoint> endpoints,
        KnnHitList[] shardHits,
        Exception[] shardErrors,
        boolean allowPartialResults,
        int k,
        AtomicBoolean failedFast,
        ActionListener<KnnHitList> listener
    ) {
        if (failedFast.get()) {
            return;
        }
        try {
            int total = shardHits.length;
            int failed = 0;
            Exception firstErr = null;
            for (int i = 0; i < total; i++) {
                if (shardErrors[i] != null) {
                    failed++;
                    if (firstErr == null) {
                        firstErr = shardErrors[i];
                    }
                }
            }
            if (failed == total || (failed > 0 && allowPartialResults == false)) {
                listener.onFailure(firstErr != null ? firstErr : new IOException("All Qdrant shards failed"));
                return;
            }
            if (failed > 0) {
                for (int i = 0; i < total; i++) {
                    if (shardErrors[i] != null) {
                        logger.warn("Qdrant scatter-gather shard [{}] failed (returning partial results)", endpoints.get(i), shardErrors[i]);
                    }
                }
            }
            String partialWarning = failed > 0
                ? "Qdrant scatter-gather partial results (" + failed + "/" + total + " shards failed)"
                : null;
            listener.onResponse(mergeTopK(shardHits, k, partialWarning));
        } catch (Throwable t) {
            listener.onFailure(asException(t));
            if (t instanceof Error err) {
                throw err;
            }
        }
    }

    /**
     * Merges hit lists from multiple standalone Qdrant shards into global top-k (descending by score,
     * deduplicating overlapping point IDs by retaining max score) using zero-boxing primitive arrays.
     */
    static KnnHitList mergeTopK(KnnHitList[] shardLists, int k, @Nullable String partialWarning) {
        KnnHitList gathered = HitGatherer.sortByScoreDesc(HitGatherer.gatherTopK(Arrays.asList(shardLists), k));
        return partialWarning != null ? gathered.withPartialFailureMessage(partialWarning) : gathered;
    }

    private void executeAttempt(
        List<QdrantEndpoint> endpoints,
        int startIndex,
        int attempt,
        int maxAttempts,
        long deadlineNanos,
        QuerySpec spec,
        ActionListener<KnnHitList> listener
    ) {
        QdrantEndpoint endpoint = endpoints.get((startIndex + attempt) % endpoints.size());
        long now = System.nanoTime();
        long attemptDeadlineNanos = now + computeAttemptBudgetNanos(deadlineNanos - now, maxAttempts - attempt);
        executeSingleEndpoint(endpoint, attemptDeadlineNanos, spec, new ActionListener<>() {
            @Override
            public void onResponse(KnnHitList hits) {
                listener.onResponse(hits);
            }

            @Override
            public void onFailure(Exception failure) {
                boolean canRetry = attempt + 1 < maxAttempts
                    && isRetryableFailure(failure)
                    && (deadlineNanos - System.nanoTime()) >= MIN_RETRY_BUDGET_NANOS
                    && closed.get() == false;
                if (canRetry) {
                    logger.debug(
                        "Qdrant request to [{}] failed transiently ({}); retrying next endpoint",
                        endpoint,
                        failure.getMessage()
                    );
                    executeAttempt(endpoints, startIndex, attempt + 1, maxAttempts, deadlineNanos, spec, listener);
                    return;
                }
                listener.onFailure(failure);
            }
        });
    }

    private Runnable executeSingleEndpoint(
        QdrantEndpoint endpoint,
        long deadlineNanos,
        QuerySpec spec,
        ActionListener<KnnHitList> listener
    ) {
        try {
            if (closed.get()) {
                listener.onFailure(new ClientClosedException("Qdrant KNN client is closed"));
                return () -> {};
            }
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                listener.onFailure(new TimeoutException("Timed out before sending Qdrant search request"));
                return () -> {};
            }

            ConfigSnapshot cfg = configRef.get();
            long remainingMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
            long timeoutSeconds = Math.max(1L, (remainingMs + 999L) / 1000L);
            URI queryUri = endpoint.queryUri(spec.collection(), spec.consistency(), timeoutSeconds);

            HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(queryUri)
                .POST(HttpRequest.BodyPublishers.ofByteArray(spec.payload()))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .timeout(Duration.ofNanos(Math.max(1_000_000L, remainingNanos)));
            // Unconditionally enforce HTTP/1.1 on plaintext http:// POSTs to avoid JDK h2c upgrade
            // overhead and eliminate any TOCTOU window during live HTTP_1_1 -> HTTP_2 reloads;
            // retain true ALPN HTTP/2 multiplexing for https:// endpoints.
            if (endpoint.isPlaintextHttp()) {
                reqBuilder.version(HttpClient.Version.HTTP_1_1);
            }

            if (cfg.apiKey() != null && cfg.apiKey().isEmpty() == false) {
                String headerValue = cfg.authScheme().isEmpty() ? cfg.apiKey() : cfg.authScheme() + " " + cfg.apiKey();
                reqBuilder.header(cfg.authHeader(), headerValue);
            }

            HttpRequest httpRequest = reqBuilder.build();
            AtomicReference<BoundedByteArraySubscriber> activeSubscriberRef = new AtomicReference<>();
            AtomicBoolean timedOutByDeadline = new AtomicBoolean(false);
            AtomicBoolean cancelledByCaller = new AtomicBoolean(false);

            HttpResponse.BodyHandler<byte[]> bodyHandler = responseInfo -> {
                int status = responseInfo.statusCode();
                boolean success = status >= 200 && status < 300;
                BoundedByteArraySubscriber sub = new BoundedByteArraySubscriber(
                    status,
                    success ? QdrantCodec.MAX_RESPONSE_BYTES : QdrantCodec.MAX_ERROR_BODY_BYTES,
                    success,
                    QdrantProtocolException::new
                );
                activeSubscriberRef.set(sub);
                if (timedOutByDeadline.get()) {
                    sub.abort(new TimeoutException("Qdrant HTTP response timed out"));
                } else if (cancelledByCaller.get()) {
                    sub.abort(new CancellationException("Qdrant sibling request cancelled"));
                }
                return sub;
            };

            final CompletableFuture<HttpResponse<byte[]>> responseFuture;
            try {
                responseFuture = sendWithActiveLease(httpRequest, bodyHandler);
            } catch (IOException ioe) {
                listener.onFailure(ioe);
                return () -> {};
            }
            if (responseFuture == null) {
                listener.onFailure(new ClientClosedException("Qdrant KNN client is closed"));
                return () -> {};
            }

            final Runnable cancelDeadline;
            try {
                cancelDeadline = scheduleDeadline(remainingNanos, () -> {
                    if (cancelledByCaller.get() == false && timedOutByDeadline.compareAndSet(false, true)) {
                        Runnable abortAction = () -> {
                            BoundedByteArraySubscriber sub = activeSubscriberRef.get();
                            if (sub != null) {
                                sub.abort(new TimeoutException("Qdrant HTTP response body timed out"));
                            }
                            responseFuture.cancel(true);
                        };
                        try {
                            executor.execute(abortAction);
                        } catch (RuntimeException ignored) {
                            abortAction.run();
                        }
                    }
                });
            } catch (RejectedExecutionException rex) {
                timedOutByDeadline.set(true);
                BoundedByteArraySubscriber sub = activeSubscriberRef.get();
                if (sub != null) {
                    sub.abort(rex);
                }
                responseFuture.cancel(true);
                listener.onFailure(rex);
                return () -> {};
            }

            Runnable cancelHandle = () -> {
                if (cancelledByCaller.compareAndSet(false, true)) {
                    cancelDeadline.run();
                    BoundedByteArraySubscriber sub = activeSubscriberRef.get();
                    if (sub != null) {
                        sub.abort(new CancellationException("Qdrant sibling request cancelled"));
                    }
                    responseFuture.cancel(true);
                }
            };

            responseFuture.whenComplete((response, throwable) -> {
                cancelDeadline.run();
                if (cancelledByCaller.get()) {
                    return;
                }
                final KnnHitList hits;
                try {
                    BoundedByteArraySubscriber sub = activeSubscriberRef.get();
                    if (sub != null && sub.overflowError() != null) {
                        listener.onFailure(sub.overflowError());
                        return;
                    }
                    if (throwable != null) {
                        if (sub != null && sub.truncatedBody() != null && (sub.statusCode() < 200 || sub.statusCode() >= 300)) {
                            listener.onFailure(buildHttpStatusError(sub.statusCode(), sub.truncatedBody()));
                            return;
                        }
                        Exception failure = timedOutByDeadline.get()
                            ? new TimeoutException("Qdrant HTTP request timed out")
                            : unwrapAndTranslate(throwable);
                        listener.onFailure(failure);
                        return;
                    }

                    int status = response.statusCode();
                    byte[] bodyBytes = response.body();
                    if (status < 200 || status >= 300) {
                        listener.onFailure(buildHttpStatusError(status, bodyBytes));
                        return;
                    }

                    hits = QdrantCodec.parseQueryResponse(
                        bodyBytes,
                        spec.idField(),
                        spec.k(),
                        spec.idFromPointId(),
                        spec.metric()
                    );
                } catch (Exception ex) {
                    listener.onFailure(ex);
                    return;
                } catch (Error err) {
                    listener.onFailure(new IllegalStateException("Qdrant fatal error: " + err.getClass().getSimpleName(), err));
                    throw err;
                }
                listener.onResponse(hits);
            });
            return cancelHandle;
        } catch (Exception ex) {
            listener.onFailure(ex);
            return () -> {};
        } catch (Error err) {
            listener.onFailure(new IllegalStateException("Qdrant fatal error: " + err.getClass().getSimpleName(), err));
            throw err;
        }
    }

    @Nullable
    private CompletableFuture<HttpResponse<byte[]>> sendWithActiveLease(
        HttpRequest httpRequest,
        HttpResponse.BodyHandler<byte[]> bodyHandler
    ) throws IOException {
        for (int attempt = 0; attempt < 4; attempt++) {
            if (closed.get()) {
                return null;
            }
            HttpClientSupport.ClientLease lease = configRef.get().clientLease();
            if (lease.tryAcquireDispatch()) {
                try {
                    return lease.client().sendAsync(httpRequest, bodyHandler);
                } catch (RejectedExecutionException rex) {
                    if (closed.get()) {
                        return null;
                    }
                    throw rex;
                } finally {
                    lease.releaseDispatch();
                }
            }
        }
        if (closed.get()) {
            return null;
        }
        throw new IOException("Qdrant HTTP transport reloaded concurrently during dispatch");
    }

    private static QdrantProtocolException buildHttpStatusError(int status, @Nullable byte[] bodyBytes) {
        boolean retryableStatus = status == 502 || status == 503 || status == 504;
        String snippet = QdrantCodec.sanitizeErrorSnippet(bodyBytes);
        String message = snippet.isEmpty()
            ? "Qdrant HTTP error status [" + status + "]"
            : "Qdrant HTTP error status [" + status + "]: " + snippet;
        return new QdrantProtocolException(message, status, retryableStatus);
    }

    private Runnable scheduleDeadline(long delayNanos, Runnable onTimeout) {
        long clamped = Math.max(1L, delayNanos);
        if (scheduler != null) {
            ScheduledFuture<?> future = scheduler.schedule(onTimeout, clamped, TimeUnit.NANOSECONDS);
            return () -> future.cancel(false);
        }
        AtomicBoolean cancelled = new AtomicBoolean(false);
        CompletableFuture.delayedExecutor(clamped, TimeUnit.NANOSECONDS, executor).execute(() -> {
            if (cancelled.get() == false) {
                onTimeout.run();
            }
        });
        return () -> cancelled.set(true);
    }

    private static Exception unwrapAndTranslate(Throwable t) {
        Throwable cur = t;
        while (cur instanceof CompletionException && cur.getCause() != null) {
            cur = cur.getCause();
        }
        if (cur instanceof HttpConnectTimeoutException hcte) {
            return hcte;
        }
        if (cur instanceof HttpTimeoutException) {
            return new TimeoutException("Qdrant HTTP request timed out");
        }
        if (cur instanceof CancellationException) {
            return new TimeoutException("Qdrant HTTP request cancelled");
        }
        if (cur instanceof TimeoutException te) {
            return te;
        }
        if (cur instanceof Exception ex) {
            return ex;
        }
        return new IllegalStateException("Qdrant HTTP request failed: " + cur.getClass().getSimpleName(), cur);
    }

    private static Exception asException(Throwable t) {
        if (t instanceof Exception ex) {
            return ex;
        }
        return new IllegalStateException("Qdrant execution error: " + t.getClass().getSimpleName(), t);
    }

    private static long computeAttemptBudgetNanos(long remainingNanos, int remainingAttempts) {
        if (remainingAttempts <= 1 || remainingNanos < 2L * MIN_RETRY_BUDGET_NANOS) {
            return remainingNanos;
        }
        long budgeted = (remainingNanos * 3L) / 5L;
        long maxAllowed = remainingNanos - MIN_RETRY_BUDGET_NANOS;
        return Math.max(MIN_RETRY_BUDGET_NANOS, Math.min(budgeted, maxAllowed));
    }

    private static boolean isRetryableFailure(Exception failure) {
        if (failure instanceof ClientClosedException) {
            return false;
        }
        if (failure instanceof TimeoutException) {
            return true;
        }
        if (failure instanceof QdrantProtocolException qpe) {
            return qpe.retryable();
        }
        return failure instanceof IOException;
    }

    private boolean tryAcquirePermits(int count, int maxConcurrent) {
        while (true) {
            int current = inFlight.get();
            if (current + count > maxConcurrent) {
                return false;
            }
            if (inFlight.compareAndSet(current, current + count)) {
                return true;
            }
        }
    }

    private static void invokeWithContext(@Nullable Supplier<ThreadContext.StoredContext> restorable, Runnable action) {
        if (restorable != null) {
            try (ThreadContext.StoredContext ignored = restorable.get()) {
                action.run();
            }
        } else {
            action.run();
        }
    }

    private HttpClient buildHttpClient(QdrantHttpVersion version, long connectTimeoutNanos, @Nullable SSLContext sslContext) {
        HttpClient.Builder builder = HttpClient.newBuilder()
            .version(version.clientVersion())
            .connectTimeout(Duration.ofNanos(Math.max(1_000_000L, connectTimeoutNanos)))
            .followRedirects(HttpClient.Redirect.NEVER)
            .executor(executor);
        if (sslContext != null) {
            builder.sslContext(sslContext);
        }
        if (threadContext != null) {
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                return builder.build();
            }
        }
        return builder.build();
    }

    private static void warnIfPlaintextApiKey(List<QdrantEndpoint> endpoints, @Nullable String apiKey) {
        if (apiKey == null || apiKey.isEmpty()) {
            return;
        }
        for (QdrantEndpoint ep : endpoints) {
            if (ep.isPlaintextHttp()) {
                logger.warn(
                    "Qdrant provider configured with api_key over plaintext http:// endpoint [{}]; prefer https:// in production",
                    ep
                );
                return;
            }
        }
    }

    private static List<QdrantEndpoint> parseNonEmptyEndpoints(List<String> specs) {
        List<QdrantEndpoint> endpoints = QdrantEndpoint.parseList(specs);
        if (endpoints.isEmpty()) {
            throw new IllegalArgumentException("Qdrant provider requires at least one endpoint URL");
        }
        return endpoints;
    }

    @Nullable
    private static String normalizeOptional(@Nullable String s) {
        return (s != null && s.isBlank() == false) ? s.trim() : null;
    }

    @Nullable
    private static String extractOptionalApiKey(@Nullable SecureString secret) {
        if (secret == null || secret.length() == 0) {
            return null;
        }
        String value = secret.toString().trim();
        if (value.isEmpty()) {
            return null;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c >= 0x7f) {
                throw new IllegalArgumentException("Qdrant api_key must not contain control or non-ASCII characters");
            }
        }
        return value;
    }

    private static byte[] sha256(byte[] data) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(data);
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }

    @Override
    public void close() {
        List<HttpClient> toClose = new ArrayList<>();
        synchronized (configLock) {
            if (closed.compareAndSet(false, true) == false) {
                return;
            }
            HttpClientSupport.ClientLease activeLease = configRef.get().clientLease();
            activeLease.markRetired();
            toClose.add(activeLease.client());
            toClose.addAll(retiringClients);
            retiringClients.clear();
            HttpClientSupport.cancelRetirementFutures(retirementFutures);
        }
        HttpClientSupport.closeAllClients(toClose, 2_000L, "qdrant", logger);
    }
}
