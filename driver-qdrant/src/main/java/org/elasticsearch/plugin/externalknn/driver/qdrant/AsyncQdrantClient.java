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
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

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
        HttpClient httpClient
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

        List<QdrantEndpoint> endpoints = parseNonEmptyEndpoints(endpointSpecs);
        String resolvedApiKey = extractOptionalApiKey(apiKey);
        byte[] caCertPem = extractOptionalPemBytes(tlsCaCert);
        byte[] caDigest = caCertPem != null ? sha256(caCertPem) : null;
        SSLContext sslContext = null;
        try {
            if (caCertPem != null) {
                sslContext = buildSslContextFromPem(caCertPem);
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
                Objects.requireNonNull(authHeader, "authHeader must not be null"),
                authScheme != null ? authScheme : "",
                resolvedApiKey,
                caDigest,
                client
            )
        );
    }

    public static void validateCredentials(@Nullable SecureString apiKey, @Nullable SecureString tlsCaCert) {
        extractOptionalApiKey(apiKey);
        byte[] caCertPem = extractOptionalPemBytes(tlsCaCert);
        if (caCertPem != null) {
            try {
                buildSslContextFromPem(caCertPem);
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
        HttpClient oldClientToRetire = null;
        synchronized (configLock) {
            if (closed.get()) {
                return;
            }
            ConfigSnapshot prev = configRef.get();
            warnIfPlaintextApiKey(endpoints, prev.apiKey());
            boolean rebuildTransport = prev.httpVersion() != httpVersion || prev.connectTimeoutNanos() != connectTimeout.nanos();
            HttpClient nextClient = prev.httpClient();
            if (rebuildTransport) {
                SSLContext existingSsl = prev.httpClient().sslContext();
                nextClient = buildHttpClient(httpVersion, connectTimeout.nanos(), prev.caCertDigest() != null ? existingSsl : null);
                oldClientToRetire = prev.httpClient();
                retiringClients.add(oldClientToRetire);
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
                    nextClient
                )
            );
        }
        if (oldClientToRetire != null) {
            retireClientGracefully(oldClientToRetire);
        }
    }

    public void reloadCredentials(@Nullable SecureString apiKey, @Nullable SecureString tlsCaCert) {
        String resolvedApiKey = extractOptionalApiKey(apiKey);
        byte[] caCertPem = extractOptionalPemBytes(tlsCaCert);
        byte[] nextDigest = caCertPem != null ? sha256(caCertPem) : null;
        HttpClient oldClientToRetire = null;
        try {
            synchronized (configLock) {
                if (closed.get()) {
                    return;
                }
                ConfigSnapshot prev = configRef.get();
                warnIfPlaintextApiKey(prev.endpoints(), resolvedApiKey);
                boolean caChanged = Arrays.equals(prev.caCertDigest(), nextDigest) == false;
                HttpClient nextClient = prev.httpClient();
                if (caChanged) {
                    SSLContext nextSsl = caCertPem != null ? buildSslContextFromPem(caCertPem) : null;
                    nextClient = buildHttpClient(prev.httpVersion(), prev.connectTimeoutNanos(), nextSsl);
                    oldClientToRetire = prev.httpClient();
                    retiringClients.add(oldClientToRetire);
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
                        nextClient
                    )
                );
            }
        } finally {
            if (caCertPem != null) {
                Arrays.fill(caCertPem, (byte) 0);
            }
        }
        if (oldClientToRetire != null) {
            retireClientGracefully(oldClientToRetire);
        }
    }

    private void retireClientGracefully(HttpClient oldClient) {
        oldClient.shutdown();
        if (scheduler != null) {
            try {
                scheduler.schedule(() -> {
                    if (retiringClients.remove(oldClient)) {
                        if (oldClient.isTerminated() == false) {
                            oldClient.shutdownNow();
                        }
                    }
                }, 5, TimeUnit.SECONDS);
                return;
            } catch (RuntimeException ignored) {
                // Keep tracked in retiringClients until close()
            }
        }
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

        if (tryAcquirePermits(requiredPermits, cfg.maxConcurrentRequests()) == false) {
            listener.onFailure(
                new QdrantSaturatedException(
                    "Qdrant client saturated (max_concurrent_requests=" + cfg.maxConcurrentRequests() + ")"
                )
            );
            return;
        }

        Supplier<ThreadContext.StoredContext> restorableContext = threadContext != null ? threadContext.newRestorableContext(true) : null;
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

        for (int i = 0; i < total; i++) {
            final int idx = i;
            executeSingleEndpoint(endpoints.get(i), deadlineNanos, spec, new ActionListener<>() {
                @Override
                public void onResponse(KnnHitList hits) {
                    shardHits[idx] = hits;
                    if (remaining.decrementAndGet() == 0) {
                        completeScatterGather(shardHits, shardErrors, allowPartialResults, spec.k(), listener);
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    shardErrors[idx] = e;
                    if (remaining.decrementAndGet() == 0) {
                        completeScatterGather(shardHits, shardErrors, allowPartialResults, spec.k(), listener);
                    }
                }
            });
        }
    }

    private static void completeScatterGather(
        KnnHitList[] shardHits,
        Exception[] shardErrors,
        boolean allowPartialResults,
        int k,
        ActionListener<KnnHitList> listener
    ) {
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
        String partialWarning = failed > 0
            ? "Qdrant scatter-gather partial results (" + failed + "/" + total + " shards failed)"
            : null;
        listener.onResponse(mergeTopK(shardHits, k, partialWarning));
    }

    /**
     * Merges sorted hit lists from multiple standalone Qdrant shards into global top-k (descending by
     * score, deduplicating overlapping point IDs by retaining max score).
     */
    static KnnHitList mergeTopK(KnnHitList[] shardLists, int k, @Nullable String partialWarning) {
        int totalCandidates = 0;
        int nonEmptyCount = 0;
        int singleNonEmptyIdx = -1;
        for (int i = 0; i < shardLists.length; i++) {
            KnnHitList list = shardLists[i];
            if (list != null && list.isEmpty() == false) {
                totalCandidates += list.size();
                nonEmptyCount++;
                singleNonEmptyIdx = i;
            }
        }
        if (totalCandidates == 0) {
            return partialWarning != null ? KnnHitList.EMPTY.withPartialFailureMessage(partialWarning) : KnnHitList.EMPTY;
        }
        if (nonEmptyCount == 1) {
            KnnHitList single = shardLists[singleNonEmptyIdx];
            if (single.size() <= k) {
                return partialWarning != null ? single.withPartialFailureMessage(partialWarning) : single;
            }
            return new KnnHitList(
                Arrays.copyOf(single.ids(), k),
                Arrays.copyOf(single.scores(), k),
                k,
                partialWarning
            );
        }

        // Deduplicate by ID (keeping max score) and select top-k descending by score.
        Map<Long, Float> merged = new HashMap<>(Math.min(totalCandidates * 2, 16384));
        for (KnnHitList list : shardLists) {
            if (list == null) {
                continue;
            }
            long[] ids = list.ids();
            float[] scores = list.scores();
            int n = list.size();
            for (int i = 0; i < n; i++) {
                long id = ids[i];
                float score = scores[i];
                Float prev = merged.get(id);
                if (prev == null || score > prev) {
                    merged.put(id, score);
                }
            }
        }

        int size = merged.size();
        int outCount = Math.min(k, size);
        // Min-heap of size outCount (by score ascending, tie-broken by id descending so smaller id wins)
        long[] heapIds = new long[outCount];
        float[] heapScores = new float[outCount];
        int heapSize = 0;

        for (Map.Entry<Long, Float> entry : merged.entrySet()) {
            long id = entry.getKey();
            float score = entry.getValue();
            if (heapSize < outCount) {
                heapIds[heapSize] = id;
                heapScores[heapSize] = score;
                siftUpMin(heapIds, heapScores, heapSize);
                heapSize++;
            } else if (isBetter(id, score, heapIds[0], heapScores[0])) {
                heapIds[0] = id;
                heapScores[0] = score;
                siftDownMin(heapIds, heapScores, 0, heapSize);
            }
        }

        long[] outIds = new long[heapSize];
        float[] outScores = new float[heapSize];
        for (int i = heapSize - 1; i >= 0; i--) {
            outIds[i] = heapIds[0];
            outScores[i] = heapScores[0];
            heapSize--;
            if (heapSize > 0) {
                heapIds[0] = heapIds[heapSize];
                heapScores[0] = heapScores[heapSize];
                siftDownMin(heapIds, heapScores, 0, heapSize);
            }
        }
        return new KnnHitList(outIds, outScores, outIds.length, partialWarning);
    }

    private static boolean isBetter(long idA, float scoreA, long idB, float scoreB) {
        if (scoreA != scoreB) {
            return scoreA > scoreB;
        }
        return idA < idB;
    }

    private static void siftUpMin(long[] ids, float[] scores, int idx) {
        while (idx > 0) {
            int parent = (idx - 1) >>> 1;
            if (isBetter(ids[parent], scores[parent], ids[idx], scores[idx])) {
                swap(ids, scores, parent, idx);
                idx = parent;
            } else {
                break;
            }
        }
    }

    private static void siftDownMin(long[] ids, float[] scores, int idx, int size) {
        int half = size >>> 1;
        while (idx < half) {
            int left = (idx << 1) + 1;
            int right = left + 1;
            int worst = left;
            if (right < size && isBetter(ids[left], scores[left], ids[right], scores[right])) {
                worst = right;
            }
            if (isBetter(ids[idx], scores[idx], ids[worst], scores[worst])) {
                swap(ids, scores, idx, worst);
                idx = worst;
            } else {
                break;
            }
        }
    }

    private static void swap(long[] ids, float[] scores, int a, int b) {
        long ti = ids[a];
        ids[a] = ids[b];
        ids[b] = ti;
        float ts = scores[a];
        scores[a] = scores[b];
        scores[b] = ts;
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
        executeSingleEndpoint(endpoint, deadlineNanos, spec, new ActionListener<>() {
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

    private void executeSingleEndpoint(
        QdrantEndpoint endpoint,
        long deadlineNanos,
        QuerySpec spec,
        ActionListener<KnnHitList> listener
    ) {
        try {
            if (closed.get()) {
                listener.onFailure(new ClientClosedException("Qdrant KNN client is closed"));
                return;
            }
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                listener.onFailure(new TimeoutException("Timed out before sending Qdrant search request"));
                return;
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
            // Avoid JDK HttpClient's plaintext POST "Upgrade: h2c" fallback overhead on http://;
            // retain true ALPN HTTP/2 multiplexing for https:// endpoints.
            if (cfg.httpVersion() == QdrantHttpVersion.HTTP_2 && endpoint.isPlaintextHttp()) {
                reqBuilder.version(HttpClient.Version.HTTP_1_1);
            }

            if (cfg.apiKey() != null && cfg.apiKey().isEmpty() == false) {
                String headerValue = cfg.authScheme().isEmpty() ? cfg.apiKey() : cfg.authScheme() + " " + cfg.apiKey();
                reqBuilder.header(cfg.authHeader(), headerValue);
            }

            HttpRequest httpRequest = reqBuilder.build();
            AtomicReference<BoundedByteArraySubscriber> activeSubscriberRef = new AtomicReference<>();
            AtomicBoolean timedOutByDeadline = new AtomicBoolean(false);

            HttpResponse.BodyHandler<byte[]> bodyHandler = responseInfo -> {
                int status = responseInfo.statusCode();
                boolean success = status >= 200 && status < 300;
                BoundedByteArraySubscriber sub = new BoundedByteArraySubscriber(
                    success ? QdrantCodec.MAX_RESPONSE_BYTES : QdrantCodec.MAX_ERROR_BODY_BYTES,
                    success
                );
                activeSubscriberRef.set(sub);
                if (timedOutByDeadline.get()) {
                    sub.abort(new TimeoutException("Qdrant HTTP response timed out"));
                }
                return sub;
            };

            CompletableFuture<HttpResponse<byte[]>> responseFuture = cfg.httpClient().sendAsync(httpRequest, bodyHandler);

            ScheduledFuture<?> deadlineTask = scheduleDeadline(remainingNanos, () -> {
                if (timedOutByDeadline.compareAndSet(false, true)) {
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

            responseFuture.whenComplete((response, throwable) -> {
                if (deadlineTask != null) {
                    deadlineTask.cancel(false);
                }
                try {
                    if (throwable != null) {
                        Exception failure = timedOutByDeadline.get()
                            ? new TimeoutException("Qdrant HTTP request timed out")
                            : unwrapAndTranslate(throwable);
                        listener.onFailure(failure);
                        return;
                    }

                    int status = response.statusCode();
                    byte[] bodyBytes = response.body();
                    if (status < 200 || status >= 300) {
                        boolean retryableStatus = status == 502 || status == 503 || status == 504;
                        String snippet = QdrantCodec.sanitizeErrorSnippet(bodyBytes);
                        String message = snippet.isEmpty()
                            ? "Qdrant HTTP error status [" + status + "]"
                            : "Qdrant HTTP error status [" + status + "]: " + snippet;
                        listener.onFailure(new QdrantProtocolException(message, status, retryableStatus));
                        return;
                    }

                    KnnHitList hits = QdrantCodec.parseQueryResponse(
                        bodyBytes,
                        spec.idField(),
                        spec.k(),
                        spec.idFromPointId(),
                        spec.metric()
                    );
                    listener.onResponse(hits);
                } catch (Throwable ex) {
                    listener.onFailure(asException(ex));
                }
            });
        } catch (Throwable ex) {
            listener.onFailure(asException(ex));
        }
    }

    @Nullable
    private ScheduledFuture<?> scheduleDeadline(long delayNanos, Runnable onTimeout) {
        if (scheduler == null) {
            return null;
        }
        try {
            return scheduler.schedule(onTimeout, Math.max(1L, delayNanos), TimeUnit.NANOSECONDS);
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private static final class BoundedByteArraySubscriber implements HttpResponse.BodySubscriber<byte[]> {
        private final int maxBytes;
        private final boolean failOnOverflow;
        private final CompletableFuture<byte[]> bodyFuture = new CompletableFuture<>();
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream(1024);
        private final Object lock = new Object();
        private volatile Flow.Subscription subscription;
        private int totalBytes;
        private boolean finished;

        BoundedByteArraySubscriber(int maxBytes, boolean failOnOverflow) {
            this.maxBytes = maxBytes;
            this.failOnOverflow = failOnOverflow;
        }

        @Override
        public CompletionStage<byte[]> getBody() {
            return bodyFuture;
        }

        @Override
        public void onSubscribe(Flow.Subscription sub) {
            synchronized (lock) {
                if (finished) {
                    sub.cancel();
                    return;
                }
                this.subscription = sub;
            }
            sub.request(Long.MAX_VALUE);
        }

        @Override
        public void onNext(List<ByteBuffer> buffers) {
            Flow.Subscription toCancel = null;
            Throwable overflowError = null;
            byte[] truncatedResult = null;
            synchronized (lock) {
                if (finished) {
                    return;
                }
                for (ByteBuffer bb : buffers) {
                    int remaining = bb.remaining();
                    if (remaining <= 0) {
                        continue;
                    }
                    if (totalBytes + remaining > maxBytes) {
                        if (failOnOverflow) {
                            finished = true;
                            toCancel = subscription;
                            overflowError = new QdrantProtocolException(
                                "Qdrant response body exceeded maximum size [" + maxBytes + "] bytes"
                            );
                            break;
                        } else {
                            int allowed = maxBytes - totalBytes;
                            if (allowed > 0) {
                                appendBytes(bb, allowed);
                                totalBytes += allowed;
                            }
                            finished = true;
                            toCancel = subscription;
                            truncatedResult = buffer.toByteArray();
                            break;
                        }
                    }
                    appendBytes(bb, remaining);
                    totalBytes += remaining;
                }
            }
            if (toCancel != null) {
                toCancel.cancel();
            }
            if (overflowError != null) {
                bodyFuture.completeExceptionally(overflowError);
            } else if (truncatedResult != null) {
                bodyFuture.complete(truncatedResult);
            }
        }

        private void appendBytes(ByteBuffer bb, int count) {
            if (bb.hasArray()) {
                buffer.write(bb.array(), bb.arrayOffset() + bb.position(), count);
                bb.position(bb.position() + count);
            } else {
                byte[] tmp = new byte[count];
                bb.get(tmp);
                buffer.write(tmp, 0, count);
            }
        }

        @Override
        public void onError(Throwable throwable) {
            synchronized (lock) {
                if (finished) {
                    return;
                }
                finished = true;
            }
            bodyFuture.completeExceptionally(throwable);
        }

        @Override
        public void onComplete() {
            byte[] result;
            synchronized (lock) {
                if (finished) {
                    return;
                }
                finished = true;
                result = buffer.toByteArray();
            }
            bodyFuture.complete(result);
        }

        void abort(Throwable cause) {
            Flow.Subscription toCancel;
            synchronized (lock) {
                if (finished) {
                    return;
                }
                finished = true;
                toCancel = subscription;
            }
            if (toCancel != null) {
                toCancel.cancel();
            }
            bodyFuture.completeExceptionally(cause);
        }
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
        return new IOException("Qdrant HTTP request failed: " + cur.getClass().getSimpleName(), cur);
    }

    private static Exception asException(Throwable t) {
        if (t instanceof Exception ex) {
            return ex;
        }
        return new IOException("Qdrant execution error: " + t.getClass().getSimpleName(), t);
    }

    private static boolean isRetryableFailure(Exception failure) {
        if (failure instanceof TimeoutException || failure instanceof ClientClosedException) {
            return false;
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

    @Nullable
    private static byte[] extractOptionalPemBytes(@Nullable SecureString secret) {
        if (secret == null || secret.length() == 0) {
            return null;
        }
        var bb = StandardCharsets.UTF_8.encode(CharBuffer.wrap(secret.getChars()));
        byte[] bytes = new byte[bb.remaining()];
        bb.get(bytes);
        if (bb.hasArray()) {
            Arrays.fill(bb.array(), (byte) 0);
        }
        boolean allWhitespace = true;
        for (byte b : bytes) {
            if (b > 0x20) {
                allWhitespace = false;
                break;
            }
        }
        if (allWhitespace) {
            Arrays.fill(bytes, (byte) 0);
            return null;
        }
        return bytes;
    }

    private static SSLContext buildSslContextFromPem(byte[] pemBytes) {
        try {
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            Collection<? extends Certificate> certs = cf.generateCertificates(new ByteArrayInputStream(pemBytes));
            if (certs == null || certs.isEmpty()) {
                throw new IllegalArgumentException("Qdrant tls.ca_cert contained no valid X.509 certificates");
            }
            KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
            ks.load(null, null);
            int idx = 0;
            for (Certificate cert : certs) {
                ks.setCertificateEntry("qdrant-ca-" + (idx++), cert);
            }
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ks);
            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(null, tmf.getTrustManagers(), null);
            return sslContext;
        } catch (GeneralSecurityException | IOException ex) {
            throw new IllegalArgumentException("Invalid Qdrant tls.ca_cert PEM bundle: " + ex.getMessage(), ex);
        }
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
            toClose.add(configRef.get().httpClient());
            toClose.addAll(retiringClients);
            retiringClients.clear();
        }
        for (HttpClient client : toClose) {
            client.shutdownNow();
            try {
                client.awaitTermination(Duration.ofSeconds(2));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
