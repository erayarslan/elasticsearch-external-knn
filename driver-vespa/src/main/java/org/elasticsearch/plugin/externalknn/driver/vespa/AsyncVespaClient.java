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

package org.elasticsearch.plugin.externalknn.driver.vespa;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.ScoreNormalization;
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
import java.util.List;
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
 * Fully non-blocking HTTP/2-multiplexed Vespa Search API client built purely on JDK 21's
 * {@link java.net.http.HttpClient} (zero third-party runtime dependencies).
 * <p>
 * Key properties:
 * <ul>
 *   <li>Pure non-blocking {@link HttpResponse.BodySubscriber} enforcing {@value VespaCodec#MAX_RESPONSE_BYTES}
 *       bytes max on 2xx responses and {@value VespaCodec#MAX_ERROR_BODY_BYTES} bytes on error responses
 *       (zero blocking {@code InputStream.read()} on worker threads, eliminating pool self-deadlocks).</li>
 *   <li>End-to-end request + body deadline timer backed by Elasticsearch's {@code ThreadPool.scheduler()}
 *       so stalled mid-body responses cancel cleanly and never leak {@code inFlight} permits.</li>
 *   <li>Plain HTTP and HTTPS (system truststore or in-memory PEM CA bundle from ES keystore) plus
 *       hot-reloadable Bearer/API-key authentication.</li>
 *   <li>Coordinator-mode round-robin with failover retry on transient network/connect-timeout/502/503/504
 *       failures using fresh remaining-budget timeouts and latest {@link HttpClient}.</li>
 *   <li>Shard-mode deterministic 1-hop endpoint routing ({@code endpoints[shardId % N]}).</li>
 * </ul>
 */
public final class AsyncVespaClient implements AutoCloseable {

    private static final Logger logger = LogManager.getLogger(AsyncVespaClient.class);

    private static final long MIN_RETRY_BUDGET_NANOS = TimeUnit.MILLISECONDS.toNanos(2);

    /**
     * Thrown immediately when in-flight requests reach {@code max_concurrent_requests}.
     */
    public static final class VespaSaturatedException extends IOException {
        public VespaSaturatedException(String message) {
            super(message);
        }
    }

    private record ConfigSnapshot(
        List<VespaEndpoint> endpoints,
        VespaHttpVersion httpVersion,
        long timeoutNanos,
        long connectTimeoutNanos,
        int maxConcurrentRequests,
        @Nullable String rankingProfile,
        String queryTensor,
        @Nullable String summary,
        boolean allowPartialCoverage,
        ScoreNormalization scoreMode,
        VespaVectorEncoding vectorEncoding,
        VespaTargetHitsMode targetHitsMode,
        String authHeader,
        String authScheme,
        @Nullable String apiKey,
        @Nullable byte[] caCertDigest,
        HttpClient httpClient
    ) {}

    private record AttemptSpec(
        String schema,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String effectiveTensor,
        @Nullable String filter,
        @Nullable String effectiveProfile,
        @Nullable String effectiveSummary,
        boolean idFromDocumentId,
        boolean idFromMatchFeatures,
        VespaTargetHitsMode targetHitsMode,
        @Nullable Integer exploreAdditionalHits,
        @Nullable Boolean approximate,
        VespaVectorEncoding encoding,
        boolean softTimeout,
        boolean allowPartialCoverage,
        ScoreNormalization scoreMode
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

    public AsyncVespaClient(
        Executor executor,
        @Nullable ThreadContext threadContext,
        @Nullable ScheduledExecutorService scheduler,
        List<String> endpointSpecs,
        VespaHttpVersion httpVersion,
        TimeValue timeout,
        TimeValue connectTimeout,
        int maxConcurrentRequests,
        @Nullable String rankingProfile,
        String queryTensor,
        @Nullable String summary,
        boolean allowPartialCoverage,
        ScoreNormalization scoreMode,
        VespaVectorEncoding vectorEncoding,
        VespaTargetHitsMode targetHitsMode,
        String authHeader,
        String authScheme,
        @Nullable SecureString apiKey,
        @Nullable SecureString tlsCaCert
    ) {
        this.executor = Objects.requireNonNull(executor, "executor must not be null");
        this.threadContext = threadContext;
        this.scheduler = scheduler;

        List<VespaEndpoint> endpoints = parseNonEmptyEndpoints(endpointSpecs);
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
                normalizeOptional(rankingProfile),
                Objects.requireNonNull(queryTensor, "queryTensor must not be null"),
                normalizeOptional(summary),
                allowPartialCoverage,
                Objects.requireNonNull(scoreMode, "scoreMode must not be null"),
                Objects.requireNonNull(vectorEncoding, "vectorEncoding must not be null"),
                Objects.requireNonNull(targetHitsMode, "targetHitsMode must not be null"),
                Objects.requireNonNull(authHeader, "authHeader must not be null"),
                authScheme != null ? authScheme : "",
                resolvedApiKey,
                caDigest,
                client
            )
        );
    }

    /**
     * Validates {@code api_key} and {@code tls.ca_cert} without mutating any live client state.
     */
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
        VespaHttpVersion httpVersion,
        TimeValue timeout,
        TimeValue connectTimeout,
        int maxConcurrentRequests,
        @Nullable String rankingProfile,
        String queryTensor,
        @Nullable String summary,
        boolean allowPartialCoverage,
        ScoreNormalization scoreMode,
        VespaVectorEncoding vectorEncoding,
        VespaTargetHitsMode targetHitsMode,
        String authHeader,
        String authScheme
    ) {
        List<VespaEndpoint> endpoints = parseNonEmptyEndpoints(endpointSpecs);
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
                    normalizeOptional(rankingProfile),
                    queryTensor,
                    normalizeOptional(summary),
                    allowPartialCoverage,
                    scoreMode,
                    vectorEncoding,
                    targetHitsMode,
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
                        prev.rankingProfile(),
                        prev.queryTensor(),
                        prev.summary(),
                        prev.allowPartialCoverage(),
                        prev.scoreMode(),
                        prev.vectorEncoding(),
                        prev.targetHitsMode(),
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
                // Fall back to keeping it tracked in retiringClients until close()
            }
        }
    }

    public void searchGlobal(
        String schema,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String filter,
        VespaQueryOptions options,
        ActionListener<KnnHitList> listener
    ) {
        dispatchSearch(null, schema, vectorField, vector, idField, k, filter, options, listener);
    }

    public void searchShard(
        int shardId,
        String schema,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String filter,
        VespaQueryOptions options,
        ActionListener<KnnHitList> listener
    ) {
        dispatchSearch(shardId, schema, vectorField, vector, idField, k, filter, options, listener);
    }

    private void dispatchSearch(
        @Nullable Integer shardId,
        String schema,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String filter,
        VespaQueryOptions options,
        ActionListener<KnnHitList> listener
    ) {
        if (closed.get()) {
            listener.onFailure(new ClientClosedException("Vespa KNN client is closed"));
            return;
        }
        ConfigSnapshot cfg = configRef.get();
        if (tryAcquirePermit(cfg.maxConcurrentRequests()) == false) {
            listener.onFailure(
                new VespaSaturatedException(
                    "Vespa client saturated (max_concurrent_requests=" + cfg.maxConcurrentRequests() + ")"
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
                inFlight.decrementAndGet();
                invokeWithContext(restorableContext, () -> listener.onResponse(hits));
            }

            @Override
            public void onFailure(Exception e) {
                if (completed.compareAndSet(false, true) == false) {
                    return;
                }
                inFlight.decrementAndGet();
                invokeWithContext(restorableContext, () -> listener.onFailure(e));
            }
        };

        try {
            String effectiveProfile = options.rankingProfile() != null ? options.rankingProfile() : cfg.rankingProfile();
            String effectiveTensor = options.queryTensor() != null ? options.queryTensor() : cfg.queryTensor();
            boolean idFromDocumentId = Boolean.TRUE.equals(options.idFromDocumentId());
            boolean idFromMatchFeatures = Boolean.TRUE.equals(options.idFromMatchFeatures());
            // When id_from_match_features is enabled and query-level summary is unset, omit
            // presentation.summary (ignoring provider default summary) so Vespa skips Phase-2 docsum fill.
            String effectiveSummary = options.summary() != null
                ? options.summary()
                : (idFromMatchFeatures ? null : cfg.summary());
            VespaTargetHitsMode targetHitsMode = options.targetHitsMode() != null ? options.targetHitsMode() : cfg.targetHitsMode();
            ScoreNormalization scoreMode = options.scoreMode() != null ? options.scoreMode() : cfg.scoreMode();
            VespaVectorEncoding encoding = options.vectorEncoding() != null ? options.vectorEncoding() : cfg.vectorEncoding();
            boolean softTimeout = options.softTimeout() != null ? options.softTimeout() : cfg.allowPartialCoverage();
            boolean effectiveAllowPartial = Boolean.TRUE.equals(options.softTimeout()) || cfg.allowPartialCoverage();

            AttemptSpec spec = new AttemptSpec(
                schema,
                vectorField,
                vector,
                idField,
                k,
                effectiveTensor,
                filter,
                effectiveProfile,
                effectiveSummary,
                idFromDocumentId,
                idFromMatchFeatures,
                targetHitsMode,
                options.exploreAdditionalHits(),
                options.approximate(),
                encoding,
                softTimeout,
                effectiveAllowPartial,
                scoreMode
            );

            long deadlineNanos = System.nanoTime() + cfg.timeoutNanos();
            List<VespaEndpoint> endpoints = cfg.endpoints();
            int startIndex = shardId != null
                ? Math.floorMod(shardId, endpoints.size())
                : Math.floorMod(roundRobin.getAndIncrement(), endpoints.size());
            int maxAttempts = shardId != null ? 1 : Math.min(2, endpoints.size());

            executeAttempt(endpoints, startIndex, 0, maxAttempts, deadlineNanos, spec, guardedListener);
        } catch (Throwable ex) {
            guardedListener.onFailure(asException(ex));
        }
    }

    private void executeAttempt(
        List<VespaEndpoint> endpoints,
        int startIndex,
        int attempt,
        int maxAttempts,
        long deadlineNanos,
        AttemptSpec spec,
        ActionListener<KnnHitList> listener
    ) {
        try {
            if (closed.get()) {
                listener.onFailure(new ClientClosedException("Vespa KNN client is closed"));
                return;
            }
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                listener.onFailure(new TimeoutException("Timed out before sending Vespa search request"));
                return;
            }

            // Always read the latest ConfigSnapshot so retries never reuse a retired HttpClient.
            ConfigSnapshot cfg = configRef.get();
            long remainingMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
            byte[] payload = VespaCodec.buildSearchRequestJson(
                spec.schema(),
                spec.vectorField(),
                spec.vector(),
                spec.idField(),
                spec.k(),
                spec.effectiveTensor(),
                spec.filter(),
                spec.effectiveProfile(),
                spec.effectiveSummary(),
                spec.idFromDocumentId(),
                spec.idFromMatchFeatures(),
                spec.targetHitsMode(),
                spec.exploreAdditionalHits(),
                spec.approximate(),
                spec.encoding(),
                spec.softTimeout(),
                remainingMs
            );

            VespaEndpoint endpoint = endpoints.get((startIndex + attempt) % endpoints.size());
            URI searchUri = endpoint.searchUri();
            HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(searchUri)
                .POST(HttpRequest.BodyPublishers.ofByteArray(payload))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .timeout(Duration.ofNanos(Math.max(1_000_000L, remainingNanos)));
            // JDK HttpClient does not support h2c prior knowledge; requesting HTTP_2 over plaintext
            // http:// sends "Upgrade: h2c" on every POST (which Vespa Jetty declines on requests with
            // bodies, degrading throughput ~30-40%). Use keep-alive HTTP/1.1 for plaintext http://
            // while keeping true ALPN HTTP/2 multiplexing for https:// endpoints.
            if (cfg.httpVersion() == VespaHttpVersion.HTTP_2 && endpoint.isPlaintextHttp()) {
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
                    success ? VespaCodec.MAX_RESPONSE_BYTES : VespaCodec.MAX_ERROR_BODY_BYTES,
                    success
                );
                activeSubscriberRef.set(sub);
                if (timedOutByDeadline.get()) {
                    sub.abort(new TimeoutException("Vespa HTTP response timed out"));
                }
                return sub;
            };

            CompletableFuture<HttpResponse<byte[]>> responseFuture = cfg.httpClient().sendAsync(httpRequest, bodyHandler);

            // End-to-end deadline timer covers BOTH headers AND full response body streaming.
            // Dispatch abort/cancel onto the external_knn executor so ES's single-threaded scheduler
            // never executes downstream search continuations inline.
            ScheduledFuture<?> deadlineTask = scheduleDeadline(remainingNanos, () -> {
                if (timedOutByDeadline.compareAndSet(false, true)) {
                    Runnable abortAction = () -> {
                        BoundedByteArraySubscriber sub = activeSubscriberRef.get();
                        if (sub != null) {
                            sub.abort(new TimeoutException("Vespa HTTP response body timed out"));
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
                            ? new TimeoutException("Vespa HTTP request timed out")
                            : unwrapAndTranslate(throwable);
                        boolean canRetry = attempt + 1 < maxAttempts
                            && isRetryableFailure(failure)
                            && (deadlineNanos - System.nanoTime()) >= MIN_RETRY_BUDGET_NANOS
                            && closed.get() == false;
                        if (canRetry) {
                            logger.debug(
                                "Vespa request to [{}] failed transiently ({}); retrying next endpoint",
                                endpoint,
                                failure.getMessage()
                            );
                            executeAttempt(endpoints, startIndex, attempt + 1, maxAttempts, deadlineNanos, spec, listener);
                            return;
                        }
                        listener.onFailure(failure);
                        return;
                    }

                    int status = response.statusCode();
                    byte[] bodyBytes = response.body();
                    if (status < 200 || status >= 300) {
                        boolean retryableStatus = status == 502 || status == 503 || status == 504;
                        String snippet = VespaCodec.sanitizeErrorSnippet(bodyBytes);
                        String message = snippet.isEmpty()
                            ? "Vespa HTTP error status [" + status + "]"
                            : "Vespa HTTP error status [" + status + "]: " + snippet;
                        VespaProtocolException httpErr = new VespaProtocolException(message, status, retryableStatus);
                        if (retryableStatus
                            && attempt + 1 < maxAttempts
                            && (deadlineNanos - System.nanoTime()) >= MIN_RETRY_BUDGET_NANOS
                            && closed.get() == false) {
                            logger.debug("Vespa endpoint [{}] returned HTTP {}; retrying next endpoint", endpoint, status);
                            executeAttempt(endpoints, startIndex, attempt + 1, maxAttempts, deadlineNanos, spec, listener);
                            return;
                        }
                        listener.onFailure(httpErr);
                        return;
                    }

                    KnnHitList hits = VespaCodec.parseSearchResponse(
                        bodyBytes,
                        spec.idField(),
                        spec.k(),
                        spec.idFromDocumentId(),
                        spec.idFromMatchFeatures(),
                        spec.scoreMode(),
                        spec.allowPartialCoverage()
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

    /**
     * Pure non-blocking {@link HttpResponse.BodySubscriber} capping buffered response size in
     * {@link #onNext(List)} without ever blocking an {@code external_knn} worker thread.
     */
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
                            overflowError = new VespaProtocolException(
                                "Vespa response body exceeded maximum size [" + maxBytes + "] bytes"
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
        // Preserve HttpConnectTimeoutException as a retryable IOException so coordinator mode
        // fails over from a SYN-dropping endpoint to healthy endpoints within remaining budget.
        if (cur instanceof HttpConnectTimeoutException hcte) {
            return hcte;
        }
        if (cur instanceof HttpTimeoutException) {
            return new TimeoutException("Vespa HTTP request timed out");
        }
        if (cur instanceof CancellationException) {
            return new TimeoutException("Vespa HTTP request cancelled");
        }
        if (cur instanceof TimeoutException te) {
            return te;
        }
        if (cur instanceof Exception ex) {
            return ex;
        }
        return new IOException("Vespa HTTP request failed: " + cur.getClass().getSimpleName(), cur);
    }

    private static Exception asException(Throwable t) {
        if (t instanceof Exception ex) {
            return ex;
        }
        return new IOException("Vespa execution error: " + t.getClass().getSimpleName(), t);
    }

    private static boolean isRetryableFailure(Exception failure) {
        if (failure instanceof TimeoutException || failure instanceof ClientClosedException) {
            return false;
        }
        if (failure instanceof VespaProtocolException vpe) {
            return vpe.retryable();
        }
        return failure instanceof IOException;
    }

    private boolean tryAcquirePermit(int maxConcurrent) {
        while (true) {
            int current = inFlight.get();
            if (current >= maxConcurrent) {
                return false;
            }
            if (inFlight.compareAndSet(current, current + 1)) {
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

    private HttpClient buildHttpClient(VespaHttpVersion version, long connectTimeoutNanos, @Nullable SSLContext sslContext) {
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

    private static void warnIfPlaintextApiKey(List<VespaEndpoint> endpoints, @Nullable String apiKey) {
        if (apiKey == null || apiKey.isEmpty()) {
            return;
        }
        for (VespaEndpoint ep : endpoints) {
            if (ep.isPlaintextHttp()) {
                logger.warn(
                    "Vespa provider configured with api_key over plaintext http:// endpoint [{}]; prefer https:// in production",
                    ep
                );
                return;
            }
        }
    }

    private static List<VespaEndpoint> parseNonEmptyEndpoints(List<String> specs) {
        List<VespaEndpoint> endpoints = VespaEndpoint.parseList(specs);
        if (endpoints.isEmpty()) {
            throw new IllegalArgumentException("Vespa provider requires at least one endpoint URL");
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
                throw new IllegalArgumentException("Vespa api_key must not contain control or non-ASCII characters");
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
                throw new IllegalArgumentException("Vespa tls.ca_cert contained no valid X.509 certificates");
            }
            KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
            ks.load(null, null);
            int idx = 0;
            for (Certificate cert : certs) {
                ks.setCertificateEntry("vespa-ca-" + (idx++), cert);
            }
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ks);
            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(null, tmf.getTrustManagers(), null);
            return sslContext;
        } catch (GeneralSecurityException | IOException ex) {
            throw new IllegalArgumentException("Invalid Vespa tls.ca_cert PEM bundle: " + ex.getMessage(), ex);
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
