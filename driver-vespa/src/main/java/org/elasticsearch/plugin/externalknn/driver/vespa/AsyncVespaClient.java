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
import org.elasticsearch.plugin.externalknn.http.BoundedByteArraySubscriber;
import org.elasticsearch.plugin.externalknn.http.HttpClientSupport;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.ScoreNormalization;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;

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
import java.util.function.Supplier;
import javax.net.ssl.SSLContext;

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
        HttpClientSupport.ClientLease clientLease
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
        boolean allowSoftTimeoutPartial,
        ScoreNormalization scoreMode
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
        Objects.requireNonNull(httpVersion, "httpVersion must not be null");
        Objects.requireNonNull(timeout, "timeout must not be null");
        Objects.requireNonNull(connectTimeout, "connectTimeout must not be null");
        Objects.requireNonNull(queryTensor, "queryTensor must not be null");
        Objects.requireNonNull(scoreMode, "scoreMode must not be null");
        Objects.requireNonNull(vectorEncoding, "vectorEncoding must not be null");
        Objects.requireNonNull(targetHitsMode, "targetHitsMode must not be null");
        Objects.requireNonNull(authHeader, "authHeader must not be null");
        if (maxConcurrentRequests < 1) {
            throw new IllegalArgumentException("maxConcurrentRequests must be >= 1, got [" + maxConcurrentRequests + "]");
        }

        List<VespaEndpoint> endpoints = parseNonEmptyEndpoints(endpointSpecs);
        String resolvedApiKey = extractOptionalApiKey(apiKey);
        byte[] caCertPem = HttpClientSupport.extractOptionalPemBytes(tlsCaCert);
        byte[] caDigest = caCertPem != null ? sha256(caCertPem) : null;
        SSLContext sslContext = null;
        try {
            if (caCertPem != null) {
                sslContext = HttpClientSupport.buildSslContextFromPem(caCertPem, "vespa tls.ca_cert");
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
                queryTensor,
                normalizeOptional(summary),
                allowPartialCoverage,
                scoreMode,
                vectorEncoding,
                targetHitsMode,
                authHeader,
                authScheme != null ? authScheme : "",
                resolvedApiKey,
                caDigest,
                new HttpClientSupport.ClientLease(client)
            )
        );
    }

    /**
     * Validates {@code api_key} and {@code tls.ca_cert} without mutating any live client state.
     */
    public static void validateCredentials(@Nullable SecureString apiKey, @Nullable SecureString tlsCaCert) {
        extractOptionalApiKey(apiKey);
        byte[] caCertPem = HttpClientSupport.extractOptionalPemBytes(tlsCaCert);
        if (caCertPem != null) {
            try {
                HttpClientSupport.buildSslContextFromPem(caCertPem, "vespa tls.ca_cert");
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
        Objects.requireNonNull(httpVersion, "httpVersion must not be null");
        Objects.requireNonNull(timeout, "timeout must not be null");
        Objects.requireNonNull(connectTimeout, "connectTimeout must not be null");
        Objects.requireNonNull(queryTensor, "queryTensor must not be null");
        Objects.requireNonNull(scoreMode, "scoreMode must not be null");
        Objects.requireNonNull(vectorEncoding, "vectorEncoding must not be null");
        Objects.requireNonNull(targetHitsMode, "targetHitsMode must not be null");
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
                "vespa",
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
                        ? HttpClientSupport.buildSslContextFromPem(caCertPem, "vespa tls.ca_cert")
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
                "vespa",
                logger
            );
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
        Supplier<ThreadContext.StoredContext> restorableContext = threadContext != null ? threadContext.newRestorableContext(true) : null;
        ConfigSnapshot cfg = configRef.get();
        if (tryAcquirePermit(cfg.maxConcurrentRequests()) == false) {
            listener.onFailure(
                new VespaSaturatedException(
                    "Vespa client saturated (max_concurrent_requests=" + cfg.maxConcurrentRequests() + ")"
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
            String effectiveIdField = options.idField() != null ? options.idField() : idField;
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
            boolean allowSoftTimeoutPartial = Boolean.TRUE.equals(options.softTimeout());

            AttemptSpec spec = new AttemptSpec(
                schema,
                vectorField,
                vector,
                effectiveIdField,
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
                cfg.allowPartialCoverage(),
                allowSoftTimeoutPartial,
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
            long attemptBudgetNanos = computeAttemptBudgetNanos(remainingNanos, maxAttempts - attempt);
            long attemptTimeoutMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(attemptBudgetNanos));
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
                attemptTimeoutMs
            );

            VespaEndpoint endpoint = endpoints.get((startIndex + attempt) % endpoints.size());
            URI searchUri = endpoint.searchUri();
            HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(searchUri)
                .POST(HttpRequest.BodyPublishers.ofByteArray(payload))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .timeout(Duration.ofNanos(Math.max(1_000_000L, attemptBudgetNanos)));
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

            HttpResponse.BodyHandler<byte[]> bodyHandler = responseInfo -> {
                int status = responseInfo.statusCode();
                boolean success = status >= 200 && status < 300;
                BoundedByteArraySubscriber sub = new BoundedByteArraySubscriber(
                    status,
                    success ? VespaCodec.MAX_RESPONSE_BYTES : VespaCodec.MAX_ERROR_BODY_BYTES,
                    success,
                    VespaProtocolException::new
                );
                activeSubscriberRef.set(sub);
                if (timedOutByDeadline.get()) {
                    sub.abort(new TimeoutException("Vespa HTTP response timed out"));
                }
                return sub;
            };

            final CompletableFuture<HttpResponse<byte[]>> responseFuture;
            try {
                responseFuture = sendWithActiveLease(httpRequest, bodyHandler);
            } catch (IOException ioe) {
                if (attempt + 1 < maxAttempts
                    && (deadlineNanos - System.nanoTime()) >= MIN_RETRY_BUDGET_NANOS
                    && closed.get() == false) {
                    executeAttempt(endpoints, startIndex, attempt + 1, maxAttempts, deadlineNanos, spec, listener);
                    return;
                }
                listener.onFailure(ioe);
                return;
            }
            if (responseFuture == null) {
                listener.onFailure(new ClientClosedException("Vespa KNN client is closed"));
                return;
            }

            // End-to-end deadline timer covers BOTH headers AND full response body streaming.
            // Dispatch abort/cancel onto the external_knn executor so ES's single-threaded scheduler
            // never executes downstream search continuations inline.
            final Runnable cancelDeadline;
            try {
                cancelDeadline = scheduleDeadline(attemptBudgetNanos, () -> {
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
            } catch (RejectedExecutionException rex) {
                timedOutByDeadline.set(true);
                BoundedByteArraySubscriber sub = activeSubscriberRef.get();
                if (sub != null) {
                    sub.abort(rex);
                }
                responseFuture.cancel(true);
                listener.onFailure(rex);
                return;
            }

            responseFuture.whenComplete((response, throwable) -> {
                cancelDeadline.run();
                final KnnHitList hits;
                try {
                    BoundedByteArraySubscriber sub = activeSubscriberRef.get();
                    if (sub != null && sub.overflowError() != null) {
                        listener.onFailure(sub.overflowError());
                        return;
                    }
                    if (throwable != null) {
                        if (sub != null && sub.truncatedBody() != null && (sub.statusCode() < 200 || sub.statusCode() >= 300)) {
                            handleHttpStatusError(
                                sub.statusCode(),
                                sub.truncatedBody(),
                                endpoint,
                                endpoints,
                                startIndex,
                                attempt,
                                maxAttempts,
                                deadlineNanos,
                                spec,
                                listener
                            );
                            return;
                        }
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
                        handleHttpStatusError(
                            status,
                            bodyBytes,
                            endpoint,
                            endpoints,
                            startIndex,
                            attempt,
                            maxAttempts,
                            deadlineNanos,
                            spec,
                            listener
                        );
                        return;
                    }

                    hits = VespaCodec.parseSearchResponse(
                        bodyBytes,
                        spec.idField(),
                        spec.k(),
                        spec.idFromDocumentId(),
                        spec.idFromMatchFeatures(),
                        spec.scoreMode(),
                        spec.allowPartialCoverage(),
                        spec.allowSoftTimeoutPartial()
                    );
                } catch (Exception ex) {
                    listener.onFailure(ex);
                    return;
                } catch (Error err) {
                    listener.onFailure(new IllegalStateException("Vespa fatal error: " + err.getClass().getSimpleName(), err));
                    throw err;
                }
                listener.onResponse(hits);
            });
        } catch (Exception ex) {
            listener.onFailure(ex);
        } catch (Error err) {
            listener.onFailure(new IllegalStateException("Vespa fatal error: " + err.getClass().getSimpleName(), err));
            throw err;
        }
    }

    private void handleHttpStatusError(
        int status,
        @Nullable byte[] bodyBytes,
        VespaEndpoint endpoint,
        List<VespaEndpoint> endpoints,
        int startIndex,
        int attempt,
        int maxAttempts,
        long deadlineNanos,
        AttemptSpec spec,
        ActionListener<KnnHitList> listener
    ) {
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
        throw new IOException("Vespa HTTP transport reloaded concurrently during dispatch");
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
        return new IllegalStateException("Vespa HTTP request failed: " + cur.getClass().getSimpleName(), cur);
    }

    private static Exception asException(Throwable t) {
        if (t instanceof Exception ex) {
            return ex;
        }
        return new IllegalStateException("Vespa execution error: " + t.getClass().getSimpleName(), t);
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
        HttpClientSupport.closeAllClients(toClose, 2_000L, "vespa", logger);
    }
}
