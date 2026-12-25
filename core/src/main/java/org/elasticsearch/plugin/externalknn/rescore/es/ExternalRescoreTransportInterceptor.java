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

package org.elasticsearch.plugin.externalknn.rescore.es;

import org.apache.lucene.search.TopDocs;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.search.SearchTransportService;
import org.elasticsearch.common.lucene.search.TopDocsAndMaxScore;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.lucene.grouping.TopFieldGroups;
import org.elasticsearch.plugin.externalknn.es.ShardCancellationContext;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreService;
import org.elasticsearch.plugin.externalknn.rescore.es.ExternalRescoreAsyncHandoff.PendingAsyncRescore;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreValidationException;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.fetch.FetchSearchResult;
import org.elasticsearch.search.fetch.QueryFetchSearchResult;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.query.QuerySearchRequest;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.query.SearchTimeoutException;
import org.elasticsearch.search.rescore.RescorerBuilder;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportInterceptor;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;

import java.io.IOException;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * {@link TransportInterceptor} implementing the two-stage async shard rescore handoff for
 * {@code indices:data/read/search[phase/query]} and {@code indices:data/read/search[phase/query/id]}.
 *
 * <p>On eligible multi-shard searches, the ES {@code search} thread only executes Stage 1
 * (sub-millisecond {@code long} {@code doc_values} extraction) and immediately returns its
 * {@link QuerySearchResult}, releasing the {@code search} thread back to the pool. Stage 2 retains
 * {@code qsr.incRef()}, runs the remote gRPC rescore RPC asynchronously on the NIO event loop,
 * applies scoring + {@code TopFieldDocs} preservation + {@code from + size} trimming off the selector
 * thread, propagates degradation response headers under restored {@link ThreadContext}, sends
 * {@code qsr} to the delegate channel, and releases {@code qsr.decRef()} in {@code finally}.
 *
 * <p>Also safeguards Point-In-Time (PIT) reader contexts ({@code shardReq.readerId() != null}) from
 * accidental cleanup, frees ephemeral reader contexts when {@code missing_score_policy: "drop"}
 * drops 100% of shard hits, and strips 0-hit sync placeholders cleanly after {@code RescorePhase}.
 */
public final class ExternalRescoreTransportInterceptor implements TransportInterceptor {

    private static final Logger logger = LogManager.getLogger(ExternalRescoreTransportInterceptor.class);
    private static final String DEGRADATION_AGGREGATOR_KEY = "external_knn.degradation_aggregator";
    private static final int MAX_AGGREGATED_REASONS = 3;

    private record InterceptionPlan(
        ShardSearchRequest shardRequest,
        boolean asyncEligible,
        boolean ownsErrorReaderContext,
        boolean ownsEmptiedSuccessContext
    ) {}

    /**
     * Coordinator-side aggregator ensuring shard-level {@code X-External-Knn-Degraded} /
     * {@code X-External-Knn-Degraded-Reason} / {@code Warning} headers from any degraded shard survive
     * onto whichever shard finishes last and drives {@code AbstractSearchAsyncAction.onPhaseDone()},
     * as well as across subsequent {@code FETCH_ID_ACTION_NAME} responses.
     */
    private static final class DegradationAggregator {
        private final ReentrantLock deliveryLock = new ReentrantLock();
        private volatile boolean degraded;
        private final Set<String> reasons = new LinkedHashSet<>();
        private final Set<String> warnings = new LinkedHashSet<>();

        DegradationAggregator() {}

        void mergeAndDeliver(ThreadContext tc, Runnable delivery) {
            deliveryLock.lock();
            try {
                mergeAndPropagate(tc);
                delivery.run();
            } finally {
                deliveryLock.unlock();
            }
        }

        void mergeAndPropagate(ThreadContext tc) {
            Map<String, List<String>> hdrs = tc.getResponseHeaders();
            List<String> deg = hdrs.get(ExternalKnnService.DEGRADED_HEADER);
            boolean incomingDegraded = deg != null && deg.isEmpty() == false;
            if (incomingDegraded == false && this.degraded == false) {
                return;
            }
            List<String> snapshotReasons;
            List<String> snapshotWarnings;
            synchronized (this) {
                if (incomingDegraded) {
                    this.degraded = true;
                    List<String> incReasons = hdrs.get(ExternalKnnService.DEGRADED_REASON_HEADER);
                    if (incReasons != null) {
                        for (String r : incReasons) {
                            if (reasons.size() >= MAX_AGGREGATED_REASONS) {
                                break;
                            }
                            if (r != null && r.isBlank() == false) {
                                reasons.add(r);
                            }
                        }
                    }
                    List<String> incWarnings = hdrs.get(ExternalKnnService.WARNING_HEADER);
                    if (incWarnings != null) {
                        for (String w : incWarnings) {
                            if (warnings.size() >= MAX_AGGREGATED_REASONS) {
                                break;
                            }
                            if (w != null && w.contains("Elasticsearch-external-knn")) {
                                warnings.add(w);
                            }
                        }
                    }
                }
                if (this.degraded == false) {
                    return;
                }
                snapshotReasons = List.copyOf(reasons);
                snapshotWarnings = List.copyOf(warnings);
            }
            if (incomingDegraded == false) {
                tc.addResponseHeader(ExternalKnnService.DEGRADED_HEADER, "true");
            }
            List<String> curReasons = hdrs.get(ExternalKnnService.DEGRADED_REASON_HEADER);
            for (String r : snapshotReasons) {
                if (curReasons == null || curReasons.contains(r) == false) {
                    tc.addResponseHeader(ExternalKnnService.DEGRADED_REASON_HEADER, r);
                }
            }
            List<String> curWarnings = hdrs.get(ExternalKnnService.WARNING_HEADER);
            for (String w : snapshotWarnings) {
                if (curWarnings == null || curWarnings.contains(w) == false) {
                    tc.addResponseHeader(ExternalKnnService.WARNING_HEADER, w);
                }
            }
        }
    }

    private final ThreadContext threadContext;
    private final Supplier<ExternalRescoreService> serviceSupplier;

    public ExternalRescoreTransportInterceptor(
        ThreadContext threadContext,
        Supplier<ExternalRescoreService> serviceSupplier
    ) {
        this.threadContext = Objects.requireNonNull(threadContext, "threadContext must not be null");
        this.serviceSupplier = Objects.requireNonNull(serviceSupplier, "serviceSupplier must not be null");
    }

    @Override
    public AsyncSender interceptSender(AsyncSender sender) {
        return new AsyncSender() {
            @Override
            public <T extends TransportResponse> void sendRequest(
                Transport.Connection connection,
                String action,
                TransportRequest request,
                TransportRequestOptions options,
                TransportResponseHandler<T> handler
            ) {
                boolean isFetchAction = SearchTransportService.FETCH_ID_ACTION_NAME.equals(action);
                boolean isQueryAction = SearchTransportService.QUERY_ACTION_NAME.equals(action)
                    || SearchTransportService.QUERY_ID_ACTION_NAME.equals(action);
                if (isQueryAction == false && isFetchAction == false) {
                    sender.sendRequest(connection, action, request, options, handler);
                    return;
                }
                if (isFetchAction) {
                    Object existingFetch = threadContext.getTransient(DEGRADATION_AGGREGATOR_KEY);
                    if (existingFetch instanceof DegradationAggregator da) {
                        TransportResponseHandler<T> fetchHandler = new TransportResponseHandler<>() {
                            @Override
                            public T read(StreamInput in) throws IOException {
                                return handler.read(in);
                            }

                            @Override
                            public void handleResponse(T response) {
                                da.mergeAndPropagate(threadContext);
                                handler.handleResponse(response);
                            }

                            @Override
                            public void handleException(TransportException exp) {
                                da.mergeAndPropagate(threadContext);
                                handler.handleException(exp);
                            }

                            @Override
                            public Executor executor() {
                                return handler.executor();
                            }
                        };
                        sender.sendRequest(connection, action, request, options, fetchHandler);
                        return;
                    }
                    sender.sendRequest(connection, action, request, options, handler);
                    return;
                }
                ShardSearchRequest shardReq = extractShardSearchRequest(request);
                if (shardReq == null || shardReq.numberOfShards() <= 1 || shardReq.source() == null) {
                    sender.sendRequest(connection, action, request, options, handler);
                    return;
                }
                DegradationAggregator aggregator;
                Object existing = threadContext.getTransient(DEGRADATION_AGGREGATOR_KEY);
                if (existing instanceof DegradationAggregator da) {
                    aggregator = da;
                } else if (existing == null) {
                    aggregator = new DegradationAggregator();
                    threadContext.putTransient(DEGRADATION_AGGREGATOR_KEY, aggregator);
                } else {
                    sender.sendRequest(connection, action, request, options, handler);
                    return;
                }
                TransportResponseHandler<T> wrappedHandler = new TransportResponseHandler<>() {
                    @Override
                    public T read(StreamInput in) throws IOException {
                        return handler.read(in);
                    }

                    @Override
                    public void handleResponse(T response) {
                        aggregator.mergeAndDeliver(threadContext, () -> handler.handleResponse(response));
                    }

                    @Override
                    public void handleException(TransportException exp) {
                        aggregator.mergeAndDeliver(threadContext, () -> handler.handleException(exp));
                    }

                    @Override
                    public Executor executor() {
                        return handler.executor();
                    }
                };
                sender.sendRequest(connection, action, request, options, wrappedHandler);
            }
        };
    }

    @Nullable
    private static ShardSearchRequest extractShardSearchRequest(TransportRequest request) {
        if (request instanceof ShardSearchRequest ssr) {
            return ssr;
        }
        if (request instanceof QuerySearchRequest qsr) {
            return qsr.shardSearchRequest();
        }
        return null;
    }

    @Override
    public <T extends TransportRequest> TransportRequestHandler<T> interceptHandler(
        String action,
        Executor executor,
        boolean forceExecution,
        TransportRequestHandler<T> actualHandler
    ) {
        boolean isQueryAction = SearchTransportService.QUERY_ACTION_NAME.equals(action);
        boolean isQueryIdAction = SearchTransportService.QUERY_ID_ACTION_NAME.equals(action);
        if (isQueryAction == false && isQueryIdAction == false) {
            return actualHandler;
        }
        return (request, channel, task) -> {
            ShardSearchRequest shardReq = extractShardSearchRequest(request);
            ExternalRescoreService service = serviceSupplier.get();
            TimeValue defaultSearchTimeout = service != null ? service.defaultSearchTimeout() : null;
            ShardCancellationContext cancelCtx = shardReq != null
                ? ShardCancellationContext.fromShardRequest(shardReq, task, defaultSearchTimeout)
                : null;
            InterceptionPlan plan = service != null ? planInterception(request, isQueryIdAction) : null;
            if (plan == null) {
                if (cancelCtx == null) {
                    actualHandler.messageReceived(request, channel, task);
                    return;
                }
                try (ThreadContext.StoredContext ignored = threadContext.newStoredContextPreservingResponseHeaders()) {
                    threadContext.putTransient(ShardCancellationContext.THREAD_CONTEXT_KEY, cancelCtx);
                    actualHandler.messageReceived(request, channel, task);
                }
                return;
            }
            ExternalRescoreAsyncHandoff handoff = new ExternalRescoreAsyncHandoff(plan.shardRequest(), plan.asyncEligible());
            TransportChannel wrappedChannel = new AsyncRescoreTransportChannel(
                channel,
                task,
                service,
                threadContext,
                handoff,
                cancelCtx,
                plan.shardRequest().allowPartialSearchResults(),
                plan.ownsErrorReaderContext(),
                plan.ownsEmptiedSuccessContext()
            );
            try (ThreadContext.StoredContext ignored = threadContext.newStoredContextPreservingResponseHeaders()) {
                threadContext.putTransient(ExternalRescoreAsyncHandoff.THREAD_CONTEXT_KEY, handoff);
                if (cancelCtx != null) {
                    threadContext.putTransient(ShardCancellationContext.THREAD_CONTEXT_KEY, cancelCtx);
                }
                actualHandler.messageReceived(request, wrappedChannel, task);
            }
        };
    }

    @Nullable
    static InterceptionPlan planInterception(TransportRequest request, boolean isQueryIdAction) {
        ShardSearchRequest shardReq;
        if (request instanceof ShardSearchRequest ssr) {
            shardReq = ssr;
        } else if (request instanceof QuerySearchRequest qsr) {
            shardReq = qsr.shardSearchRequest();
        } else {
            return null;
        }
        if (shardReq == null) {
            return null;
        }
        SearchSourceBuilder source = shardReq.source();
        if (source == null) {
            return null;
        }
        @SuppressWarnings("rawtypes")
        List<RescorerBuilder> rescores = source.rescores();
        if (rescores == null || rescores.isEmpty()) {
            return null;
        }
        boolean hasAnyExternalRescore = false;
        for (RescorerBuilder<?> rb : rescores) {
            if (rb instanceof ExternalRescoreBuilder) {
                hasAnyExternalRescore = true;
                break;
            }
        }
        if (hasAnyExternalRescore == false) {
            return null;
        }

        // PIT requests carry shardReq.readerId() != null and MUST NOT be closed by this interceptor.
        // For non-PIT queries:
        // - On errors: only QUERY_ACTION_NAME owns the ephemeral ReaderContext (DfsQueryPhase releases QUERY_ID_ACTION_NAME on failure).
        // - On emptied-success (100% hit drop flipping hasSearchContext() true->false): BOTH QUERY_ACTION_NAME and
        //   QUERY_ID_ACTION_NAME must free the ephemeral ReaderContext because the coordinator skips free_context.
        boolean isPitSearch = shardReq.readerId() != null;
        boolean ownsErrorReaderContext = (isQueryIdAction == false && isPitSearch == false);
        boolean ownsEmptiedSuccessContext = (isPitSearch == false);

        boolean asyncEligible = (isQueryIdAction || shardReq.numberOfShards() > 1)
            && Boolean.TRUE.equals(source.explain()) == false
            && source.collapse() == null
            && source.profile() == false
            && (rescores.get(rescores.size() - 1) instanceof ExternalRescoreBuilder);

        return new InterceptionPlan(shardReq, asyncEligible, ownsErrorReaderContext, ownsEmptiedSuccessContext);
    }

    private static final class AsyncRescoreTransportChannel implements TransportChannel {
        private final TransportChannel delegate;
        private final Task task;
        private final ExternalRescoreService service;
        private final ThreadContext threadContext;
        private final ExternalRescoreAsyncHandoff handoff;
        @Nullable
        private final ShardCancellationContext cancelCtx;
        private final boolean allowPartialSearchResults;
        private final boolean ownsErrorReaderContext;
        private final boolean ownsEmptiedSuccessContext;
        private final AtomicBoolean responded = new AtomicBoolean(false);

        AsyncRescoreTransportChannel(
            TransportChannel delegate,
            Task task,
            ExternalRescoreService service,
            ThreadContext threadContext,
            ExternalRescoreAsyncHandoff handoff,
            @Nullable ShardCancellationContext cancelCtx,
            boolean allowPartialSearchResults,
            boolean ownsErrorReaderContext,
            boolean ownsEmptiedSuccessContext
        ) {
            this.delegate = delegate;
            this.task = task;
            this.service = service;
            this.threadContext = threadContext;
            this.handoff = handoff;
            this.cancelCtx = cancelCtx;
            this.allowPartialSearchResults = allowPartialSearchResults;
            this.ownsErrorReaderContext = ownsErrorReaderContext;
            this.ownsEmptiedSuccessContext = ownsEmptiedSuccessContext;
        }

        @Override
        public String getProfileName() {
            return delegate.getProfileName();
        }

        @Override
        public TransportVersion getVersion() {
            return delegate.getVersion();
        }

        @Override
        public void sendResponse(TransportResponse response) {
            boolean syncEmptyDrop = handoff.consumeSyncEmptyDrop();
            PendingAsyncRescore pending = handoff.consume();

            // Prioritize syncEmptyDrop so an upstream rescorer's 100% drop can never be resurrected
            // by a downstream rescorer publishing a pending async task on the 1-doc placeholder.
            if (syncEmptyDrop || pending == null || !(response instanceof QuerySearchResult qsr)) {
                if (syncEmptyDrop) {
                    applySyncEmptyDropCleanup(response);
                } else {
                    normalizeCollapsedGroupValues(response);
                }
                if (responded.compareAndSet(false, true)) {
                    delegate.sendResponse(response);
                }
                return;
            }

            // Capture caller ThreadContext WITHOUT merging stale headers from future worker threads.
            Supplier<ThreadContext.StoredContext> restorableContext = threadContext.newRestorableContext(false);

            if (task instanceof CancellableTask ct && ct.isCancelled()) {
                if (responded.compareAndSet(false, true)) {
                    freeContextAndSendError(
                        qsr,
                        new TaskCancelledException("Search shard task cancelled before external_rescore RPC"),
                        restorableContext
                    );
                }
                return;
            }

            if (cancelCtx != null && cancelCtx.isTimedOut()) {
                qsr.incRef();
                finishWithSearchTimeout(qsr, pending, restorableContext);
                return;
            }

            // Fast zero-RPC path when Stage 1 found 0 doc_values in the window (handles missing_score_policy=drop
            // cleanly post-RescorePhase without risking ArrayIndexOutOfBoundsException in RescorePhase.execute).
            if (pending.request() == null) {
                qsr.incRef();
                finishWithSuccess(qsr, pending, null, restorableContext);
                return;
            }

            // Retain QuerySearchResult BEFORE returning so SearchService's ActionRunnable.supplyAndDecRef
            // does not free aggregations / BigArrays while the async gRPC RPC is in flight.
            qsr.incRef();

            CompletableFuture<RescoreResponse> rpcFuture = null;
            Runnable cancelSearchTimeoutTimer = () -> {};
            try {
                rpcFuture = service.rescoreAsync(pending.provider(), pending.request());
                final CompletableFuture<RescoreResponse> boundFuture = rpcFuture;
                final AtomicBoolean cancelledByTask = new AtomicBoolean(false);
                final AtomicBoolean timedOutBySearchTimeout = new AtomicBoolean(false);

                if (task instanceof CancellableTask ct) {
                    ct.addListener(() -> {
                        cancelledByTask.set(true);
                        boundFuture.cancel(true);
                    });
                    if (ct.isCancelled()) {
                        cancelledByTask.set(true);
                        boundFuture.cancel(true);
                    }
                }

                if (cancelCtx != null && cancelCtx.hasDeadline()) {
                    long remainingNanos = cancelCtx.remainingTimeoutNanos();
                    cancelSearchTimeoutTimer = scheduleSearchTimeout(remainingNanos, () -> {
                        if (responded.get() == false && timedOutBySearchTimeout.compareAndSet(false, true)) {
                            Runnable onTimeout = () -> {
                                boundFuture.cancel(true);
                                finishWithSearchTimeout(qsr, pending, restorableContext);
                            };
                            try {
                                service.completionExecutor().execute(onTimeout);
                            } catch (RejectedExecutionException ignored) {
                                onTimeout.run();
                            }
                        }
                    });
                }

                final Runnable stopTimer = cancelSearchTimeoutTimer;
                final boolean driverUsesWorkerThread = pending.provider().driver().completesOnWorkerThread();
                boundFuture.whenComplete((rescoreResponse, error) -> {
                    stopTimer.run();
                    Runnable finish = () -> {
                        if (timedOutBySearchTimeout.get()) {
                            finishWithSearchTimeout(qsr, pending, restorableContext);
                        } else if (error != null) {
                            finishWithFailure(qsr, pending, unwrap(error), restorableContext);
                        } else {
                            finishWithSuccess(qsr, pending, rescoreResponse, restorableContext);
                        }
                    };
                    // Run inline on the driver's worker thread when guaranteed off-selector and not
                    // triggered synchronously on a canceller/scheduler thread; otherwise offload to
                    // completionExecutor with guaranteed fallback on RejectedExecutionException so
                    // qsr.decRef() and delegate.sendResponse() ALWAYS execute.
                    if (driverUsesWorkerThread && cancelledByTask.get() == false && timedOutBySearchTimeout.get() == false) {
                        finish.run();
                    } else {
                        try {
                            service.completionExecutor().execute(finish);
                        } catch (RejectedExecutionException ignored) {
                            finish.run();
                        }
                    }
                });
            } catch (Throwable t) {
                cancelSearchTimeoutTimer.run();
                if (rpcFuture != null) {
                    rpcFuture.cancel(true);
                }
                finishWithFailure(qsr, pending, t, restorableContext);
            }
        }

        private Runnable scheduleSearchTimeout(long delayNanos, Runnable onTimeout) {
            long clamped = Math.max(1L, delayNanos);
            ScheduledExecutorService scheduler = service.scheduler();
            if (scheduler != null) {
                try {
                    ScheduledFuture<?> future = scheduler.schedule(onTimeout, clamped, TimeUnit.NANOSECONDS);
                    return () -> future.cancel(false);
                } catch (RejectedExecutionException ignored) {
                    // Fall through to CompletableFuture.delayedExecutor
                }
            }
            AtomicBoolean cancelled = new AtomicBoolean(false);
            CompletableFuture.delayedExecutor(clamped, TimeUnit.NANOSECONDS, service.completionExecutor()).execute(() -> {
                if (cancelled.get() == false) {
                    onTimeout.run();
                }
            });
            return () -> cancelled.set(true);
        }

        @Override
        public void sendResponse(Exception exception) {
            handoff.consume();
            handoff.consumeSyncEmptyDrop();
            if (responded.compareAndSet(false, true)) {
                delegate.sendResponse(exception);
            }
        }

        /**
         * ES 9.2.1 {@code RescorePhase.rewriteTopFieldGroups} allocates {@code new Object[orig.groupValues.length]}
         * even when {@code missing_score_policy: "drop"} shrinks {@code scoreDocs.length}. Trim trailing null
         * slots so {@code groupValues.length == scoreDocs.length} before cross-node serialization/merge.
         */
        private static void normalizeCollapsedGroupValues(TransportResponse response) {
            QuerySearchResult qsr = null;
            if (response instanceof QuerySearchResult q) {
                qsr = q;
            } else if (response instanceof QueryFetchSearchResult qfsr) {
                qsr = qfsr.queryResult();
            }
            if (qsr == null || qsr.topDocs() == null) {
                return;
            }
            if (qsr.topDocs().topDocs instanceof TopFieldGroups tfg
                && tfg.groupValues != null
                && tfg.groupValues.length > tfg.scoreDocs.length) {
                TopFieldGroups trimmed = new TopFieldGroups(
                    tfg.field,
                    tfg.totalHits,
                    tfg.scoreDocs,
                    tfg.fields,
                    Arrays.copyOf(tfg.groupValues, tfg.scoreDocs.length)
                );
                qsr.topDocs(new TopDocsAndMaxScore(trimmed, qsr.topDocs().maxScore), qsr.sortValueFormats());
            }
        }

        private void applySyncEmptyDropCleanup(TransportResponse response) {
            if (response instanceof QueryFetchSearchResult qfsr) {
                QuerySearchResult qsr = qfsr.queryResult();
                TopDocs empty = ExternalRescoreScoring.emptyTopDocsPreservingType(qsr.topDocs().topDocs);
                qsr.topDocs(new TopDocsAndMaxScore(empty, Float.NaN), qsr.sortValueFormats());
                FetchSearchResult fsr = qfsr.fetchResult();
                if (fsr != null && fsr.hits() != null) {
                    SearchHits emptyHits = new SearchHits(new SearchHit[0], fsr.hits().getTotalHits(), Float.NaN);
                    fsr.shardResult(emptyHits, fsr.profileResult());
                }
            } else if (response instanceof QuerySearchResult qsr) {
                boolean hadSearchContext = qsr.hasSearchContext();
                TopDocs empty = ExternalRescoreScoring.emptyTopDocsPreservingType(qsr.topDocs().topDocs);
                qsr.topDocs(new TopDocsAndMaxScore(empty, Float.NaN), qsr.sortValueFormats());
                if (ownsEmptiedSuccessContext && hadSearchContext && qsr.hasSearchContext() == false) {
                    service.freeAbandonedQueryContext(qsr);
                    qsr.clearContextId();
                }
            }
        }

        private void finishWithSuccess(
            QuerySearchResult qsr,
            PendingAsyncRescore pending,
            @Nullable RescoreResponse response,
            Supplier<ThreadContext.StoredContext> restorableContext
        ) {
            if (responded.compareAndSet(false, true) == false) {
                return;
            }
            try {
                if (task instanceof CancellableTask ct && ct.isCancelled()) {
                    freeContextAndSendError(
                        qsr,
                        new TaskCancelledException("Search shard task cancelled during external_rescore"),
                        restorableContext
                    );
                    return;
                }
                final boolean hadSearchContext;
                final String degradedReason;
                try {
                    int maxTrimSize = safeMaxTrimSize(qsr);
                    ExternalRescoreScoring.RescoreOutcome outcome = ExternalRescoreScoring.apply(
                        pending.originalTopDocs(),
                        pending.extractedWindow(),
                        response,
                        pending.normalization(),
                        pending.scoreMode(),
                        pending.queryWeight(),
                        pending.rescoreQueryWeight(),
                        pending.missingPolicy(),
                        maxTrimSize,
                        false
                    );
                    hadSearchContext = qsr.hasSearchContext();
                    qsr.topDocs(new TopDocsAndMaxScore(outcome.topDocs(), outcome.maxScore()), qsr.sortValueFormats());
                    if (response != null && response.partial()) {
                        String warn = response.warning() != null ? response.warning() : "partial rescore coverage";
                        degradedReason = "external_rescore provider ["
                            + pending.provider().name()
                            + "] shard ["
                            + pending.shardId()
                            + "] partial response: "
                            + warn;
                    } else {
                        degradedReason = null;
                    }
                } catch (Throwable t) {
                    handleScoringOrProtocolError(qsr, pending, t, restorableContext);
                    return;
                }

                // If missing_score_policy=drop removed all hits on this shard, qsr.hasSearchContext()
                // flips to false so the coordinator will skip free_context; release it proactively
                // under the restored caller ThreadContext.
                boolean releaseEmptiedContext = ownsEmptiedSuccessContext && hadSearchContext && qsr.hasSearchContext() == false;
                sendQueryResultWithContext(qsr, restorableContext, degradedReason, releaseEmptiedContext);
            } finally {
                qsr.decRef();
            }
        }

        private void finishWithFailure(
            QuerySearchResult qsr,
            PendingAsyncRescore pending,
            Throwable error,
            Supplier<ThreadContext.StoredContext> restorableContext
        ) {
            if (responded.compareAndSet(false, true) == false) {
                return;
            }
            try {
                handleScoringOrProtocolError(qsr, pending, error, restorableContext);
            } finally {
                qsr.decRef();
            }
        }

        private void finishWithSearchTimeout(
            QuerySearchResult qsr,
            PendingAsyncRescore pending,
            Supplier<ThreadContext.StoredContext> restorableContext
        ) {
            if (responded.compareAndSet(false, true) == false) {
                return;
            }
            try {
                trimQueryResultToFromPlusSize(qsr);
                try {
                    SearchTimeoutException.handleTimeout(allowPartialSearchResults, qsr.getSearchShardTarget(), qsr);
                } catch (SearchTimeoutException ste) {
                    freeContextAndSendError(qsr, ste, restorableContext);
                    return;
                }
                sendQueryResultWithContext(qsr, restorableContext, null, false);
            } finally {
                qsr.decRef();
            }
        }

        private static void trimQueryResultToFromPlusSize(QuerySearchResult qsr) {
            if (qsr.topDocs() == null || qsr.topDocs().topDocs == null) {
                return;
            }
            int maxTrimSize = safeMaxTrimSize(qsr);
            TopDocs orig = qsr.topDocs().topDocs;
            if (orig.scoreDocs != null && orig.scoreDocs.length > maxTrimSize) {
                TopDocs trimmed = ExternalRescoreScoring.trimTopDocsPreservingType(orig, maxTrimSize);
                float maxScore = trimmed.scoreDocs.length == 0 ? Float.NaN : qsr.topDocs().maxScore;
                qsr.topDocs(new TopDocsAndMaxScore(trimmed, maxScore), qsr.sortValueFormats());
            }
        }

        private static int safeMaxTrimSize(QuerySearchResult qsr) {
            long sum = (long) qsr.from() + (long) qsr.size();
            if (sum <= 0L) {
                return 0;
            }
            return sum >= Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) sum;
        }

        private void handleScoringOrProtocolError(
            QuerySearchResult qsr,
            PendingAsyncRescore pending,
            Throwable error,
            Supplier<ThreadContext.StoredContext> restorableContext
        ) {
            Throwable cause = unwrap(error);
            if (cause instanceof TaskCancelledException tce) {
                freeContextAndSendError(qsr, tce, restorableContext);
                return;
            }
            if (cause instanceof CancellationException || (task instanceof CancellableTask ct && ct.isCancelled())) {
                freeContextAndSendError(
                    qsr,
                    new TaskCancelledException("external_rescore cancelled on shard [" + pending.shardId() + "]"),
                    restorableContext
                );
                return;
            }
            if (cause instanceof RescoreValidationException rve) {
                freeContextAndSendError(qsr, new IllegalArgumentException(rve.getMessage(), rve), restorableContext);
                return;
            }
            if (pending.fallbackOnError()) {
                logger.warn(
                    "external_rescore provider [{}] degraded to first-phase scores on index [{}], shard [{}]: {}",
                    pending.provider().name(),
                    pending.indexName(),
                    pending.shardId(),
                    cause.getMessage()
                );
                trimQueryResultToFromPlusSize(qsr);
                String reason = "external_rescore provider ["
                    + pending.provider().name()
                    + "] shard ["
                    + pending.shardId()
                    + "] failed; preserved first-phase scores";
                sendQueryResultWithContext(qsr, restorableContext, reason, false);
                return;
            }
            logger.error(
                "external_rescore provider [{}] failed on index [{}], shard [{}] (fallback_on_error=false)",
                pending.provider().name(),
                pending.indexName(),
                pending.shardId(),
                cause
            );
            ElasticsearchException failure = new ElasticsearchException(
                "external_rescore provider ["
                    + pending.provider().name()
                    + "] failed on shard ["
                    + pending.shardId()
                    + "]: backend unavailable or timed out"
            );
            freeContextAndSendError(qsr, failure, restorableContext);
        }

        private void freeContextAndSendError(
            QuerySearchResult qsr,
            Exception error,
            Supplier<ThreadContext.StoredContext> restorableContext
        ) {
            try (ThreadContext.StoredContext ignored = restorableContext.get()) {
                if (ownsErrorReaderContext && qsr.getContextId() != null) {
                    service.freeAbandonedQueryContext(qsr);
                    qsr.clearContextId();
                }
                delegate.sendResponse(error);
            }
        }

        private void sendQueryResultWithContext(
            QuerySearchResult qsr,
            Supplier<ThreadContext.StoredContext> restorableContext,
            @Nullable String degradedReason,
            boolean releaseEmptiedContext
        ) {
            try (ThreadContext.StoredContext ignored = restorableContext.get()) {
                if (releaseEmptiedContext && qsr.getContextId() != null) {
                    service.freeAbandonedQueryContext(qsr);
                    qsr.clearContextId();
                }
                if (degradedReason != null) {
                    service.recordDegradationWarning(degradedReason);
                }
                delegate.sendResponse(qsr);
            }
        }

        private static Throwable unwrap(Throwable t) {
            Throwable cur = t;
            while (cur instanceof CompletionException && cur.getCause() != null) {
                cur = cur.getCause();
            }
            return cur;
        }
    }
}
