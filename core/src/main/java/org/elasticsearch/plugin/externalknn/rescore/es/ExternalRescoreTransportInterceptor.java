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

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.search.SearchTransportService;
import org.elasticsearch.common.lucene.search.TopDocsAndMaxScore;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreService;
import org.elasticsearch.plugin.externalknn.rescore.es.ExternalRescoreAsyncHandoff.PendingAsyncRescore;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreValidationException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.query.QuerySearchRequest;
import org.elasticsearch.search.query.QuerySearchResult;
import org.elasticsearch.search.rescore.RescorerBuilder;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportInterceptor;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportResponse;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * {@link TransportInterceptor} implementing the two-stage async shard rescore handoff for
 * {@code indices:data/read/search[phase/query]} and {@code indices:data/read/search[phase/query/id]}.
 *
 * <p>On eligible multi-shard searches, the ES {@code search} thread only executes Stage 1
 * (sub-millisecond {@code long} {@code doc_values} extraction) and immediately returns its
 * {@link QuerySearchResult}, releasing the {@code search} thread back to the pool. Stage 2 retains
 * {@code qsr.incRef()}, runs the remote gRPC rescore RPC asynchronously on the NIO event loop,
 * applies scoring + {@code from + size} trimming off the selector thread, propagates degradation
 * response headers, sends {@code qsr} to the delegate channel, and releases {@code qsr.decRef()} in
 * {@code finally} — matching Elasticsearch's {@code ActionRunnable.supplyAndDecRef} contract exactly.
 */
public final class ExternalRescoreTransportInterceptor implements TransportInterceptor {

    private static final Logger logger = LogManager.getLogger(ExternalRescoreTransportInterceptor.class);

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
            ExternalRescoreService service = serviceSupplier.get();
            ExternalRescoreBuilder tailBuilder = service != null ? findEligibleTailBuilder(request, isQueryIdAction) : null;
            if (tailBuilder == null) {
                actualHandler.messageReceived(request, channel, task);
                return;
            }
            ExternalRescoreAsyncHandoff handoff = new ExternalRescoreAsyncHandoff(tailBuilder);
            TransportChannel wrappedChannel = new AsyncRescoreTransportChannel(
                channel,
                task,
                service,
                threadContext,
                handoff,
                isQueryIdAction == false
            );
            try (ThreadContext.StoredContext ignored = threadContext.newStoredContextPreservingResponseHeaders()) {
                threadContext.putTransient(ExternalRescoreAsyncHandoff.THREAD_CONTEXT_KEY, handoff);
                actualHandler.messageReceived(request, wrappedChannel, task);
            }
        };
    }

    @Nullable
    static ExternalRescoreBuilder findEligibleTailBuilder(TransportRequest request, boolean isQueryIdAction) {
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
        // On single-shard QUERY_ACTION_NAME, ES fuses FetchPhase inside executeQueryPhase and returns
        // QueryFetchSearchResult, which requires synchronous rescoring before fetch runs.
        if (isQueryIdAction == false && shardReq.numberOfShards() <= 1) {
            return null;
        }
        SearchSourceBuilder source = shardReq.source();
        if (source == null) {
            return null;
        }
        if (Boolean.TRUE.equals(source.explain()) || source.collapse() != null || source.profile()) {
            return null;
        }
        @SuppressWarnings("rawtypes")
        List<RescorerBuilder> rescores = source.rescores();
        if (rescores == null || rescores.isEmpty()) {
            return null;
        }
        RescorerBuilder<?> last = rescores.get(rescores.size() - 1);
        if (last instanceof ExternalRescoreBuilder tailExternal) {
            return tailExternal;
        }
        return null;
    }

    private static final class AsyncRescoreTransportChannel implements TransportChannel {
        private final TransportChannel delegate;
        private final Task task;
        private final ExternalRescoreService service;
        private final ThreadContext threadContext;
        private final ExternalRescoreAsyncHandoff handoff;
        private final boolean ownsShardReaderContext;
        private final AtomicBoolean responded = new AtomicBoolean(false);

        AsyncRescoreTransportChannel(
            TransportChannel delegate,
            Task task,
            ExternalRescoreService service,
            ThreadContext threadContext,
            ExternalRescoreAsyncHandoff handoff,
            boolean ownsShardReaderContext
        ) {
            this.delegate = delegate;
            this.task = task;
            this.service = service;
            this.threadContext = threadContext;
            this.handoff = handoff;
            this.ownsShardReaderContext = ownsShardReaderContext;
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
            PendingAsyncRescore pending = handoff.consume();
            if (pending == null || !(response instanceof QuerySearchResult qsr)) {
                if (responded.compareAndSet(false, true)) {
                    delegate.sendResponse(response);
                }
                return;
            }

            if (task instanceof CancellableTask ct && ct.isCancelled()) {
                if (responded.compareAndSet(false, true)) {
                    freeContextIfOwned(qsr);
                    delegate.sendResponse(new TaskCancelledException("Search shard task cancelled before external_rescore RPC"));
                }
                return;
            }

            // Retain QuerySearchResult BEFORE returning so SearchService's ActionRunnable.supplyAndDecRef
            // does not free aggregations / BigArrays while the async gRPC RPC is in flight.
            qsr.incRef();

            Supplier<ThreadContext.StoredContext> restorableContext = threadContext.newRestorableContext(true);

            CompletableFuture<RescoreResponse> rpcFuture;
            try {
                rpcFuture = service.rescoreAsync(pending.provider(), pending.request());
            } catch (Throwable t) {
                finishWithFailure(qsr, pending, t, restorableContext);
                return;
            }

            if (task instanceof CancellableTask ct) {
                ct.addListener(() -> rpcFuture.cancel(true));
                if (ct.isCancelled()) {
                    rpcFuture.cancel(true);
                }
            }

            // If the driver guarantees completion on a worker pool (off its NIO selector thread),
            // attach whenComplete directly to avoid a redundant second executor hop to GENERIC.
            if (pending.provider().driver().completesOnWorkerThread()) {
                rpcFuture.whenComplete((rescoreResponse, error) -> {
                    if (error != null) {
                        finishWithFailure(qsr, pending, unwrap(error), restorableContext);
                    } else {
                        finishWithSuccess(qsr, pending, rescoreResponse, restorableContext);
                    }
                });
            } else {
                rpcFuture.whenCompleteAsync((rescoreResponse, error) -> {
                    if (error != null) {
                        finishWithFailure(qsr, pending, unwrap(error), restorableContext);
                    } else {
                        finishWithSuccess(qsr, pending, rescoreResponse, restorableContext);
                    }
                }, service.completionExecutor());
            }
        }

        @Override
        public void sendResponse(Exception exception) {
            handoff.consume();
            if (responded.compareAndSet(false, true)) {
                delegate.sendResponse(exception);
            }
        }

        private void finishWithSuccess(
            QuerySearchResult qsr,
            PendingAsyncRescore pending,
            RescoreResponse response,
            Supplier<ThreadContext.StoredContext> restorableContext
        ) {
            if (responded.compareAndSet(false, true) == false) {
                qsr.decRef();
                return;
            }
            try {
                if (task instanceof CancellableTask ct && ct.isCancelled()) {
                    freeContextIfOwned(qsr);
                    delegate.sendResponse(new TaskCancelledException("Search shard task cancelled during external_rescore"));
                    return;
                }
                int maxTrimSize = Math.max(0, qsr.from() + qsr.size());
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
                qsr.topDocs(new TopDocsAndMaxScore(outcome.topDocs(), outcome.maxScore()), qsr.sortValueFormats());
                String degradedReason = null;
                if (response != null && response.partial()) {
                    String warn = response.warning() != null ? response.warning() : "partial rescore coverage";
                    degradedReason = "external_rescore provider ["
                        + pending.provider().name()
                        + "] shard ["
                        + pending.shardId()
                        + "] partial response: "
                        + warn;
                }
                sendQueryResultWithContext(qsr, restorableContext, degradedReason);
            } catch (Throwable t) {
                handleScoringOrProtocolError(qsr, pending, t, restorableContext);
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
                qsr.decRef();
                return;
            }
            try {
                handleScoringOrProtocolError(qsr, pending, error, restorableContext);
            } finally {
                qsr.decRef();
            }
        }

        private void handleScoringOrProtocolError(
            QuerySearchResult qsr,
            PendingAsyncRescore pending,
            Throwable error,
            Supplier<ThreadContext.StoredContext> restorableContext
        ) {
            Throwable cause = unwrap(error);
            if (cause instanceof TaskCancelledException tce) {
                freeContextIfOwned(qsr);
                delegate.sendResponse(tce);
                return;
            }
            if (cause instanceof CancellationException || (task instanceof CancellableTask ct && ct.isCancelled())) {
                freeContextIfOwned(qsr);
                delegate.sendResponse(new TaskCancelledException("external_rescore cancelled on shard [" + pending.shardId() + "]"));
                return;
            }
            if (cause instanceof RescoreValidationException rve) {
                freeContextIfOwned(qsr);
                delegate.sendResponse(new IllegalArgumentException(rve.getMessage(), rve));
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
                String reason = "external_rescore provider ["
                    + pending.provider().name()
                    + "] shard ["
                    + pending.shardId()
                    + "] failed; preserved first-phase scores";
                sendQueryResultWithContext(qsr, restorableContext, reason);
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
            ) {
                @Override
                public RestStatus status() {
                    return RestStatus.INTERNAL_SERVER_ERROR;
                }
            };
            freeContextIfOwned(qsr);
            delegate.sendResponse(failure);
        }

        private void freeContextIfOwned(QuerySearchResult qsr) {
            if (ownsShardReaderContext && qsr.hasSearchContext()) {
                service.freeAbandonedQueryContext(qsr);
            }
        }

        private void sendQueryResultWithContext(
            QuerySearchResult qsr,
            Supplier<ThreadContext.StoredContext> restorableContext,
            @Nullable String degradedReason
        ) {
            try (ThreadContext.StoredContext ignored = restorableContext.get()) {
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
