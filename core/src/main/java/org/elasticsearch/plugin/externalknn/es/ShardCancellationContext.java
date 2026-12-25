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

package org.elasticsearch.plugin.externalknn.es;

import org.apache.lucene.search.IndexSearcher;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;

/**
 * Lightweight per-shard request cancellation and timeout context propagated via {@link ThreadContext}
 * transient from {@code ExternalRescoreTransportInterceptor} to shard-local {@code external_knn}
 * execution and Stage-2 async {@code external_rescore} continuations.
 */
public final class ShardCancellationContext {

    public static final String THREAD_CONTEXT_KEY = "external_knn.shard_cancellation_context";

    @Nullable
    private final CancellableTask task;
    private final boolean hasDeadline;
    private final long deadlineNanos;

    public ShardCancellationContext(@Nullable CancellableTask task, boolean hasDeadline, long deadlineNanos) {
        this.task = task;
        this.hasDeadline = hasDeadline;
        this.deadlineNanos = deadlineNanos;
    }

    @Nullable
    public static ShardCancellationContext fromShardRequest(ShardSearchRequest shardReq, @Nullable Task task) {
        return fromShardRequest(shardReq, task, null);
    }

    @Nullable
    public static ShardCancellationContext fromShardRequest(
        ShardSearchRequest shardReq,
        @Nullable Task task,
        @Nullable TimeValue defaultSearchTimeout
    ) {
        CancellableTask cancellableTask = task instanceof CancellableTask ct ? ct : null;
        boolean hasDeadline = false;
        long deadlineNanos = 0L;
        if (shardReq.scroll() == null) {
            TimeValue reqTimeout = shardReq.source() != null ? shardReq.source().timeout() : null;
            TimeValue effectiveTimeout = reqTimeout != null ? reqTimeout : defaultSearchTimeout;
            if (effectiveTimeout != null
                && SearchService.NO_TIMEOUT.equals(effectiveTimeout) == false
                && effectiveTimeout.nanos() >= 0L) {
                hasDeadline = true;
                deadlineNanos = System.nanoTime() + effectiveTimeout.nanos();
            }
        }
        if (cancellableTask == null && hasDeadline == false) {
            return null;
        }
        return new ShardCancellationContext(cancellableTask, hasDeadline, deadlineNanos);
    }

    @Nullable
    public static ShardCancellationContext fromThreadContext(@Nullable ThreadContext tc) {
        if (tc == null) {
            return null;
        }
        Object val = tc.getTransient(THREAD_CONTEXT_KEY);
        return val instanceof ShardCancellationContext ctx ? ctx : null;
    }

    public boolean hasDeadline() {
        return hasDeadline;
    }

    public boolean isCancelled() {
        return task != null && task.isCancelled();
    }

    public boolean isTimedOut() {
        return hasDeadline && (System.nanoTime() - deadlineNanos) >= 0L;
    }

    public long remainingTimeoutNanos() {
        if (hasDeadline == false) {
            return Long.MAX_VALUE;
        }
        long rem = deadlineNanos - System.nanoTime();
        return Math.max(0L, rem);
    }

    public void addCancelListener(Runnable onCancel) {
        if (task == null) {
            return;
        }
        task.addListener(onCancel::run);
        if (task.isCancelled()) {
            onCancel.run();
        }
    }

    public void checkCancelledOrTimedOut(@Nullable IndexSearcher searcher) {
        if (task != null) {
            task.ensureNotCancelled();
        }
        if (isTimedOut()) {
            if (searcher instanceof ContextIndexSearcher cis) {
                cis.throwTimeExceededException();
            }
        }
        if (searcher instanceof ContextIndexSearcher cis && cis.timeExceeded()) {
            cis.throwTimeExceededException();
        }
    }

    public TaskCancelledException newCancelledException(String fallbackMessage) {
        if (task != null && task.getReasonCancelled() != null && task.getReasonCancelled().isEmpty() == false) {
            return new TaskCancelledException(fallbackMessage + ": " + task.getReasonCancelled());
        }
        return new TaskCancelledException(fallbackMessage);
    }
}
