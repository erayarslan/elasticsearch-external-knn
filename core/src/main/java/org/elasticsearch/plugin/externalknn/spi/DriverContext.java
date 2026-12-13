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

package org.elasticsearch.plugin.externalknn.spi;

import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;

import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;

/**
 * Runtime execution context supplied by {@code ExternalKnnService} when instantiating a {@link KnnDriver}.
 */
public record DriverContext(
    Executor executor,
    @Nullable ThreadContext threadContext,
    @Nullable ScheduledExecutorService scheduler,
    int maxWorkerThreads,
    @Nullable Semaphore dnsPermits
) {
    public static final int DEFAULT_MAX_WORKER_THREADS = 64;

    public DriverContext {
        Objects.requireNonNull(executor, "executor must not be null");
        if (maxWorkerThreads < 1) {
            throw new IllegalArgumentException("maxWorkerThreads must be >= 1, got [" + maxWorkerThreads + "]");
        }
    }

    public DriverContext(Executor executor, @Nullable ThreadContext threadContext) {
        this(executor, threadContext, null, DEFAULT_MAX_WORKER_THREADS, null);
    }

    public DriverContext(
        Executor executor,
        @Nullable ThreadContext threadContext,
        @Nullable ScheduledExecutorService scheduler
    ) {
        this(executor, threadContext, scheduler, DEFAULT_MAX_WORKER_THREADS, null);
    }
}
