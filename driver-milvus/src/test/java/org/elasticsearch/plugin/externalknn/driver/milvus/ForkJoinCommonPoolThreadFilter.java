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

package org.elasticsearch.plugin.externalknn.driver.milvus;

import com.carrotsearch.randomizedtesting.ThreadFilter;

/**
 * Ignores JVM-global {@code ForkJoinPool.commonPool-worker-*}, {@code ForkJoinPool.commonPool-delayScheduler} (JDK 25+),
 * and {@code CompletableFutureDelayScheduler} (JDK 21) daemon threads lazily initialized inside JDK
 * {@code java.net.http} / {@code CompletableFuture} internals while preserving strict leak checks on all
 * {@code HttpClient-*-SelectorManager} and executor threads.
 */
public final class ForkJoinCommonPoolThreadFilter implements ThreadFilter {

    @Override
    public boolean reject(Thread t) {
        String name = t.getName();
        return name.startsWith("ForkJoinPool.commonPool-worker-")
            || "ForkJoinPool.commonPool-delayScheduler".equals(name)
            || "CompletableFutureDelayScheduler".equals(name);
    }
}
