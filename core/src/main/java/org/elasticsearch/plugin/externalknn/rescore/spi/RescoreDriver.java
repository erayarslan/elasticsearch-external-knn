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

package org.elasticsearch.plugin.externalknn.rescore.spi;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugin.externalknn.rescore.model.ParamValue;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreRequest;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Pluggable transport/protocol driver SPI for shard-local {@code external_rescore}.
 */
public interface RescoreDriver extends AutoCloseable {

    String type();

    String providerName();

    long timeoutNanos();

    int maxConcurrentRequests();

    /**
     * Validates query parameters at coordinator rewrite time before shipping to shards.
     */
    default void validateRequest(@Nullable float[] queryVector, Map<String, ParamValue> params) {}

    /**
     * Optional hook to pre-encode immutable query-level fields (such as {@code query_vector} and
     * {@code params}) once per search query on a node and reuse them across all local shards.
     */
    @Nullable
    default Object prepareQueryContext(@Nullable float[] queryVector, Map<String, ParamValue> params) {
        return null;
    }

    /**
     * Returns {@code true} when {@link #rescoreAsync(RescoreRequest)} always completes its returned
     * {@link CompletableFuture} off any network/selector I/O thread, allowing the transport
     * interceptor to attach {@code whenComplete} directly without a redundant executor hop.
     */
    default boolean completesOnWorkerThread() {
        return false;
    }

    /**
     * Asynchronously rescores a shard window. Cancelling the returned future must cancel the
     * underlying in-flight RPC (e.g., HTTP/2 {@code RST_STREAM}) and release concurrency permits.
     */
    CompletableFuture<RescoreResponse> rescoreAsync(RescoreRequest request);

    void updateDynamicSettings(Settings providerSettings);

    void reloadCredentials(Settings secureSettings);

    @Override
    void close();
}
