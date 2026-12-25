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
import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreService.ManagedRescoreProvider;
import org.elasticsearch.plugin.externalknn.rescore.model.MissingScorePolicy;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreRequest;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreScoreMode;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreScoreNormalization;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Per-request handoff slot stored in Elasticsearch's {@code ThreadContext} transient map to decouple
 * Stage 1 (sub-millisecond {@code doc_values} ID extraction on the ES {@code search} thread) from
 * Stage 2 (non-blocking remote gRPC RPC executed in {@link ExternalRescoreTransportInterceptor}).
 */
public final class ExternalRescoreAsyncHandoff {

    public static final String THREAD_CONTEXT_KEY = "external_rescore.async_handoff";

    public record PendingAsyncRescore(
        ManagedRescoreProvider provider,
        RescoreRequest request,
        ShardDocIdExtractor.ExtractedWindow extractedWindow,
        TopDocs originalTopDocs,
        RescoreScoreNormalization normalization,
        RescoreScoreMode scoreMode,
        float queryWeight,
        float rescoreQueryWeight,
        MissingScorePolicy missingPolicy,
        boolean fallbackOnError,
        String indexName,
        int shardId
    ) {}

    private final ExternalRescoreBuilder targetTailBuilder;
    private final AtomicReference<PendingAsyncRescore> pending = new AtomicReference<>();

    public ExternalRescoreAsyncHandoff(ExternalRescoreBuilder targetTailBuilder) {
        this.targetTailBuilder = Objects.requireNonNull(targetTailBuilder, "targetTailBuilder must not be null");
    }

    public boolean matchesTailBuilder(ExternalRescoreBuilder candidate) {
        return this.targetTailBuilder == candidate;
    }

    public boolean publish(PendingAsyncRescore work) {
        return pending.compareAndSet(null, Objects.requireNonNull(work, "work must not be null"));
    }

    @Nullable
    public PendingAsyncRescore consume() {
        return pending.getAndSet(null);
    }
}
