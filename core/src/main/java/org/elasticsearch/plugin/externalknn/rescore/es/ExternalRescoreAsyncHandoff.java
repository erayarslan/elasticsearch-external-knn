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
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.rescore.RescorerBuilder;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Per-request handoff slot stored in Elasticsearch's {@code ThreadContext} transient map to:
 * <ol>
 *   <li>Decouple Stage 1 (sub-millisecond {@code doc_values} ID extraction on the ES {@code search}
 *       thread) from Stage 2 (non-blocking remote gRPC RPC executed in
 *       {@link ExternalRescoreTransportInterceptor}) on eligible multi-shard queries.</li>
 *   <li>Safely signal a 0-hit {@code missing_score_policy: "drop"} outcome on synchronous fallback
 *       paths so ES {@code RescorePhase.execute}'s {@code scoreDocs[0].score} read never throws
 *       {@link ArrayIndexOutOfBoundsException}.</li>
 * </ol>
 */
public final class ExternalRescoreAsyncHandoff {

    public static final String THREAD_CONTEXT_KEY = "external_rescore.async_handoff";

    public record PendingAsyncRescore(
        ManagedRescoreProvider provider,
        @Nullable RescoreRequest request,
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

    private final ShardSearchRequest shardRequest;
    private final boolean asyncEligible;
    private final AtomicInteger seenRescorerInvocations = new AtomicInteger(0);
    private final AtomicReference<PendingAsyncRescore> pending = new AtomicReference<>();
    private final AtomicBoolean syncEmptyDrop = new AtomicBoolean(false);

    public ExternalRescoreAsyncHandoff(ShardSearchRequest shardRequest, boolean asyncEligible) {
        this.shardRequest = Objects.requireNonNull(shardRequest, "shardRequest must not be null");
        this.asyncEligible = asyncEligible;
    }

    /**
     * Checks against the post-rewrite {@link ShardSearchRequest#source()} whether {@code candidate}
     * is the tail {@link ExternalRescoreBuilder} eligible for Stage 2 async handoff.
     */
    public boolean matchesTailBuilder(ExternalRescoreBuilder candidate) {
        if (asyncEligible == false || candidate == null) {
            return false;
        }
        SearchSourceBuilder source = shardRequest.source();
        if (source == null) {
            return false;
        }
        @SuppressWarnings("rawtypes")
        List<RescorerBuilder> rescores = source.rescores();
        if (rescores == null || rescores.isEmpty()) {
            return false;
        }
        RescorerBuilder<?> tail = rescores.get(rescores.size() - 1);
        if (tail != candidate) {
            return false;
        }
        // Guard against a Java API caller inserting the exact same ExternalRescoreBuilder instance
        // multiple times in source.rescores(): only hand off on the final occurrence.
        int totalSameInstance = 0;
        for (RescorerBuilder<?> rb : rescores) {
            if (rb == candidate) {
                totalSameInstance++;
            }
        }
        int invocation = seenRescorerInvocations.incrementAndGet();
        return invocation == totalSameInstance;
    }

    public boolean publish(PendingAsyncRescore work) {
        return pending.compareAndSet(null, Objects.requireNonNull(work, "work must not be null"));
    }

    @Nullable
    public PendingAsyncRescore consume() {
        return pending.getAndSet(null);
    }

    public void markSyncEmptyDrop() {
        syncEmptyDrop.set(true);
    }

    public boolean isSyncEmptyDrop() {
        return syncEmptyDrop.get();
    }

    public boolean consumeSyncEmptyDrop() {
        return syncEmptyDrop.getAndSet(false);
    }
}
