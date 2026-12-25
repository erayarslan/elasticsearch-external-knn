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

import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopFieldDocs;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.lucene.grouping.TopFieldGroups;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreService;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreService.ManagedRescoreProvider;
import org.elasticsearch.plugin.externalknn.rescore.es.ExternalRescoreAsyncHandoff.PendingAsyncRescore;
import org.elasticsearch.plugin.externalknn.rescore.es.ExternalRescoreScoring.ExplainEntry;
import org.elasticsearch.plugin.externalknn.rescore.model.MissingScorePolicy;
import org.elasticsearch.plugin.externalknn.rescore.model.ParamValue;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreRequest;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreScoreMode;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreScoreNormalization;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreValidationException;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.search.rescore.RescoreContext;
import org.elasticsearch.search.rescore.Rescorer;
import org.elasticsearch.tasks.TaskCancelledException;

import java.io.IOException;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;

/**
 * Shard-local {@link Rescorer} that extracts candidate {@code long} IDs from Lucene {@code doc_values}
 * and either hands the remote gRPC call off to {@link ExternalRescoreTransportInterceptor} (releasing
 * the ES {@code search} thread immediately on multi-shard searches) or executes the search-pool-capped
 * synchronous fallback for 1-shard / {@code collapse} / {@code explain} / {@code profile} / chained searches.
 */
public final class ExternalRescorer implements Rescorer {

    private static final Logger logger = LogManager.getLogger(ExternalRescorer.class);
    public static final ExternalRescorer INSTANCE = new ExternalRescorer();

    private ExternalRescorer() {}

    public static final class ExternalRescoreContext extends RescoreContext {
        private final ExternalRescoreBuilder sourceBuilder;
        private final ExternalRescoreService service;
        private final ManagedRescoreProvider provider;
        private final String idField;
        @Nullable
        private final float[] queryVector;
        private final boolean includeScores;
        private final Map<String, ParamValue> params;
        private final RescoreScoreNormalization normalization;
        private final RescoreScoreMode scoreMode;
        private final float queryWeight;
        private final float rescoreQueryWeight;
        private final MissingScorePolicy missingPolicy;
        private final boolean fallbackOnError;
        private final String indexName;
        private final int shardId;
        @Nullable
        private final Object preparedDriverContext;
        @Nullable
        private volatile Map<Integer, ExplainEntry> explainCache;
        private volatile boolean degradedOnFallback;

        public ExternalRescoreContext(
            int windowSize,
            ExternalRescoreBuilder sourceBuilder,
            ExternalRescoreService service,
            ManagedRescoreProvider provider,
            String idField,
            @Nullable float[] queryVector,
            boolean includeScores,
            Map<String, ParamValue> params,
            RescoreScoreNormalization normalization,
            RescoreScoreMode scoreMode,
            float queryWeight,
            float rescoreQueryWeight,
            MissingScorePolicy missingPolicy,
            boolean fallbackOnError,
            String indexName,
            int shardId,
            @Nullable Object preparedDriverContext
        ) {
            super(windowSize, INSTANCE);
            this.sourceBuilder = Objects.requireNonNull(sourceBuilder, "sourceBuilder must not be null");
            this.service = Objects.requireNonNull(service, "service must not be null");
            this.provider = Objects.requireNonNull(provider, "provider must not be null");
            this.idField = Objects.requireNonNull(idField, "idField must not be null");
            this.queryVector = queryVector;
            this.includeScores = includeScores;
            this.params = params;
            this.normalization = normalization;
            this.scoreMode = scoreMode;
            this.queryWeight = queryWeight;
            this.rescoreQueryWeight = rescoreQueryWeight;
            this.missingPolicy = missingPolicy;
            this.fallbackOnError = fallbackOnError;
            this.indexName = indexName;
            this.shardId = shardId;
            this.preparedDriverContext = preparedDriverContext;
        }

        ExternalRescoreBuilder sourceBuilder() {
            return sourceBuilder;
        }

        ExternalRescoreService service() {
            return service;
        }

        ManagedRescoreProvider provider() {
            return provider;
        }

        String idField() {
            return idField;
        }

        @Nullable
        float[] queryVector() {
            return queryVector;
        }

        boolean includeScores() {
            return includeScores;
        }

        Map<String, ParamValue> params() {
            return params;
        }

        RescoreScoreNormalization normalization() {
            return normalization;
        }

        RescoreScoreMode scoreMode() {
            return scoreMode;
        }

        float queryWeight() {
            return queryWeight;
        }

        float rescoreQueryWeight() {
            return rescoreQueryWeight;
        }

        MissingScorePolicy missingPolicy() {
            return missingPolicy;
        }

        boolean fallbackOnError() {
            return fallbackOnError;
        }

        String indexName() {
            return indexName;
        }

        int shardId() {
            return shardId;
        }

        @Nullable
        Object preparedDriverContext() {
            return preparedDriverContext;
        }

        void setExplainCache(@Nullable Map<Integer, ExplainEntry> cache) {
            this.explainCache = cache;
        }

        @Nullable
        ExplainEntry getExplainEntry(int docId) {
            Map<Integer, ExplainEntry> cache = this.explainCache;
            return cache != null ? cache.get(docId) : null;
        }

        void markDegradedOnFallback() {
            this.degradedOnFallback = true;
        }

        boolean isDegradedOnFallback() {
            return this.degradedOnFallback;
        }
    }

    @Override
    public TopDocs rescore(TopDocs topDocs, IndexSearcher searcher, RescoreContext rescoreContext) throws IOException {
        ExternalRescoreContext ctx = (ExternalRescoreContext) rescoreContext;
        if (topDocs == null || topDocs.scoreDocs == null || topDocs.scoreDocs.length == 0) {
            return topDocs;
        }
        ThreadContext tc = ctx.service().threadContext();
        ExternalRescoreAsyncHandoff handoff = null;
        if (tc != null && tc.getTransient(ExternalRescoreAsyncHandoff.THREAD_CONTEXT_KEY) instanceof ExternalRescoreAsyncHandoff h) {
            handoff = h;
        }
        if (handoff != null && handoff.isSyncEmptyDrop()) {
            // An upstream rescorer already dropped 100% of shard hits via sync empty-drop;
            // keep the 1-doc RescorePhase placeholder intact without issuing an RPC or publishing async work.
            return topDocs;
        }
        int windowSize = Math.min(ctx.getWindowSize(), topDocs.scoreDocs.length);
        if (windowSize <= 0) {
            return topDocs;
        }

        // Record which doc IDs fell within the rescore window so FetchPhase explain() never
        // erroneously rescores unrescored tail documents when size > window_size.
        Set<Integer> rescoredDocIds = new HashSet<>(Math.max(16, windowSize * 2));
        for (int i = 0; i < windowSize; i++) {
            rescoredDocIds.add(topDocs.scoreDocs[i].doc);
        }
        ctx.setRescoredDocs(rescoredDocIds);

        ShardDocIdExtractor.ExtractedWindow extracted = ShardDocIdExtractor.extract(
            topDocs,
            windowSize,
            searcher,
            ctx.idField(),
            ctx.includeScores(),
            ctx::checkCancellation
        );

        RescoreRequest request = extracted.hasAnyIds()
            ? new RescoreRequest(
                ctx.queryVector(),
                extracted.ids(),
                extracted.docScores(),
                ctx.params(),
                ctx.indexName(),
                ctx.shardId(),
                ctx.preparedDriverContext()
            )
            : null;

        // Stage 1 async handoff: if TransportInterceptor installed an eligible handoff slot for this
        // tail rescorer, publish the extracted window (including hasAnyIds == false so 0-hit DROP
        // runs safely after RescorePhase.execute) and release the ES search thread immediately!
        if (handoff != null && handoff.matchesTailBuilder(ctx.sourceBuilder())) {
            PendingAsyncRescore work = new PendingAsyncRescore(
                ctx.provider(),
                request,
                extracted,
                topDocs,
                ctx.normalization(),
                ctx.scoreMode(),
                ctx.queryWeight(),
                ctx.rescoreQueryWeight(),
                ctx.missingPolicy(),
                ctx.fallbackOnError(),
                ctx.indexName(),
                ctx.shardId()
            );
            if (handoff.publish(work)) {
                return topDocs;
            }
        }

        // Synchronous path when no doc in the window has an id_field value: apply missing policy locally with 0 RPCs.
        if (extracted.hasAnyIds() == false) {
            ExternalRescoreScoring.RescoreOutcome outcome = ExternalRescoreScoring.apply(
                topDocs,
                extracted,
                null,
                ctx.normalization(),
                ctx.scoreMode(),
                ctx.queryWeight(),
                ctx.rescoreQueryWeight(),
                ctx.missingPolicy(),
                -1,
                true
            );
            ctx.setExplainCache(outcome.explainByDocId());
            return guardEmptySyncResult(topDocs, outcome.topDocs(), handoff);
        }

        // Synchronous fallback path (1-shard query+fetch, collapse, explain, profile, non-tail chained rescore)
        final RescoreResponse response;
        try {
            response = ctx.service().rescoreBlocking(ctx.provider(), request, ctx::checkCancellation);
        } catch (TaskCancelledException | ContextIndexSearcher.TimeExceededException ex) {
            throw ex;
        } catch (CancellationException ce) {
            throw new TaskCancelledException("external_rescore cancelled on shard [" + ctx.shardId() + "]");
        } catch (RescoreValidationException rve) {
            throw new IllegalArgumentException(rve.getMessage(), rve);
        } catch (Exception ex) {
            if (ctx.fallbackOnError()) {
                ctx.markDegradedOnFallback();
                logger.warn(
                    "external_rescore provider [{}] degraded to first-phase scores on index [{}], shard [{}]: {}",
                    ctx.provider().name(),
                    ctx.indexName(),
                    ctx.shardId(),
                    ex.getMessage()
                );
                ctx.service().recordDegradationWarning(
                    "external_rescore provider ["
                        + ctx.provider().name()
                        + "] shard ["
                        + ctx.shardId()
                        + "] failed; preserved first-phase scores"
                );
                return topDocs;
            }
            logger.error(
                "external_rescore provider [{}] failed on index [{}], shard [{}] (fallback_on_error=false)",
                ctx.provider().name(),
                ctx.indexName(),
                ctx.shardId(),
                ex
            );
            throw new ElasticsearchException(
                "external_rescore provider ["
                    + ctx.provider().name()
                    + "] failed on shard ["
                    + ctx.shardId()
                    + "]: backend unavailable or timed out"
            );
        }

        if (response != null && response.partial()) {
            String warn = response.warning() != null ? response.warning() : "partial rescore coverage";
            ctx.service().recordDegradationWarning(
                "external_rescore provider [" + ctx.provider().name() + "] shard [" + ctx.shardId() + "] partial response: " + warn
            );
        }

        try {
            ExternalRescoreScoring.RescoreOutcome outcome = ExternalRescoreScoring.apply(
                topDocs,
                extracted,
                response,
                ctx.normalization(),
                ctx.scoreMode(),
                ctx.queryWeight(),
                ctx.rescoreQueryWeight(),
                ctx.missingPolicy(),
                -1,
                true
            );
            ctx.setExplainCache(outcome.explainByDocId());
            return guardEmptySyncResult(topDocs, outcome.topDocs(), handoff);
        } catch (RuntimeException ex) {
            if (ctx.fallbackOnError()) {
                ctx.markDegradedOnFallback();
                logger.warn(
                    "external_rescore provider [{}] invalid response on index [{}], shard [{}]; preserving first-phase scores: {}",
                    ctx.provider().name(),
                    ctx.indexName(),
                    ctx.shardId(),
                    ex.getMessage()
                );
                ctx.service().recordDegradationWarning(
                    "external_rescore provider ["
                        + ctx.provider().name()
                        + "] shard ["
                        + ctx.shardId()
                        + "] invalid response; preserved first-phase scores"
                );
                return topDocs;
            }
            throw ex;
        }
    }

    /**
     * ES 9.2.1 {@code RescorePhase.execute} unconditionally accesses {@code topDocs.scoreDocs[0].score}
     * after running rescorers. When {@code missing_score_policy: "drop"} eliminates 100% of hits on
     * a synchronous path, return a 1-element placeholder to {@code RescorePhase} and signal
     * {@link ExternalRescoreTransportInterceptor} to strip it cleanly before returning the shard response.
     */
    private static TopDocs guardEmptySyncResult(
        TopDocs originalTopDocs,
        TopDocs rescoredTopDocs,
        @Nullable ExternalRescoreAsyncHandoff handoff
    ) {
        if (rescoredTopDocs.scoreDocs.length > 0 || originalTopDocs.scoreDocs.length == 0) {
            return rescoredTopDocs;
        }
        // Only emit a 1-doc RescorePhase placeholder when ExternalRescoreTransportInterceptor installed
        // a handoff channel guaranteed to strip it before returning hits to the coordinator.
        if (handoff == null) {
            return rescoredTopDocs;
        }
        handoff.markSyncEmptyDrop();
        ScoreDoc origFirst = originalTopDocs.scoreDocs[0];
        if (originalTopDocs instanceof TopFieldGroups origTfg && origFirst instanceof FieldDoc origFd) {
            Object[] clonedFields = origFd.fields != null ? origFd.fields.clone() : null;
            if (clonedFields != null && clonedFields.length > 0) {
                clonedFields[0] = Float.valueOf(0.0f);
            }
            FieldDoc placeholder = new FieldDoc(origFd.doc, 0.0f, clonedFields, origFd.shardIndex);
            Object[] groupVals = (origTfg.groupValues != null && origTfg.groupValues.length > 0)
                ? new Object[] { origTfg.groupValues[0] }
                : new Object[0];
            return new TopFieldGroups(origTfg.field, origTfg.totalHits, new FieldDoc[] { placeholder }, origTfg.fields, groupVals);
        }
        if (originalTopDocs instanceof TopFieldDocs origTfd && origFirst instanceof FieldDoc origFd) {
            Object[] clonedFields = origFd.fields != null ? origFd.fields.clone() : null;
            if (clonedFields != null && clonedFields.length > 0) {
                clonedFields[0] = Float.valueOf(0.0f);
            }
            FieldDoc placeholder = new FieldDoc(origFd.doc, 0.0f, clonedFields, origFd.shardIndex);
            return new TopFieldDocs(origTfd.totalHits, new FieldDoc[] { placeholder }, origTfd.fields);
        }
        ScoreDoc placeholder = new ScoreDoc(origFirst.doc, 0.0f, origFirst.shardIndex);
        return new TopDocs(originalTopDocs.totalHits, new ScoreDoc[] { placeholder });
    }

    @Override
    public Explanation explain(int topLevelDocID, IndexSearcher searcher, RescoreContext rescoreContext, Explanation sourceExplanation)
        throws IOException {
        if (sourceExplanation == null || sourceExplanation.isMatch() == false) {
            return Explanation.noMatch("external_rescore: first-phase query did not match");
        }
        ExternalRescoreContext ctx = (ExternalRescoreContext) rescoreContext;
        float origScore = sourceExplanation.getValue().floatValue();

        // If 1-shard sync fallback degraded on error, preserve first-phase score without firing extra RPCs.
        if (ctx.isDegradedOnFallback()) {
            return Explanation.match(
                origScore,
                "external_rescore fallback (provider [" + ctx.provider().name() + "] error; preserved first-phase score)",
                sourceExplanation
            );
        }

        ExplainEntry cached = ctx.getExplainEntry(topLevelDocID);
        if (cached != null) {
            return buildExplanation(ctx, sourceExplanation, cached);
        }

        // If the query phase recorded the rescored window and this doc fell in the unrescored tail
        // (size > window_size), explain the unrescored tail score without issuing an external RPC.
        if (ctx.getRescoredDocs() != null && ctx.isRescored(topLevelDocID) == false) {
            if (ctx.scoreMode() == RescoreScoreMode.REPLACE) {
                return Explanation.match(
                    origScore,
                    "external_rescore: document outside rescore window (tail hit)",
                    sourceExplanation
                );
            }
            float scaled = ExternalRescoreScoring.sanitizeScore((double) origScore * ctx.queryWeight());
            return Explanation.match(
                scaled,
                "external_rescore: document outside rescore window (scaled by query_weight=" + ctx.queryWeight() + ")",
                sourceExplanation
            );
        }

        // Multi-shard FetchPhase (separate SearchContext) or standalone /_explain/<id>:
        // extract single doc's long doc_values and run a 1-doc RPC.
        Long idVal = ShardDocIdExtractor.extractSingleDocId(topLevelDocID, searcher, ctx.idField());
        if (idVal == null) {
            boolean dropped = ctx.missingPolicy() == MissingScorePolicy.DROP && ctx.scoreMode() == RescoreScoreMode.REPLACE;
            float finalScore = ctx.scoreMode().combine(origScore, 0.0f, ctx.queryWeight(), ctx.rescoreQueryWeight());
            ExplainEntry missingEntry = new ExplainEntry(null, 0.0f, 0.0f, finalScore, true, dropped, 0L);
            return buildExplanation(ctx, sourceExplanation, missingEntry);
        }

        RescoreRequest singleReq = new RescoreRequest(
            ctx.queryVector(),
            new long[] { idVal },
            ctx.includeScores() ? new float[] { origScore } : null,
            ctx.params(),
            ctx.indexName(),
            ctx.shardId(),
            ctx.preparedDriverContext()
        );
        try {
            RescoreResponse resp = ctx.service().rescoreBlocking(ctx.provider(), singleReq, ctx::checkCancellation);
            if (resp == null || resp.scores().length != 1) {
                return Explanation.match(origScore, "external_rescore fallback (invalid backend response)", sourceExplanation);
            }
            boolean isMissing = resp.missingIndices().length > 0 || Float.isFinite(resp.scores()[0]) == false;
            boolean dropped = isMissing && ctx.missingPolicy() == MissingScorePolicy.DROP && ctx.scoreMode() == RescoreScoreMode.REPLACE;
            float raw = isMissing ? 0.0f : resp.scores()[0];
            float normalized = isMissing ? 0.0f : ctx.normalization().normalize(raw);
            float finalScore = ctx.scoreMode().combine(origScore, normalized, ctx.queryWeight(), ctx.rescoreQueryWeight());
            ExplainEntry entry = new ExplainEntry(idVal, raw, normalized, finalScore, isMissing, dropped, resp.engineTookUs());
            return buildExplanation(ctx, sourceExplanation, entry);
        } catch (TaskCancelledException | ContextIndexSearcher.TimeExceededException ex) {
            throw ex;
        } catch (CancellationException ce) {
            throw new TaskCancelledException("external_rescore explain cancelled on shard [" + ctx.shardId() + "]");
        } catch (RescoreValidationException rve) {
            throw new IllegalArgumentException(rve.getMessage(), rve);
        } catch (Exception ex) {
            if (ctx.fallbackOnError()) {
                return Explanation.match(
                    origScore,
                    "external_rescore fallback (provider [" + ctx.provider().name() + "] error; preserved first-phase score)",
                    sourceExplanation
                );
            }
            throw new IOException("external_rescore explain failed for provider [" + ctx.provider().name() + "]", ex);
        }
    }

    private static Explanation buildExplanation(ExternalRescoreContext ctx, Explanation sourceExplanation, ExplainEntry entry) {
        if (entry.outsideWindow()) {
            String desc = ctx.scoreMode() == RescoreScoreMode.REPLACE
                ? "external_rescore: document outside rescore window (rescaled behind rescore window)"
                : "external_rescore: document outside rescore window (scaled by query_weight=" + ctx.queryWeight() + ")";
            return Explanation.match(entry.finalScore(), desc, sourceExplanation);
        }
        if (entry.dropped()) {
            return Explanation.noMatch(
                "external_rescore dropped missing doc (provider=" + ctx.provider().name() + ", id_field=" + ctx.idField() + ")"
            );
        }
        String desc = "external_rescore(provider="
            + ctx.provider().name()
            + ", id_field="
            + ctx.idField()
            + ", id="
            + (entry.docIdValue() != null ? entry.docIdValue() : "missing")
            + ", mode="
            + ctx.scoreMode().getValue()
            + ", norm="
            + ctx.normalization().getValue()
            + ")";
        Explanation extDetail = entry.missing()
            ? Explanation.match(0.0f, "missing in external rescore engine (missing_score_policy=zero)")
            : Explanation.match(
                entry.normalizedScore(),
                "normalized(" + ctx.normalization().getValue() + ", raw=" + entry.rawScore() + ", took_us=" + entry.engineTookUs() + ")"
            );
        return Explanation.match(entry.finalScore(), desc, sourceExplanation, extDetail);
    }
}
