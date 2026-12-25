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

import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopFieldDocs;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.lucene.grouping.TopFieldGroups;
import org.elasticsearch.plugin.externalknn.rescore.model.MissingScorePolicy;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreScoreMode;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreScoreNormalization;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreProtocolException;
import org.elasticsearch.search.rescore.Rescorer;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

/**
 * Deterministic score normalization, blending, missing-doc policy, rescored-prefix ordering,
 * {@link TopFieldDocs}/{@link FieldDoc} preservation (for {@code sort: ["_score"]}, PIT, and
 * {@code search_after}), optional {@code from + size} trimming, and explain entry capture shared
 * by both the async transport handoff path and the synchronous fallback path.
 *
 * <p>Always returns {@code TopDocs} sorted strictly descending by score so both Elasticsearch's
 * {@code RescorePhase.topDocsSortedByScore} assertion and coordinator {@code TopDocs.merge}
 * invariants hold.
 */
public final class ExternalRescoreScoring {

    private ExternalRescoreScoring() {}

    public record ExplainEntry(
        @Nullable Long docIdValue,
        float rawScore,
        float normalizedScore,
        float finalScore,
        boolean missing,
        boolean dropped,
        long engineTookUs,
        boolean outsideWindow
    ) {
        public ExplainEntry(
            @Nullable Long docIdValue,
            float rawScore,
            float normalizedScore,
            float finalScore,
            boolean missing,
            boolean dropped,
            long engineTookUs
        ) {
            this(docIdValue, rawScore, normalizedScore, finalScore, missing, dropped, engineTookUs, false);
        }
    }

    public record RescoreOutcome(
        TopDocs topDocs,
        float maxScore,
        @Nullable Map<Integer, ExplainEntry> explainByDocId
    ) {}

    /**
     * Builds an empty {@link TopDocs} preserving {@link TopFieldGroups} / {@link TopFieldDocs} type
     * and sort fields if the original top docs were collapsed or field-sorted (so
     * {@code SearchPhaseController.mergeTopDocs} never hits {@link ArrayStoreException}).
     */
    public static TopDocs emptyTopDocsPreservingType(TopDocs originalTopDocs) {
        if (originalTopDocs instanceof TopFieldGroups origTfg) {
            return new TopFieldGroups(origTfg.field, origTfg.totalHits, new FieldDoc[0], origTfg.fields, new Object[0]);
        }
        if (originalTopDocs instanceof TopFieldDocs origTfd) {
            return new TopFieldDocs(origTfd.totalHits, new FieldDoc[0], origTfd.fields);
        }
        return new TopDocs(originalTopDocs.totalHits, new ScoreDoc[0]);
    }

    public static TopDocs trimTopDocsPreservingType(TopDocs originalTopDocs, int maxTrimSize) {
        if (originalTopDocs == null
            || originalTopDocs.scoreDocs == null
            || maxTrimSize < 0
            || originalTopDocs.scoreDocs.length <= maxTrimSize) {
            return originalTopDocs;
        }
        if (maxTrimSize == 0) {
            return emptyTopDocsPreservingType(originalTopDocs);
        }
        if (originalTopDocs instanceof TopFieldGroups origTfg) {
            FieldDoc[] trimmedDocs = Arrays.copyOf((FieldDoc[]) origTfg.scoreDocs, maxTrimSize);
            Object[] trimmedGroups = origTfg.groupValues != null
                ? Arrays.copyOf(origTfg.groupValues, Math.min(origTfg.groupValues.length, maxTrimSize))
                : null;
            return new TopFieldGroups(origTfg.field, origTfg.totalHits, trimmedDocs, origTfg.fields, trimmedGroups);
        }
        if (originalTopDocs instanceof TopFieldDocs origTfd) {
            FieldDoc[] trimmedDocs = Arrays.copyOf((FieldDoc[]) origTfd.scoreDocs, maxTrimSize);
            return new TopFieldDocs(origTfd.totalHits, trimmedDocs, origTfd.fields);
        }
        ScoreDoc[] trimmedDocs = Arrays.copyOf(originalTopDocs.scoreDocs, maxTrimSize);
        return new TopDocs(originalTopDocs.totalHits, trimmedDocs);
    }

    public static RescoreOutcome apply(
        TopDocs originalTopDocs,
        ShardDocIdExtractor.ExtractedWindow extracted,
        @Nullable RescoreResponse response,
        RescoreScoreNormalization normalization,
        RescoreScoreMode scoreMode,
        float queryWeight,
        float rescoreQueryWeight,
        MissingScorePolicy missingPolicy,
        int maxTrimSize,
        boolean captureExplain
    ) {
        ScoreDoc[] origDocs = originalTopDocs.scoreDocs;
        int windowCount = extracted.windowCount();
        if (windowCount == 0) {
            float maxScore = origDocs.length == 0 ? Float.NaN : origDocs[0].score;
            return new RescoreOutcome(originalTopDocs, maxScore, captureExplain ? Map.of() : null);
        }

        boolean isFieldDocs = originalTopDocs instanceof TopFieldDocs;
        TopFieldDocs origTfd = isFieldDocs ? (TopFieldDocs) originalTopDocs : null;

        int rpcCount = extracted.ids().length;
        float[] rpcScores = null;
        boolean[] rpcMissing = new boolean[rpcCount];
        long engineTookUs = 0L;

        if (rpcCount > 0) {
            if (response == null) {
                throw new RescoreProtocolException("external_rescore backend returned null response");
            }
            rpcScores = response.scores();
            if (rpcScores.length != rpcCount) {
                throw new RescoreProtocolException(
                    "external_rescore response scores length ["
                        + rpcScores.length
                        + "] does not match request ids length ["
                        + rpcCount
                        + "]"
                );
            }
            int[] missingIndices = response.missingIndices();
            for (int idx : missingIndices) {
                if (idx < 0 || idx >= rpcCount) {
                    throw new RescoreProtocolException(
                        "external_rescore response missing_indices contains out-of-range index ["
                            + idx
                            + "] for request size ["
                            + rpcCount
                            + "]"
                    );
                }
                if (rpcMissing[idx]) {
                    throw new RescoreProtocolException(
                        "external_rescore response missing_indices contains duplicate index [" + idx + "]"
                    );
                }
                rpcMissing[idx] = true;
            }
            engineTookUs = response.engineTookUs();
        }

        boolean[] windowMissing = Arrays.copyOf(extracted.missingDocValue(), windowCount);
        float[] windowRawScores = new float[windowCount];
        Long[] windowDocIdValues = captureExplain ? new Long[windowCount] : null;
        int[] rpcToWindow = extracted.rpcToWindowIndex();
        long[] rpcIds = extracted.ids();
        for (int r = 0; r < rpcCount; r++) {
            int w = rpcToWindow[r];
            if (windowDocIdValues != null) {
                windowDocIdValues[w] = rpcIds[r];
            }
            if (rpcMissing[r] || Float.isFinite(rpcScores[r]) == false) {
                windowMissing[w] = true;
                windowRawScores[w] = 0.0f;
            } else {
                windowMissing[w] = false;
                windowRawScores[w] = rpcScores[r];
            }
        }

        boolean dropMissing = missingPolicy == MissingScorePolicy.DROP && scoreMode == RescoreScoreMode.REPLACE;
        Map<Integer, ExplainEntry> explainMap = captureExplain ? new HashMap<>(windowCount * 2) : null;

        ScoreDoc[] rescoredPrefix = isFieldDocs ? new FieldDoc[windowCount] : new ScoreDoc[windowCount];
        int keptRescored = 0;
        for (int w = 0; w < windowCount; w++) {
            ScoreDoc orig = origDocs[w];
            boolean isMissing = windowMissing[w];
            if (isMissing && dropMissing) {
                if (explainMap != null) {
                    explainMap.put(
                        orig.doc,
                        new ExplainEntry(windowDocIdValues[w], 0.0f, 0.0f, 0.0f, true, true, engineTookUs)
                    );
                }
                continue;
            }
            float raw = isMissing ? 0.0f : windowRawScores[w];
            float normalized = isMissing ? 0.0f : normalization.normalize(raw);
            float finalScore = scoreMode.combine(orig.score, normalized, queryWeight, rescoreQueryWeight);
            ScoreDoc updated = copyWithUpdatedScore(orig, finalScore, isFieldDocs);
            rescoredPrefix[keptRescored++] = updated;
            if (explainMap != null) {
                explainMap.put(
                    orig.doc,
                    new ExplainEntry(windowDocIdValues[w], raw, normalized, finalScore, isMissing, false, engineTookUs)
                );
            }
        }

        Arrays.sort(rescoredPrefix, 0, keptRescored, Rescorer.SCORE_DOC_COMPARATOR);

        int tailCount = Math.max(0, origDocs.length - windowCount);
        int totalKept = keptRescored + tailCount;
        ScoreDoc[] combined = isFieldDocs ? new FieldDoc[totalKept] : new ScoreDoc[totalKept];
        System.arraycopy(rescoredPrefix, 0, combined, 0, keptRescored);

        if (tailCount > 0) {
            if (scoreMode == RescoreScoreMode.REPLACE) {
                // Keep unrescored tail hits strictly behind the rescored prefix while maintaining
                // global descending score monotonicity for RescorePhase and TopDocs.merge.
                float ceiling = keptRescored > 0 ? rescoredPrefix[keptRescored - 1].score : Float.POSITIVE_INFINITY;
                float firstTailScore = origDocs[windowCount].score;
                boolean needRescale = keptRescored > 0 && firstTailScore > ceiling;
                double denom = (firstTailScore > 0.0f && Float.isFinite(firstTailScore)) ? (double) firstTailScore + 1.0d : 1.0d;
                float prevScore = ceiling;
                for (int t = 0; t < tailCount; t++) {
                    ScoreDoc tailDoc = origDocs[windowCount + t];
                    float score = tailDoc.score;
                    if (needRescale) {
                        if (ceiling <= 0.0f) {
                            score = 0.0f;
                        } else {
                            double scaled = ((double) Math.max(0.0f, score) / denom) * (double) ceiling;
                            score = (float) Math.min((double) prevScore, Math.max(0.0d, scaled));
                        }
                    } else if (score > prevScore) {
                        score = prevScore;
                    }
                    prevScore = score;
                    combined[keptRescored + t] = copyWithUpdatedScore(tailDoc, score, isFieldDocs);
                    if (explainMap != null) {
                        explainMap.put(
                            tailDoc.doc,
                            new ExplainEntry(null, tailDoc.score, score, score, false, false, 0L, true)
                        );
                    }
                }
            } else {
                // Match Elasticsearch QueryRescorer.combine semantics for blending modes:
                // scale unrescored tail scores by queryWeight and sort the combined list.
                for (int t = 0; t < tailCount; t++) {
                    ScoreDoc tailDoc = origDocs[windowCount + t];
                    float scaled = sanitizeScore((double) tailDoc.score * queryWeight);
                    combined[keptRescored + t] = copyWithUpdatedScore(tailDoc, scaled, isFieldDocs);
                    if (explainMap != null) {
                        explainMap.put(
                            tailDoc.doc,
                            new ExplainEntry(null, tailDoc.score, scaled, scaled, false, false, 0L, true)
                        );
                    }
                }
                Arrays.sort(combined, Rescorer.SCORE_DOC_COMPARATOR);
            }
        }

        int finalLength = (maxTrimSize >= 0) ? Math.min(totalKept, maxTrimSize) : totalKept;
        ScoreDoc[] finalDocs;
        if (finalLength == combined.length) {
            finalDocs = combined;
        } else if (isFieldDocs) {
            finalDocs = Arrays.copyOf((FieldDoc[]) combined, finalLength);
        } else {
            finalDocs = Arrays.copyOf(combined, finalLength);
        }

        float maxScore = finalDocs.length == 0 ? Float.NaN : finalDocs[0].score;
        TopDocs outTopDocs = isFieldDocs
            ? new TopFieldDocs(origTfd.totalHits, (FieldDoc[]) finalDocs, origTfd.fields)
            : new TopDocs(originalTopDocs.totalHits, finalDocs);
        return new RescoreOutcome(outTopDocs, maxScore, explainMap);
    }

    private static ScoreDoc copyWithUpdatedScore(ScoreDoc orig, float newScore, boolean isFieldDocs) {
        if (isFieldDocs && orig instanceof FieldDoc origFd) {
            Object[] clonedFields = origFd.fields != null ? origFd.fields.clone() : null;
            if (clonedFields != null && clonedFields.length > 0) {
                // Mirror ES RescorePhase.rewriteFieldDocs: sort field 0 is always _score when rescore is valid.
                clonedFields[0] = Float.valueOf(newScore);
            }
            return new FieldDoc(origFd.doc, newScore, clonedFields, origFd.shardIndex);
        }
        return new ScoreDoc(orig.doc, newScore, orig.shardIndex);
    }

    static float sanitizeScore(double value) {
        if (Double.isNaN(value) || value <= 0.0d) {
            return 0.0f;
        }
        if (value >= Float.MAX_VALUE) {
            return Float.MAX_VALUE;
        }
        return (float) value;
    }
}
