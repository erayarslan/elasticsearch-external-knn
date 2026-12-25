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

import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.elasticsearch.plugin.externalknn.rescore.model.MissingScorePolicy;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreScoreMode;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreScoreNormalization;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreProtocolException;
import org.elasticsearch.test.ESTestCase;

/**
 * Unit tests for {@link ExternalRescoreScoring} covering score normalization, blending modes,
 * missing-doc policies, tail monotonicity, {@code from + size} trimming, and protocol validation.
 */
public class ExternalRescoreScoringTests extends ESTestCase {

    public void testCosineNormalizationAndTailMonotonicityInReplaceMode() {
        ScoreDoc[] orig = new ScoreDoc[] {
            new ScoreDoc(0, 12.0f),
            new ScoreDoc(1, 10.0f),
            new ScoreDoc(2, 8.0f),
            new ScoreDoc(3, 6.0f),  // unrescored tail with raw BM25 > cosine scores
            new ScoreDoc(4, 4.0f)   // unrescored tail
        };
        TopDocs topDocs = new TopDocs(new TotalHits(5, TotalHits.Relation.EQUAL_TO), orig);
        ShardDocIdExtractor.ExtractedWindow extracted = new ShardDocIdExtractor.ExtractedWindow(
            3,
            new long[] { 100L, 101L, 102L },
            null,
            new int[] { 0, 1, 2 },
            new boolean[] { false, false, false }
        );
        // Raw cosine similarities: doc 2 best (0.8 -> 0.9), doc 0 mid (0.0 -> 0.5), doc 1 worst (-0.6 -> 0.2)
        RescoreResponse resp = new RescoreResponse(new float[] { 0.0f, -0.6f, 0.8f }, null, false, null, 250L);

        ExternalRescoreScoring.RescoreOutcome outcome = ExternalRescoreScoring.apply(
            topDocs,
            extracted,
            resp,
            RescoreScoreNormalization.COSINE_ES,
            RescoreScoreMode.REPLACE,
            1.0f,
            1.0f,
            MissingScorePolicy.ZERO,
            -1,
            true
        );

        ScoreDoc[] out = outcome.topDocs().scoreDocs;
        assertEquals(5, out.length);
        // Rescored prefix sorted descending: doc 2 (0.9), doc 0 (0.5), doc 1 (0.2)
        assertEquals(2, out[0].doc);
        assertEquals(0.9f, out[0].score, 1e-6f);
        assertEquals(0, out[1].doc);
        assertEquals(0.5f, out[1].score, 1e-6f);
        assertEquals(1, out[2].doc);
        assertEquals(0.2f, out[2].score, 1e-6f);
        // Unrescored tail stays strictly behind rescored prefix AND preserves global descending score monotonicity
        assertEquals(3, out[3].doc);
        assertEquals(4, out[4].doc);
        assertTrue(out[3].score <= out[2].score);
        assertTrue(out[4].score <= out[3].score);
        assertEquals(0.9f, outcome.maxScore(), 1e-6f);
    }

    public void testDropMissingPolicyAndFromSizeTrim() {
        ScoreDoc[] orig = new ScoreDoc[] {
            new ScoreDoc(0, 10.0f), // missing doc_values locally
            new ScoreDoc(1, 9.0f),  // missing in engine
            new ScoreDoc(2, 8.0f),  // raw 0.4 -> 0.7
            new ScoreDoc(3, 7.0f)   // raw 1.0 -> 1.0
        };
        TopDocs topDocs = new TopDocs(new TotalHits(4, TotalHits.Relation.EQUAL_TO), orig);
        ShardDocIdExtractor.ExtractedWindow extracted = new ShardDocIdExtractor.ExtractedWindow(
            4,
            new long[] { 101L, 102L, 103L },
            null,
            new int[] { 1, 2, 3 },
            new boolean[] { true, false, false, false }
        );
        RescoreResponse resp = new RescoreResponse(new float[] { 0.0f, 0.4f, 1.0f }, new int[] { 0 }, false, null, 100L);

        ExternalRescoreScoring.RescoreOutcome dropped = ExternalRescoreScoring.apply(
            topDocs,
            extracted,
            resp,
            RescoreScoreNormalization.COSINE_ES,
            RescoreScoreMode.REPLACE,
            1.0f,
            1.0f,
            MissingScorePolicy.DROP,
            1,
            true
        );

        assertEquals(1, dropped.topDocs().scoreDocs.length);
        assertEquals(3, dropped.topDocs().scoreDocs[0].doc);
        assertEquals(1.0f, dropped.topDocs().scoreDocs[0].score, 1e-6f);
        assertTrue(dropped.explainByDocId().get(0).dropped());
        assertTrue(dropped.explainByDocId().get(1).dropped());
    }

    public void testBlendingModesAndNormalizations() {
        ScoreDoc[] orig = new ScoreDoc[] { new ScoreDoc(0, 4.0f) };
        TopDocs topDocs = new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), orig);
        ShardDocIdExtractor.ExtractedWindow extracted = new ShardDocIdExtractor.ExtractedWindow(
            1, new long[] { 42L }, null, new int[] { 0 }, new boolean[] { false }
        );
        RescoreResponse resp = new RescoreResponse(new float[] { 0.6f }, null, false, null, 10L);

        // TOTAL: 4.0 * 0.5 + cosine_es(0.6)=0.8 * 2.0 = 2.0 + 1.6 = 3.6
        ExternalRescoreScoring.RescoreOutcome total = ExternalRescoreScoring.apply(
            topDocs, extracted, resp, RescoreScoreNormalization.COSINE_ES, RescoreScoreMode.TOTAL, 0.5f, 2.0f, MissingScorePolicy.ZERO, -1, false
        );
        assertEquals(3.6f, total.topDocs().scoreDocs[0].score, 1e-5f);

        // MULTIPLY: (4.0 * 0.5) * (0.8 * 2.0) = 3.2
        ExternalRescoreScoring.RescoreOutcome mul = ExternalRescoreScoring.apply(
            topDocs, extracted, resp, RescoreScoreNormalization.COSINE_ES, RescoreScoreMode.MULTIPLY, 0.5f, 2.0f, MissingScorePolicy.ZERO, -1, false
        );
        assertEquals(3.2f, mul.topDocs().scoreDocs[0].score, 1e-5f);

        assertEquals(0.0f, RescoreScoreNormalization.CLAMP_ZERO.normalize(-0.5f), 0.0f);
        assertEquals(0.5f, RescoreScoreNormalization.SIGMOID.normalize(0.0f), 1e-6f);
        assertEquals(0.5f, RescoreScoreNormalization.POSITIVE_SHIFT.normalize(-1.0f), 1e-6f);
    }

    public void testRejectsMismatchedScoresAndBadMissingIndices() {
        TopDocs topDocs = new TopDocs(
            new TotalHits(2, TotalHits.Relation.EQUAL_TO),
            new ScoreDoc[] { new ScoreDoc(0, 2.0f), new ScoreDoc(1, 1.0f) }
        );
        ShardDocIdExtractor.ExtractedWindow extracted = new ShardDocIdExtractor.ExtractedWindow(
            2, new long[] { 1L, 2L }, null, new int[] { 0, 1 }, new boolean[] { false, false }
        );

        expectThrows(
            RescoreProtocolException.class,
            () -> ExternalRescoreScoring.apply(
                topDocs, extracted, new RescoreResponse(new float[] { 0.5f }, null, false, null, 0L),
                RescoreScoreNormalization.COSINE_ES, RescoreScoreMode.REPLACE, 1.0f, 1.0f, MissingScorePolicy.ZERO, -1, false
            )
        );
        expectThrows(
            RescoreProtocolException.class,
            () -> ExternalRescoreScoring.apply(
                topDocs, extracted, new RescoreResponse(new float[] { 0.5f, 0.5f }, new int[] { 2 }, false, null, 0L),
                RescoreScoreNormalization.COSINE_ES, RescoreScoreMode.REPLACE, 1.0f, 1.0f, MissingScorePolicy.ZERO, -1, false
            )
        );
        expectThrows(
            RescoreProtocolException.class,
            () -> ExternalRescoreScoring.apply(
                topDocs, extracted, new RescoreResponse(new float[] { 0.5f, 0.5f }, new int[] { 0, 0 }, false, null, 0L),
                RescoreScoreNormalization.COSINE_ES, RescoreScoreMode.REPLACE, 1.0f, 1.0f, MissingScorePolicy.ZERO, -1, false
            )
        );
    }
}
