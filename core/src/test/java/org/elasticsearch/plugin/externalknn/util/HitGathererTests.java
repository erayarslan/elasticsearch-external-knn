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

package org.elasticsearch.plugin.externalknn.util;

import org.elasticsearch.plugin.externalknn.model.KnnHitList;

import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

public class HitGathererTests extends ESTestCase {

    public void testGatherTopKAcrossEightMastersWithDeduplicationAndTieBreaking() {
        final int numMasters = 8;
        final int k = 15;

        List<KnnHitList> masterHits = new ArrayList<>(numMasters);
        Map<Long, Float> expectedBest = new HashMap<>();

        for (int m = 0; m < numMasters; m++) {
            long[] ids = new long[10];
            float[] scores = new float[10];
            for (int j = 0; j < 10; j++) {
                // Mix unique per-master IDs and cross-master duplicate IDs (1000..1004)
                long id = (j < 2) ? (1000L + (m + j) % 5) : (m * 100L + j);
                float score = (j == 9) ? 0.5f : randomFloat(); // force exact tie at 0.5f across masters
                ids[j] = id;
                scores[j] = score;
                expectedBest.merge(id, score, Math::max);
            }
            masterHits.add(new KnnHitList(ids, scores, ids.length));
        }

        KnnHitList gathered = HitGatherer.gatherTopK(masterHits, k);
        assertThat(gathered.size(), equalTo(k));

        List<Map.Entry<Long, Float>> expectedTopK = expectedBest.entrySet()
            .stream()
            .sorted(Comparator.<Map.Entry<Long, Float>>comparingDouble(e -> -e.getValue()).thenComparingLong(Map.Entry::getKey))
            .limit(k)
            .toList();

        KnnHitList sortedGathered = HitGatherer.sortByScoreDesc(gathered);
        for (int i = 0; i < k; i++) {
            assertThat("rank " + i + " id mismatch", sortedGathered.ids()[i], equalTo(expectedTopK.get(i).getKey()));
            assertThat("rank " + i + " score mismatch", sortedGathered.scores()[i], equalTo(expectedTopK.get(i).getValue()));
        }
    }

    public void testGatherFewerThanKAndEmptyMasters() {
        List<KnnHitList> shards = List.of(
            KnnHitList.EMPTY,
            new KnnHitList(new long[] { 50L, 10L }, new float[] { 0.3f, 0.8f }, 2),
            KnnHitList.EMPTY,
            new KnnHitList(new long[] { 10L, 30L }, new float[] { 0.9f, 0.7f }, 2)
        );
        KnnHitList gathered = HitGatherer.gatherTopK(shards, 10);
        assertThat(gathered.size(), equalTo(3));

        KnnHitList sorted = HitGatherer.sortByScoreDesc(gathered);
        assertArrayEquals(new long[] { 10L, 30L, 50L }, sorted.ids());
        assertArrayEquals(new float[] { 0.9f, 0.7f, 0.3f }, sorted.scores(), 1e-6f);

        assertTrue(HitGatherer.gatherTopK(List.of(KnnHitList.EMPTY, KnnHitList.EMPTY), 5).isEmpty());
    }

    public void testGatherPreservesPartialFailureMessageAndSortSanitizesNonFiniteScores() {
        KnnHitList emptyPartial = KnnHitList.EMPTY.withPartialFailureMessage("shard-0 down");
        KnnHitList singlePartial = new KnnHitList(new long[] { 5L }, new float[] { 0.7f }, 1, "shard-1 timeout");
        KnnHitList gatheredEmpty = HitGatherer.gatherTopK(List.of(emptyPartial), 5);
        assertTrue(gatheredEmpty.isEmpty());
        assertThat(gatheredEmpty.partialFailureMessage(), equalTo("shard-0 down"));

        KnnHitList gatheredSingle = HitGatherer.gatherTopK(List.of(emptyPartial, singlePartial), 5);
        assertThat(gatheredSingle.size(), equalTo(1));
        assertThat(gatheredSingle.partialFailureMessage(), equalTo("shard-0 down; shard-1 timeout"));

        KnnHitList gatheredHeap = HitGatherer.gatherTopK(
            List.of(
                new KnnHitList(new long[] { 1L, 2L }, new float[] { 0.8f, 0.4f }, 2, "p1"),
                new KnnHitList(new long[] { 3L, 4L }, new float[] { 0.9f, 0.3f }, 2, "p2")
            ),
            2
        );
        assertThat(gatheredHeap.size(), equalTo(2));
        assertThat(gatheredHeap.partialFailureMessage(), equalTo("p1; p2"));

        KnnHitList messy = new KnnHitList(
            new long[] { 10L, 20L, 30L, 40L },
            new float[] { Float.NaN, -0.5f, 0.75f, Float.POSITIVE_INFINITY },
            4,
            "partial-warn"
        );
        KnnHitList sorted = HitGatherer.sortByScoreDesc(messy);
        assertThat(sorted.partialFailureMessage(), equalTo("partial-warn"));
        assertArrayEquals(new long[] { 30L, 10L, 20L, 40L }, sorted.ids());
        assertArrayEquals(new float[] { 0.75f, 0.0f, 0.0f, 0.0f }, sorted.scores(), 1e-6f);
    }

    public void testRankedMergeDeduplicatesAndBreaksTiesAcrossShards() {
        var a = new KnnHitList(new long[] { 0, 0, 12, 14 }, new float[] { 1f, 0.9f, 0.7f, 0.7f }, 4, "a");
        var b = new KnnHitList(new long[] { 0, Long.MAX_VALUE, 7, 99 }, new float[] { 1f, 0.8f, 0.7f, 0.6f }, 4, "b");
        var hits = HitGatherer.gatherTopK(List.of(a, KnnHitList.EMPTY, b), 3);
        assertArrayEquals(new long[] { 0, Long.MAX_VALUE, 7 }, hits.ids());
        assertArrayEquals(new float[] { 1f, 0.8f, 0.7f }, hits.scores(), 0f);
        assertEquals("a; b", hits.partialFailureMessage());
        var overlap = HitGatherer.gatherTopK(List.of(a, a), 6);
        assertEquals(3, overlap.size());
        assertArrayEquals(new long[] { 0, 12, 14 }, overlap.ids());
        var badTail = new KnnHitList(new long[] { 5, -2 }, new float[] { 1f, 0f }, 2);
        expectThrows(IllegalArgumentException.class, () -> HitGatherer.gatherTopK(List.of(a, badTail), 1));
    }

    public void testRandomRankedAndUnorderedInputsMatchReference() {
        record Hit(long id, float score) {}
        Comparator<Hit> rank = Comparator.comparingDouble(Hit::score).reversed().thenComparingLong(Hit::id);
        for (int iteration = 0; iteration < 100; iteration++) {
            boolean ordered = iteration % 2 == 0;
            int k = randomIntBetween(1, 100);
            int shards = randomIntBetween(1, 12);
            List<KnnHitList> inputs = new ArrayList<>();
            Map<Long, Float> best = new HashMap<>();
            for (int shard = 0; shard < shards; shard++) {
                List<Hit> local = new ArrayList<>();
                int size = randomIntBetween(0, 80);
                for (int i = 0; i < size; i++) {
                    long id = randomIntBetween(0, 120);
                    float score = randomIntBetween(0, 10) / 10f;
                    local.add(new Hit(id, score));
                    best.merge(id, score, Math::max);
                }
                if (ordered) {
                    local.sort(rank);
                }
                long[] ids = new long[size + 1];
                float[] scores = new float[size + 1];
                for (int i = 0; i < size; i++) {
                    ids[i] = local.get(i).id();
                    scores[i] = local.get(i).score();
                }
                ids[size] = -1L; // Capacity beyond the logical length must be ignored.
                inputs.add(new KnnHitList(ids, scores, size));
            }
            List<Hit> expected = best.entrySet().stream()
                .map(e -> new Hit(e.getKey(), e.getValue()))
                .sorted(rank)
                .limit(k)
                .toList();
            KnnHitList result = HitGatherer.sortByScoreDesc(HitGatherer.gatherTopK(inputs, k));
            assertEquals(expected.size(), result.size());
            for (int i = 0; i < result.size(); i++) {
                assertEquals(expected.get(i).id(), result.ids()[i]);
                assertEquals(expected.get(i).score(), result.scores()[i], 0.0f);
            }
        }
    }
}
