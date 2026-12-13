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

import org.elasticsearch.plugin.externalknn.es.ShardPartitioner;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;

import java.util.Arrays;
import java.util.List;

/**
 * Gathers local top-{@code k} {@link KnnHitList} results from multiple external backend shards
 * into a single globally deduplicated top-{@code k} {@link KnnHitList}.
 * <p>
 * Duplicate {@code ext_id} entries across shards are merged by keeping the highest similarity
 * score. When the number of unique candidates exceeds {@code k}, the exact global top-{@code k}
 * highest-scoring hits are selected (breaking score ties deterministically by lowest {@code ext_id}).
 */
public final class HitGatherer {

    private HitGatherer() {}

    public static KnnHitList gatherTopK(List<KnnHitList> shardHits, int k) {
        if (k < 1) {
            throw new IllegalArgumentException("k must be >= 1, got [" + k + "]");
        }
        if (shardHits == null || shardHits.isEmpty()) {
            return KnnHitList.EMPTY;
        }

        int totalCount = 0;
        int nonEmptyLists = 0;
        KnnHitList singleNonEmpty = null;
        StringBuilder partialMessages = null;
        for (KnnHitList list : shardHits) {
            if (list == null) {
                continue;
            }
            if (list.partialFailureMessage() != null && list.partialFailureMessage().isBlank() == false) {
                if (partialMessages == null) {
                    partialMessages = new StringBuilder(list.partialFailureMessage());
                } else {
                    partialMessages.append("; ").append(list.partialFailureMessage());
                }
            }
            if (list.isEmpty() == false) {
                totalCount = Math.addExact(totalCount, list.size());
                nonEmptyLists++;
                singleNonEmpty = list;
            }
        }
        String mergedPartialMessage = partialMessages != null ? partialMessages.toString() : null;
        if (totalCount == 0) {
            return mergedPartialMessage != null ? KnnHitList.EMPTY.withPartialFailureMessage(mergedPartialMessage) : KnnHitList.EMPTY;
        }

        if (nonEmptyLists == 1 && singleNonEmpty.size() <= k) {
            ShardPartitioner.PartitionedHits deduped = ShardPartitioner.sortAndDeduplicate(
                singleNonEmpty.ids(),
                singleNonEmpty.scores(),
                singleNonEmpty.size()
            );
            return new KnnHitList(deduped.ids(), deduped.scores(), deduped.ids().length, mergedPartialMessage);
        }

        long[] mergedIds = new long[totalCount];
        float[] mergedScores = new float[totalCount];
        int offset = 0;
        for (KnnHitList list : shardHits) {
            if (list != null && list.isEmpty() == false) {
                int len = list.size();
                System.arraycopy(list.ids(), 0, mergedIds, offset, len);
                System.arraycopy(list.scores(), 0, mergedScores, offset, len);
                offset += len;
            }
        }

        ShardPartitioner.PartitionedHits deduped = ShardPartitioner.sortAndDeduplicate(mergedIds, mergedScores, totalCount);
        long[] uniqueIds = deduped.ids();
        float[] uniqueScores = deduped.scores();
        int uniqueCount = uniqueIds.length;
        if (uniqueCount <= k) {
            return new KnnHitList(uniqueIds, uniqueScores, uniqueCount, mergedPartialMessage);
        }

        long[] heapIds = new long[k];
        float[] heapScores = new float[k];
        for (int i = 0; i < k; i++) {
            heapIds[i] = uniqueIds[i];
            heapScores[i] = uniqueScores[i];
        }
        for (int i = (k >>> 1) - 1; i >= 0; i--) {
            siftDownMinHeap(heapIds, heapScores, i, k);
        }
        for (int i = k; i < uniqueCount; i++) {
            long candId = uniqueIds[i];
            float candScore = uniqueScores[i];
            if (isBetter(candScore, candId, heapScores[0], heapIds[0])) {
                heapIds[0] = candId;
                heapScores[0] = candScore;
                siftDownMinHeap(heapIds, heapScores, 0, k);
            }
        }

        return new KnnHitList(heapIds, heapScores, k, mergedPartialMessage);
    }

    private static float sanitizeScore(float score) {
        return Float.isFinite(score) && score > 0.0f ? score : 0.0f;
    }

    private static boolean isBetter(float scoreA, long idA, float scoreB, long idB) {
        float sa = sanitizeScore(scoreA);
        float sb = sanitizeScore(scoreB);
        int cmp = Float.compare(sa, sb);
        if (cmp != 0) {
            return cmp > 0;
        }
        return idA < idB;
    }

    private static void siftDownMinHeap(long[] ids, float[] scores, int root, int heapSize) {
        long rootId = ids[root];
        float rootScore = scores[root];
        int half = heapSize >>> 1;
        while (root < half) {
            int child = (root << 1) + 1;
            int right = child + 1;
            if (right < heapSize && isBetter(scores[child], ids[child], scores[right], ids[right])) {
                child = right;
            }
            if (isBetter(scores[child], ids[child], rootScore, rootId)) {
                break;
            }
            ids[root] = ids[child];
            scores[root] = scores[child];
            root = child;
        }
        ids[root] = rootId;
        scores[root] = rootScore;
    }

    public static KnnHitList sortByScoreDesc(KnnHitList hits) {
        int n = hits.size();
        if (n == 0) {
            return hits;
        }
        if (n == 1) {
            float raw = hits.scores()[0];
            float sanitized = sanitizeScore(raw);
            if (Float.floatToIntBits(raw) == Float.floatToIntBits(sanitized)) {
                return hits;
            }
            return new KnnHitList(new long[] { hits.ids()[0] }, new float[] { sanitized }, 1, hits.partialFailureMessage());
        }
        Integer[] order = new Integer[n];
        for (int i = 0; i < n; i++) {
            order[i] = i;
        }
        long[] ids = hits.ids();
        float[] scores = hits.scores();
        Arrays.sort(order, (a, b) -> {
            int cmp = Float.compare(sanitizeScore(scores[b]), sanitizeScore(scores[a]));
            return cmp != 0 ? cmp : Long.compare(ids[a], ids[b]);
        });
        long[] sortedIds = new long[n];
        float[] sortedScores = new float[n];
        for (int i = 0; i < n; i++) {
            sortedIds[i] = ids[order[i]];
            sortedScores[i] = sanitizeScore(scores[order[i]]);
        }
        return new KnnHitList(sortedIds, sortedScores, n, hits.partialFailureMessage());
    }
}
