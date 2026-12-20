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

package org.elasticsearch.plugin.externalknn.es;

import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;

/**
 * Sorts and deduplicates external KNN hits by non-negative ID, keeping the highest score.
 * When {@code target_index} resolves to an eligible index that declares the query's ID field
 * as its routing ID, groups hits into contiguous shard slices using Elasticsearch's {@link IndexRouting}.
 * Otherwise every shard checks the full candidate list.
 */
public final class ShardPartitioner {

    /**
     * Index-level promise that every document uses the canonical decimal value of this field as
     * its _id with default routing. Metadata alone cannot establish either invariant.
     */
    public static final Setting<String> ROUTING_ID_FIELD = new Setting<>(
        "index.external_knn.routing_id_field",
        "",
        field -> {
            if (field.isEmpty() == false) {
                QueryValidation.validateIdentifier("index.external_knn.routing_id_field", field);
            }
            return field;
        },
        Setting.Property.IndexScope
    );

    public static final int MAX_SHARDS = 1024;
    private static final int JOIN_CACHE_STRIPES = 16;

    private static final class JoinCacheStripe extends WeakHashMap<MappingMetadata, Boolean> {}

    private static final JoinCacheStripe[] JOIN_FIELD_CACHE = new JoinCacheStripe[JOIN_CACHE_STRIPES];

    static {
        for (int i = 0; i < JOIN_CACHE_STRIPES; i++) {
            JOIN_FIELD_CACHE[i] = new JoinCacheStripe();
        }
    }

    private ShardPartitioner() {}

    /**
     * Computes the exact Elasticsearch primary shard ID ({@code 0..numberOfShards-1}) for {@code docId}
     * using Elasticsearch's Murmur3 {@link IndexRouting} formula.
     */
    public static int computeShardId(IndexMetadata meta, String docId) {
        if (meta == null) {
            throw new IllegalArgumentException("IndexMetadata must not be null");
        }
        if (docId == null || docId.isEmpty()) {
            throw new IllegalArgumentException("docId must not be null or empty");
        }
        return IndexRouting.fromIndexMetadata(meta).getShard(docId, null);
    }

    /**
     * Result of partitioning (or globally sorting) a {@link KnnHitList}.
     */
    public record PartitionedHits(@Nullable String indexUuid, @Nullable int[] shardOffsets, long[] ids, float[] scores) {
        public static final PartitionedHits EMPTY = new PartitionedHits(null, null, new long[0], new float[0]);

        public boolean isEmpty() {
            return ids.length == 0;
        }

        public boolean isPartitioned() {
            return shardOffsets != null && indexUuid != null;
        }
    }

    /**
     * Resolves {@code targetIndex} in {@code clusterState} to a single partitionable {@link IndexMetadata},
     * or returns {@code null} if partitioning must be skipped.
     */
    @Nullable
    public static IndexMetadata resolvePartitionableIndex(@Nullable ClusterState clusterState, @Nullable String targetIndex) {
        if (clusterState == null || targetIndex == null || targetIndex.isBlank()) {
            return null;
        }
        ProjectMetadata projectMetadata = clusterState.metadata().getProject(ProjectId.DEFAULT);
        if (projectMetadata == null) {
            return null;
        }
        IndexAbstraction abstraction = projectMetadata.getIndicesLookup().get(targetIndex);
        if (abstraction == null) {
            return null;
        }
        IndexAbstraction.Type type = abstraction.getType();
        if (type != IndexAbstraction.Type.CONCRETE_INDEX && type != IndexAbstraction.Type.ALIAS) {
            return null;
        }
        if (abstraction.isDataStreamRelated()
            || abstraction.getParentDataStream() != null
            || abstraction.isFailureIndexOfDataStream()) {
            return null;
        }
        List<Index> concreteIndices = abstraction.getIndices();
        if (concreteIndices.size() != 1) {
            return null;
        }
        IndexMetadata meta = projectMetadata.index(concreteIndices.get(0));
        if (isPartitionable(meta) == false) {
            return null;
        }
        if (type == IndexAbstraction.Type.ALIAS) {
            AliasMetadata aliasMeta = meta.getAliases().get(targetIndex);
            if (aliasMeta == null || aliasMeta.indexRouting() != null || aliasMeta.searchRouting() != null) {
                return null;
            }
        }
        return meta;
    }

    /**
     * Checks structural eligibility only. An index can still use optional per-document routing
     * or unrelated document IDs, so slicing also requires {@link #ROUTING_ID_FIELD}.
     */
    public static boolean isPartitionable(@Nullable IndexMetadata meta) {
        if (meta == null) {
            return false;
        }
        if (meta.getNumberOfShards() <= 0 || meta.getNumberOfShards() > MAX_SHARDS) {
            return false;
        }
        if (meta.isRoutingPartitionedIndex()) {
            return false;
        }
        if (meta.getRoutingPaths().isEmpty() == false) {
            return false;
        }
        if (meta.getReshardingMetadata() != null) {
            return false;
        }
        IndexMode indexMode = meta.getIndexMode();
        if (indexMode != null && indexMode != IndexMode.STANDARD) {
            return false;
        }
        MappingMetadata mapping = meta.mapping();
        if (mapping != null) {
            if (mapping.routingRequired()) {
                return false;
            }
            if (hasJoinFieldCached(mapping)) {
                return false;
            }
        }
        for (AliasMetadata alias : meta.getAliases().values()) {
            if (alias.indexRouting() != null) {
                return false;
            }
        }
        return true;
    }

    private static boolean hasJoinFieldCached(MappingMetadata mapping) {
        JoinCacheStripe stripe = JOIN_FIELD_CACHE[System.identityHashCode(mapping) & (JOIN_CACHE_STRIPES - 1)];
        synchronized (stripe) {
            Boolean cached = stripe.get(mapping);
            if (cached != null) {
                return cached;
            }
        }
        boolean computed = hasJoinField(mapping.sourceAsMap());
        synchronized (stripe) {
            stripe.put(mapping, computed);
        }
        return computed;
    }

    private static boolean hasJoinField(@Nullable Map<String, Object> mappingMap) {
        if (mappingMap == null || mappingMap.isEmpty()) {
            return false;
        }
        Object propsObj = mappingMap.get("properties");
        if (propsObj instanceof Map<?, ?> props) {
            return containsJoinProperty(props, 0);
        }
        return false;
    }

    private static boolean containsJoinProperty(Map<?, ?> properties, int depth) {
        if (depth > 32) {
            return true;
        }
        for (Object value : properties.values()) {
            if (value instanceof Map<?, ?> fieldDef) {
                Object typeObj = fieldDef.get("type");
                if ("join".equals(typeObj)) {
                    return true;
                }
                Object nestedProps = fieldDef.get("properties");
                if (nestedProps instanceof Map<?, ?> nested && containsJoinProperty(nested, depth + 1)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Partitions {@code hits} using {@code targetIndex} in {@code clusterState}, or falls back to
     * a globally sorted unpartitioned layout if {@code targetIndex} cannot be partitioned.
     */
    public static PartitionedHits partition(KnnHitList hits, @Nullable ClusterState clusterState, @Nullable String targetIndex) {
        return partition(hits, clusterState, targetIndex, ExternalKnnQueryBuilder.DEFAULT_ID_FIELD);
    }

    public static PartitionedHits partition(
        KnnHitList hits,
        @Nullable ClusterState clusterState,
        @Nullable String targetIndex,
        String idField
    ) {
        if (hits == null || hits.isEmpty()) {
            return PartitionedHits.EMPTY;
        }
        IndexMetadata meta = resolvePartitionableIndex(clusterState, targetIndex);
        return partitionIfAligned(hits, meta, idField);
    }

    /**
     * Partitions {@code hits} according to {@code meta} (when non-null and partitionable),
     * or returns a globally sorted unpartitioned {@link PartitionedHits}.
     */
    public static PartitionedHits partition(KnnHitList hits, @Nullable IndexMetadata meta) {
        if (hits == null || hits.isEmpty()) {
            return PartitionedHits.EMPTY;
        }
        return partitionIfAligned(hits, isPartitionable(meta) ? meta : null, ExternalKnnQueryBuilder.DEFAULT_ID_FIELD);
    }

    static boolean hasRoutingIdField(IndexMetadata meta, String field) {
        String declared = ROUTING_ID_FIELD.get(meta.getSettings());
        return declared.isEmpty() == false && declared.equals(field);
    }

    private static PartitionedHits partitionIfAligned(KnnHitList hits, @Nullable IndexMetadata meta, String idField) {
        if (meta == null || hasRoutingIdField(meta, idField) == false) {
            return sortAndDeduplicate(hits.ids(), hits.scores(), hits.size());
        }
        return partitionVerified(hits, meta);
    }

    private static PartitionedHits partitionVerified(KnnHitList hits, IndexMetadata meta) {
        final int count = hits.size();
        final long[] rawIds = hits.ids();
        final float[] rawScores = hits.scores();

        final int numShards = meta.getNumberOfShards();
        final IndexRouting indexRouting = IndexRouting.fromIndexMetadata(meta);

        final int[] hitShards = new int[count];
        final int[] shardCounts = new int[numShards];
        for (int i = 0; i < count; i++) {
            long extId = rawIds[i];
            if (extId < 0L) {
                throw new IllegalArgumentException("ext_id must be non-negative, got [" + extId + "]");
            }
            int shard = indexRouting.getShard(Long.toString(extId), null);
            hitShards[i] = shard;
            shardCounts[shard]++;
        }

        final int[] rawOffsets = new int[numShards + 1];
        final int[] writeCursor = new int[numShards];
        for (int s = 0; s < numShards; s++) {
            rawOffsets[s + 1] = rawOffsets[s] + shardCounts[s];
            writeCursor[s] = rawOffsets[s];
        }

        final long[] bucketIds = new long[count];
        final float[] bucketScores = new float[count];
        for (int i = 0; i < count; i++) {
            int pos = writeCursor[hitShards[i]]++;
            bucketIds[pos] = rawIds[i];
            bucketScores[pos] = rawScores[i];
        }

        final int[] finalOffsets = new int[numShards + 1];
        int outPos = 0;
        for (int s = 0; s < numShards; s++) {
            finalOffsets[s] = outPos;
            int sliceStart = rawOffsets[s];
            int sliceEnd = rawOffsets[s + 1];
            if (sliceStart < sliceEnd) {
                sortRangeById(bucketIds, bucketScores, sliceStart, sliceEnd);
                outPos = compactDeduplicated(bucketIds, bucketScores, sliceStart, sliceEnd, outPos);
            }
        }
        finalOffsets[numShards] = outPos;

        long[] finalIds = outPos == count ? bucketIds : Arrays.copyOf(bucketIds, outPos);
        float[] finalScores = outPos == count ? bucketScores : Arrays.copyOf(bucketScores, outPos);
        return new PartitionedHits(meta.getIndexUUID(), finalOffsets, finalIds, finalScores);
    }

    public static PartitionedHits sortAndDeduplicate(long[] ids, float[] scores) {
        return sortAndDeduplicate(ids, scores, ids.length);
    }

    public static PartitionedHits sortAndDeduplicate(long[] ids, float[] scores, int count) {
        if (count == 0) {
            return PartitionedHits.EMPTY;
        }
        if (count < 0 || count > ids.length || count > scores.length) {
            throw new IllegalArgumentException("invalid hit count [" + count + "]");
        }
        return sortAndDeduplicateInPlace(Arrays.copyOf(ids, count), Arrays.copyOf(scores, count));
    }

    /** Takes ownership of both arrays. Only use with private, exact-length buffers. */
    public static PartitionedHits sortAndDeduplicateInPlace(long[] ids, float[] scores) {
        int count = ids.length;
        if (scores.length != count) {
            throw new IllegalArgumentException("ids and scores must have the same length");
        }
        if (count == 0) {
            return PartitionedHits.EMPTY;
        }
        boolean sorted = true;
        for (int i = 0; i < count; i++) {
            if (ids[i] < 0L) {
                throw new IllegalArgumentException("ext_id must be non-negative, got [" + ids[i] + "]");
            }
            if (i > 0 && ids[i] < ids[i - 1]) {
                sorted = false;
            }
        }
        if (sorted == false) {
            sortRangeById(ids, scores, 0, count);
        }
        int dedupCount = compactDeduplicated(ids, scores, 0, count, 0);
        if (dedupCount < count) {
            ids = Arrays.copyOf(ids, dedupCount);
            scores = Arrays.copyOf(scores, dedupCount);
        }
        return new PartitionedHits(null, null, ids, scores);
    }

    private static int compactDeduplicated(long[] ids, float[] scores, int sliceStart, int sliceEnd, int outPos) {
        long currentId = ids[sliceStart];
        float maxScore = sanitizeFiniteNonNegative(scores[sliceStart]);
        for (int i = sliceStart + 1; i < sliceEnd; i++) {
            float candidateScore = sanitizeFiniteNonNegative(scores[i]);
            if (ids[i] == currentId) {
                if (candidateScore > maxScore) {
                    maxScore = candidateScore;
                }
            } else {
                ids[outPos] = currentId;
                scores[outPos] = maxScore;
                outPos++;
                currentId = ids[i];
                maxScore = candidateScore;
            }
        }
        ids[outPos] = currentId;
        scores[outPos] = maxScore;
        return outPos + 1;
    }

    private static float sanitizeFiniteNonNegative(float score) {
        return Float.isFinite(score) && score > 0.0f ? score : 0.0f;
    }

    static void sortRangeById(long[] ids, float[] scores, int from, int to) {
        int len = to - from;
        if (len <= 1) {
            return;
        }
        if (len <= 32) {
            insertionSort(ids, scores, from, to);
            return;
        }
        for (int i = (len >>> 1) - 1; i >= 0; i--) {
            siftDown(ids, scores, from, i, len);
        }
        for (int end = len - 1; end > 0; end--) {
            swap(ids, scores, from, from + end);
            siftDown(ids, scores, from, 0, end);
        }
    }

    private static void insertionSort(long[] ids, float[] scores, int from, int to) {
        for (int i = from + 1; i < to; i++) {
            long keyId = ids[i];
            float keyScore = scores[i];
            int j = i - 1;
            while (j >= from && ids[j] > keyId) {
                ids[j + 1] = ids[j];
                scores[j + 1] = scores[j];
                j--;
            }
            ids[j + 1] = keyId;
            scores[j + 1] = keyScore;
        }
    }

    private static void siftDown(long[] ids, float[] scores, int offset, int root, int heapSize) {
        long rootId = ids[offset + root];
        float rootScore = scores[offset + root];
        int half = heapSize >>> 1;
        while (root < half) {
            int child = (root << 1) + 1;
            int right = child + 1;
            if (right < heapSize && ids[offset + right] > ids[offset + child]) {
                child = right;
            }
            if (rootId >= ids[offset + child]) {
                break;
            }
            ids[offset + root] = ids[offset + child];
            scores[offset + root] = scores[offset + child];
            root = child;
        }
        ids[offset + root] = rootId;
        scores[offset + root] = rootScore;
    }

    private static void swap(long[] ids, float[] scores, int a, int b) {
        long tmpId = ids[a];
        ids[a] = ids[b];
        ids[b] = tmpId;
        float tmpScore = scores[a];
        scores[a] = scores[b];
        scores[b] = tmpScore;
    }
}
