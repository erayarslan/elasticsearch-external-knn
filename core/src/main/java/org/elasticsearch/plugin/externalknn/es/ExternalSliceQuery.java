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

import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.mapper.Uid;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;

/**
 * Native Lucene {@link Query} that resolves a sorted slice of non-negative {@code long} external
 * document IDs against a segment using either:
 * <ul>
 *   <li>{@link LookupMode#LONG_POINT}: 1D BKD {@link PointValues} intersection,</li>
 *   <li>{@link LookupMode#KEYWORD_TERM}: inverted {@link TermsEnum#seekExact(BytesRef)} against an
 *       indexed {@code keyword} field (honoring any configured normalizer), or</li>
 *   <li>{@link LookupMode#ES_ID_TERM}: inverted {@link TermsEnum#seekExact(BytesRef)} against
 *       Elasticsearch's native {@code _id} field ({@link Uid#encodeId(String)}).</li>
 * </ul>
 * All paths score matches from the current query's external KNN hits with Block-Max WAND support.
 * <p>
 * {@link Weight#isCacheable(LeafReaderContext)} always returns {@code false} so dynamic per-query
 * external KNN hits never pollute Lucene's {@code IndicesQueryCache}.
 */
public final class ExternalSliceQuery extends Query {

    /**
     * Lucene lookup strategy used to resolve external {@code long} IDs into segment-local doc IDs.
     */
    public enum LookupMode {
        LONG_POINT,
        KEYWORD_TERM,
        ES_ID_TERM
    }

    private final String idField;
    private final LookupMode lookupMode;
    @Nullable
    private final NamedAnalyzer keywordNormalizer;
    private final long[] ids;
    private final float[] scores;
    private final int start;
    private final int end;
    private final float boost;

    public ExternalSliceQuery(String idField, long[] ids, float[] scores, int start, int end) {
        this(idField, ids, scores, start, end, 1.0f);
    }

    public ExternalSliceQuery(String idField, long[] ids, float[] scores, int start, int end, float boost) {
        this(idField, LookupMode.LONG_POINT, null, ids, scores, start, end, boost, true);
    }

    public ExternalSliceQuery(String idField, long[] ids, float[] scores, int start, int end, float boost, LookupMode lookupMode) {
        this(idField, lookupMode, null, ids, scores, start, end, boost, true);
    }

    /**
     * Zero-copy internal factory for pre-validated, unshared immutable slices produced by
     * {@link ExternalScoreQueryBuilder} or {@link ExternalKnnQueryBuilder}.
     */
    static ExternalSliceQuery createTrusted(String idField, long[] ids, float[] scores, int start, int end) {
        return createTrusted(
            new ExternalScoreQueryBuilder.ResolvedIdField(idField, LookupMode.LONG_POINT, null),
            ids,
            scores,
            start,
            end
        );
    }

    static ExternalSliceQuery createTrusted(
        ExternalScoreQueryBuilder.ResolvedIdField resolvedField,
        long[] ids,
        float[] scores,
        int start,
        int end
    ) {
        return new ExternalSliceQuery(
            resolvedField.fieldName(),
            resolvedField.lookupMode(),
            resolvedField.keywordNormalizer(),
            ids,
            scores,
            start,
            end,
            1.0f,
            false
        );
    }

    private ExternalSliceQuery(
        String idField,
        LookupMode lookupMode,
        @Nullable NamedAnalyzer keywordNormalizer,
        long[] ids,
        float[] scores,
        int start,
        int end,
        float boost,
        boolean defensiveCopyAndValidate
    ) {
        this.idField = Objects.requireNonNull(idField, "idField must not be null");
        this.lookupMode = Objects.requireNonNull(lookupMode, "lookupMode must not be null");
        this.keywordNormalizer = lookupMode == LookupMode.KEYWORD_TERM ? keywordNormalizer : null;
        Objects.requireNonNull(ids, "ids must not be null");
        Objects.requireNonNull(scores, "scores must not be null");
        if (ids.length != scores.length) {
            throw new IllegalArgumentException("ids and scores length mismatch: " + ids.length + " vs " + scores.length);
        }
        if (start < 0 || end < start || end > ids.length) {
            throw new IllegalArgumentException("invalid slice range [" + start + ", " + end + ") for length " + ids.length);
        }
        if (Float.isFinite(boost) == false || boost < 0.0f) {
            throw new IllegalArgumentException("boost must be finite and non-negative, got [" + boost + "]");
        }
        if (defensiveCopyAndValidate) {
            long[] clonedIds = ids.clone();
            float[] clonedScores = scores.clone();
            for (int i = start; i < end; i++) {
                if (clonedIds[i] < 0L) {
                    throw new IllegalArgumentException("ids must be non-negative, got [" + clonedIds[i] + "] at index [" + i + "]");
                }
                if (i > start && clonedIds[i] <= clonedIds[i - 1]) {
                    throw new IllegalArgumentException("slice ids must be strictly ascending at index [" + i + "]");
                }
                if (Float.isFinite(clonedScores[i]) == false || clonedScores[i] < 0.0f) {
                    throw new IllegalArgumentException("scores must be finite and non-negative, got [" + clonedScores[i] + "]");
                }
            }
            this.ids = clonedIds;
            this.scores = clonedScores;
        } else {
            this.ids = ids;
            this.scores = scores;
        }
        this.start = start;
        this.end = end;
        this.boost = boost;
    }

    public String idField() {
        return idField;
    }

    public LookupMode lookupMode() {
        return lookupMode;
    }

    public int sliceSize() {
        return end - start;
    }

    public int start() {
        return start;
    }

    public int end() {
        return end;
    }

    public long[] ids() {
        return ids.clone();
    }

    public float[] scores() {
        return scores.clone();
    }

    public float boost() {
        return boost;
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float weightBoost) {
        final float effectiveBoost = sanitizeBoost(this.boost, weightBoost);
        final boolean needsScores = scoreMode.needsScores();
        final EncodedTerms encodedTerms = (lookupMode != LookupMode.LONG_POINT && start < end)
            ? encodeTerms(lookupMode, idField, keywordNormalizer, ids, scores, start, end, effectiveBoost, needsScores)
            : null;
        return new Weight(this) {
            @Override
            public boolean isCacheable(LeafReaderContext ctx) {
                return false;
            }

            @Override
            public ScorerSupplier scorerSupplier(LeafReaderContext ctx) throws IOException {
                if (start == end) {
                    return null;
                }
                if (lookupMode != LookupMode.LONG_POINT) {
                    return termScorerSupplier(ctx, encodedTerms, needsScores);
                }
                PointValues values = ctx.reader().getPointValues(idField);
                if (values == null
                    || values.size() == 0
                    || values.getNumDimensions() != 1
                    || values.getNumIndexDimensions() != 1
                    || values.getBytesPerDimension() != Long.BYTES) {
                    return null;
                }
                byte[] minPacked = values.getMinPackedValue();
                byte[] maxPacked = values.getMaxPackedValue();
                if (minPacked == null || maxPacked == null) {
                    return null;
                }
                long segMin = LongPoint.decodeDimension(minPacked, 0);
                long segMax = LongPoint.decodeDimension(maxPacked, 0);
                int first = firstTargetInRange(ids, start, end, segMin, segMax);
                if (first == end) {
                    return null;
                }

                int limit = end;
                if (segMax < ids[end - 1]) {
                    int pos = Arrays.binarySearch(ids, first, end, segMax);
                    limit = pos >= 0 ? pos + 1 : -pos - 1;
                }
                SegmentMatchCollector collector = new SegmentMatchCollector(ids, scores, first, limit, effectiveBoost, needsScores);
                values.intersect(collector);
                return buildScorerSupplier(collector.matchDocs, collector.matchScores, collector.matchCount, needsScores);
            }

            private ScorerSupplier termScorerSupplier(LeafReaderContext ctx, @Nullable EncodedTerms encoded, boolean needsScores)
                throws IOException {
                if (encoded == null || encoded.count == 0) {
                    return null;
                }
                Terms terms = ctx.reader().terms(idField);
                if (terms == null || terms.size() == 0) {
                    return null;
                }
                BytesRef[] targetTerms = encoded.terms;
                float[] targetScores = encoded.scores;
                int termCount = encoded.count;
                BytesRef segMin = terms.getMin();
                BytesRef segMax = terms.getMax();
                int first = 0;
                int limit = termCount;
                if (segMin != null && segMax != null) {
                    first = firstTermInRange(targetTerms, termCount, segMin, segMax);
                    if (first == termCount) {
                        return null;
                    }
                    if (segMax.compareTo(targetTerms[termCount - 1]) < 0) {
                        int pos = Arrays.binarySearch(targetTerms, first, termCount, segMax);
                        limit = pos >= 0 ? pos + 1 : -pos - 1;
                    }
                    if (first >= limit) {
                        return null;
                    }
                }

                int initialCapacity = Math.min(Math.max(8, limit - first), 256);
                int[] matchDocs = new int[initialCapacity];
                float[] matchScores = needsScores ? new float[initialCapacity] : null;
                int matchCount = 0;

                TermsEnum termsEnum = terms.iterator();
                PostingsEnum postings = null;
                for (int i = first; i < limit; i++) {
                    if (termsEnum.seekExact(targetTerms[i])) {
                        postings = termsEnum.postings(postings, PostingsEnum.NONE);
                        float score = needsScores ? targetScores[i] : 0.0f;
                        int docID;
                        while ((docID = postings.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
                            if (matchCount == matchDocs.length) {
                                matchDocs = ArrayUtil.grow(matchDocs);
                                if (needsScores) {
                                    matchScores = ArrayUtil.grow(matchScores);
                                }
                            }
                            matchDocs[matchCount] = docID;
                            if (needsScores) {
                                matchScores[matchCount] = score;
                            }
                            matchCount++;
                        }
                    }
                }
                return buildScorerSupplier(matchDocs, matchScores, matchCount, needsScores);
            }

            private ScorerSupplier buildScorerSupplier(
                int[] matchDocs,
                @Nullable float[] matchScores,
                int matchCount,
                boolean needsScores
            ) {
                if (matchCount == 0) {
                    return null;
                }
                if (needsScores == false) {
                    int count = sortAndDeduplicateDocsOnly(matchDocs, matchCount);
                    return new DefaultScorerSupplier(new ExternalSliceNoScoreScorer(matchDocs, count));
                }
                int count = sortAndDeduplicateDocMatches(matchDocs, matchScores, matchCount);
                float[] suffixMax = buildSuffixMax(matchScores, count);
                float[] blockMax = buildBlockMax(matchScores, count);
                ExternalSliceScorer scorer = new ExternalSliceScorer(matchDocs, matchScores, suffixMax, blockMax, count);
                return new DefaultScorerSupplier(scorer);
            }

            @Override
            public Explanation explain(LeafReaderContext context, int doc) throws IOException {
                Scorer scorer = scorer(context);
                if (scorer != null && scorer.iterator().advance(doc) == doc) {
                    return Explanation.match(
                        scorer.score(),
                        "external_slice match on field [" + idField + "] with effective boost [" + effectiveBoost + "]"
                    );
                }
                return Explanation.noMatch("no matching external_slice hit for doc [" + doc + "] on field [" + idField + "]");
            }
        };
    }

    private record EncodedTerms(BytesRef[] terms, @Nullable float[] scores, int count) {}

    private static EncodedTerms encodeTerms(
        LookupMode lookupMode,
        String idField,
        @Nullable NamedAnalyzer keywordNormalizer,
        long[] ids,
        float[] scores,
        int start,
        int end,
        float effectiveBoost,
        boolean needsScores
    ) {
        int n = end - start;
        BytesRef[] encodedTerms = new BytesRef[n];
        float[] encodedScores = needsScores ? new float[n] : null;
        int count = 0;

        if (lookupMode == LookupMode.KEYWORD_TERM && keywordNormalizer == null) {
            int totalBytes = 0;
            for (int i = start; i < end; i++) {
                totalBytes += asciiLongLength(ids[i]);
            }
            byte[] asciiBuf = new byte[totalBytes];
            int offset = 0;
            for (int i = start; i < end; i++) {
                int len = writeAsciiLong(ids[i], asciiBuf, offset);
                encodedTerms[count] = new BytesRef(asciiBuf, offset, len);
                if (needsScores) {
                    encodedScores[count] = sanitizeMultipliedScore(scores[i], effectiveBoost);
                }
                offset += len;
                count++;
            }
        } else if (lookupMode == LookupMode.KEYWORD_TERM) {
            for (int i = start; i < end; i++) {
                BytesRef normalized = keywordNormalizer.normalize(idField, Long.toString(ids[i]));
                if (normalized == null) {
                    continue;
                }
                encodedTerms[count] = BytesRef.deepCopyOf(normalized);
                if (needsScores) {
                    encodedScores[count] = sanitizeMultipliedScore(scores[i], effectiveBoost);
                }
                count++;
            }
        } else {
            for (int i = start; i < end; i++) {
                encodedTerms[count] = Uid.encodeId(Long.toString(ids[i]));
                if (needsScores) {
                    encodedScores[count] = sanitizeMultipliedScore(scores[i], effectiveBoost);
                }
                count++;
            }
        }

        if (count > 1) {
            sortTermsLexicographically(encodedTerms, encodedScores, count);
            if (keywordNormalizer != null) {
                count = deduplicateSortedTerms(encodedTerms, encodedScores, count);
            }
        }
        return new EncodedTerms(encodedTerms, encodedScores, count);
    }

    private static int asciiLongLength(long value) {
        long limit = 10L;
        for (int digits = 1; digits < 19; digits++) {
            if (value < limit) {
                return digits;
            }
            limit *= 10L;
        }
        return 19;
    }

    private static int writeAsciiLong(long value, byte[] buf, int offset) {
        int len = asciiLongLength(value);
        int pos = offset + len;
        long v = value;
        do {
            long q = v / 10L;
            buf[--pos] = (byte) ('0' + (v - q * 10L));
            v = q;
        } while (v != 0L);
        return len;
    }

    private static void sortTermsLexicographically(BytesRef[] terms, @Nullable float[] scores, int count) {
        if (count <= 32) {
            for (int i = 1; i < count; i++) {
                BytesRef keyTerm = terms[i];
                float keyScore = scores != null ? scores[i] : 0.0f;
                int j = i - 1;
                while (j >= 0 && terms[j].compareTo(keyTerm) > 0) {
                    terms[j + 1] = terms[j];
                    if (scores != null) {
                        scores[j + 1] = scores[j];
                    }
                    j--;
                }
                terms[j + 1] = keyTerm;
                if (scores != null) {
                    scores[j + 1] = keyScore;
                }
            }
            return;
        }
        for (int i = (count >>> 1) - 1; i >= 0; i--) {
            siftDownTerms(terms, scores, i, count);
        }
        for (int endIdx = count - 1; endIdx > 0; endIdx--) {
            BytesRef tmpTerm = terms[0];
            terms[0] = terms[endIdx];
            terms[endIdx] = tmpTerm;
            if (scores != null) {
                float tmpScore = scores[0];
                scores[0] = scores[endIdx];
                scores[endIdx] = tmpScore;
            }
            siftDownTerms(terms, scores, 0, endIdx);
        }
    }

    private static void siftDownTerms(BytesRef[] terms, @Nullable float[] scores, int root, int heapSize) {
        BytesRef rootTerm = terms[root];
        float rootScore = scores != null ? scores[root] : 0.0f;
        int half = heapSize >>> 1;
        while (root < half) {
            int child = (root << 1) + 1;
            int right = child + 1;
            if (right < heapSize && terms[right].compareTo(terms[child]) > 0) {
                child = right;
            }
            if (rootTerm.compareTo(terms[child]) >= 0) {
                break;
            }
            terms[root] = terms[child];
            if (scores != null) {
                scores[root] = scores[child];
            }
            root = child;
        }
        terms[root] = rootTerm;
        if (scores != null) {
            scores[root] = rootScore;
        }
    }

    private static int deduplicateSortedTerms(BytesRef[] terms, @Nullable float[] scores, int count) {
        int out = 0;
        BytesRef current = terms[0];
        float maxScore = scores != null ? scores[0] : 0.0f;
        for (int i = 1; i < count; i++) {
            if (terms[i].equals(current)) {
                if (scores != null && scores[i] > maxScore) {
                    maxScore = scores[i];
                }
            } else {
                terms[out] = current;
                if (scores != null) {
                    scores[out] = maxScore;
                }
                out++;
                current = terms[i];
                maxScore = scores != null ? scores[i] : 0.0f;
            }
        }
        terms[out] = current;
        if (scores != null) {
            scores[out] = maxScore;
        }
        return out + 1;
    }

    static int firstTermInRange(BytesRef[] sortedTerms, int count, BytesRef min, BytesRef max) {
        if (count <= 0 || min.compareTo(max) > 0 || sortedTerms[count - 1].compareTo(min) < 0 || sortedTerms[0].compareTo(max) > 0) {
            return count;
        }
        if (sortedTerms[0].compareTo(min) >= 0) {
            return 0;
        }
        int pos = Arrays.binarySearch(sortedTerms, 0, count, min);
        int first = pos >= 0 ? pos : -pos - 1;
        return sortedTerms[first].compareTo(max) <= 0 ? first : count;
    }

    static int firstTargetInRange(long[] ids, int start, int end, long min, long max) {
        if (start >= end || min > max || ids[end - 1] < min || ids[start] > max) {
            return end;
        }
        if (ids[start] >= min) {
            return start;
        }
        int pos = Arrays.binarySearch(ids, start, end, min);
        int first = pos >= 0 ? pos : -pos - 1;
        return ids[first] <= max ? first : end;
    }

    private static boolean strictlyIncreasing(int[] docs, int count) {
        for (int i = 1; i < count; i++) {
            if (docs[i] <= docs[i - 1]) {
                return false;
            }
        }
        return true;
    }

    private static int sortAndDeduplicateDocsOnly(int[] docs, int count) {
        if (strictlyIncreasing(docs, count)) {
            return count;
        }
        Arrays.sort(docs, 0, count);
        int out = 0;
        int currentDoc = docs[0];
        for (int i = 1; i < count; i++) {
            if (docs[i] != currentDoc) {
                docs[out++] = currentDoc;
                currentDoc = docs[i];
            }
        }
        docs[out++] = currentDoc;
        return out;
    }

    private static int sortAndDeduplicateDocMatches(int[] docs, float[] scores, int count) {
        if (strictlyIncreasing(docs, count)) {
            return count;
        }
        sortByDocId(docs, scores, count);
        int out = 0;
        int currentDoc = docs[0];
        float maxScore = scores[0];
        for (int i = 1; i < count; i++) {
            if (docs[i] == currentDoc) {
                if (scores[i] > maxScore) {
                    maxScore = scores[i];
                }
            } else {
                docs[out] = currentDoc;
                scores[out] = maxScore;
                out++;
                currentDoc = docs[i];
                maxScore = scores[i];
            }
        }
        docs[out] = currentDoc;
        scores[out] = maxScore;
        return out + 1;
    }

    private static void sortByDocId(int[] docs, float[] scores, int count) {
        if (count <= 32) {
            for (int i = 1; i < count; i++) {
                int keyDoc = docs[i];
                float keyScore = scores[i];
                int j = i - 1;
                while (j >= 0 && docs[j] > keyDoc) {
                    docs[j + 1] = docs[j];
                    scores[j + 1] = scores[j];
                    j--;
                }
                docs[j + 1] = keyDoc;
                scores[j + 1] = keyScore;
            }
            return;
        }
        for (int i = (count >>> 1) - 1; i >= 0; i--) {
            siftDown(docs, scores, i, count);
        }
        for (int end = count - 1; end > 0; end--) {
            int tmpDoc = docs[0];
            docs[0] = docs[end];
            docs[end] = tmpDoc;
            float tmpScore = scores[0];
            scores[0] = scores[end];
            scores[end] = tmpScore;
            siftDown(docs, scores, 0, end);
        }
    }

    private static void siftDown(int[] docs, float[] scores, int root, int heapSize) {
        int rootDoc = docs[root];
        float rootScore = scores[root];
        int half = heapSize >>> 1;
        while (root < half) {
            int child = (root << 1) + 1;
            int right = child + 1;
            if (right < heapSize && docs[right] > docs[child]) {
                child = right;
            }
            if (rootDoc >= docs[child]) {
                break;
            }
            docs[root] = docs[child];
            scores[root] = scores[child];
            root = child;
        }
        docs[root] = rootDoc;
        scores[root] = rootScore;
    }

    private static final int BLOCK_SHIFT = 6;
    private static final int BLOCK_SIZE = 1 << BLOCK_SHIFT;

    private static float sanitizeBoost(float queryBoost, float weightBoost) {
        if (Float.isNaN(queryBoost) || Float.isNaN(weightBoost) || weightBoost <= 0.0f || queryBoost <= 0.0f) {
            return 0.0f;
        }
        if (Float.isInfinite(weightBoost) || Float.isInfinite(queryBoost)) {
            return Float.MAX_VALUE;
        }
        float prod = queryBoost * weightBoost;
        if (Float.isFinite(prod)) {
            return prod;
        }
        return Float.MAX_VALUE;
    }

    private static float sanitizeMultipliedScore(float baseScore, float effectiveBoost) {
        if (Float.isFinite(baseScore) == false || baseScore <= 0.0f || effectiveBoost <= 0.0f) {
            return 0.0f;
        }
        float score = baseScore * effectiveBoost;
        if (Float.isFinite(score)) {
            return score > 0.0f ? score : 0.0f;
        }
        return Float.MAX_VALUE;
    }

    private static float[] buildSuffixMax(float[] scores, int count) {
        float[] suffixMax = new float[count];
        float runningMax = 0.0f;
        for (int i = count - 1; i >= 0; i--) {
            if (scores[i] > runningMax) {
                runningMax = scores[i];
            }
            suffixMax[i] = runningMax;
        }
        return suffixMax;
    }

    private static float[] buildBlockMax(float[] scores, int count) {
        int numBlocks = (count + BLOCK_SIZE - 1) >>> BLOCK_SHIFT;
        float[] blockMax = new float[numBlocks];
        for (int b = 0; b < numBlocks; b++) {
            int from = b << BLOCK_SHIFT;
            int to = Math.min(count, from + BLOCK_SIZE);
            float max = 0.0f;
            for (int i = from; i < to; i++) {
                if (scores[i] > max) {
                    max = scores[i];
                }
            }
            blockMax[b] = max;
        }
        return blockMax;
    }

    @Override
    public void visit(QueryVisitor visitor) {
        if (visitor.acceptField(idField)) {
            visitor.visitLeaf(this);
        }
    }

    @Override
    public String toString(String field) {
        StringBuilder sb = new StringBuilder("ExternalSliceQuery(");
        sb.append("id_field=").append(idField);
        if (lookupMode != LookupMode.LONG_POINT) {
            sb.append(", mode=").append(lookupMode);
        }
        sb.append(", slice_size=").append(end - start);
        if (boost != 1.0f) {
            sb.append(", boost=").append(boost);
        }
        sb.append(')');
        return sb.toString();
    }

    @Override
    public boolean equals(Object obj) {
        if (sameClassAs(obj) == false) {
            return false;
        }
        ExternalSliceQuery other = (ExternalSliceQuery) obj;
        return Objects.equals(idField, other.idField)
            && lookupMode == other.lookupMode
            && Objects.equals(keywordNormalizer, other.keywordNormalizer)
            && Float.floatToIntBits(boost) == Float.floatToIntBits(other.boost)
            && (end - start) == (other.end - other.start)
            && Arrays.equals(ids, start, end, other.ids, other.start, other.end)
            && Arrays.equals(scores, start, end, other.scores, other.start, other.end);
    }

    @Override
    public int hashCode() {
        int h = classHash();
        h = 31 * h + idField.hashCode();
        h = 31 * h + lookupMode.hashCode();
        h = 31 * h + Objects.hashCode(keywordNormalizer);
        h = 31 * h + Float.floatToIntBits(boost);
        for (int i = start; i < end; i++) {
            h = 31 * h + Long.hashCode(ids[i]);
            h = 31 * h + Float.floatToIntBits(scores[i]);
        }
        return h;
    }

    private static final class SegmentMatchCollector implements PointValues.IntersectVisitor {

        private final long[] targetIds;
        private final float[] targetScores;
        private final int start;
        private final int end;
        private final long sliceMinTarget;
        private final long sliceMaxTarget;
        private final float effectiveBoost;
        private final boolean needsScores;

        private long leafMin = Long.MAX_VALUE;
        private long leafMax = Long.MIN_VALUE;
        private int leafLo;
        private int leafHi;
        private long leafSingleTarget = -1L;

        int[] matchDocs;
        float[] matchScores;
        int matchCount;

        SegmentMatchCollector(long[] targetIds, float[] targetScores, int start, int end, float effectiveBoost, boolean needsScores) {
            this.targetIds = targetIds;
            this.targetScores = targetScores;
            this.start = start;
            this.end = end;
            this.sliceMinTarget = targetIds[start];
            this.sliceMaxTarget = targetIds[end - 1];
            this.effectiveBoost = effectiveBoost;
            this.needsScores = needsScores;
            int initialCapacity = Math.min(Math.max(8, end - start), 256);
            this.matchDocs = new int[initialCapacity];
            this.matchScores = needsScores ? new float[initialCapacity] : null;
        }

        @Override
        public void visit(int docID) {
            throw new UnsupportedOperationException("CELL_INSIDE_QUERY is never returned by ExternalSliceQuery");
        }

        @Override
        public void visit(int docID, byte[] packedValue) {
            long val = LongPoint.decodeDimension(packedValue, 0);
            int idx = findTargetIndex(val);
            if (idx >= 0) {
                recordMatch(docID, idx);
            }
        }

        @Override
        public void visit(DocIdSetIterator iterator, byte[] packedValue) throws IOException {
            long val = LongPoint.decodeDimension(packedValue, 0);
            int idx = findTargetIndex(val);
            if (idx >= 0) {
                float score = needsScores ? sanitizeMultipliedScore(targetScores[idx], effectiveBoost) : 0.0f;
                int docID;
                while ((docID = iterator.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
                    recordMatchWithScore(docID, score);
                }
            }
        }

        private int findTargetIndex(long val) {
            if (val < sliceMinTarget || val > sliceMaxTarget) {
                return -1;
            }
            if (val >= leafMin && val <= leafMax) {
                if (leafSingleTarget >= 0L) {
                    return val == leafSingleTarget ? leafLo : -1;
                }
                int lo = leafLo;
                int hi = leafHi;
                if (hi - lo <= 8) {
                    for (int i = lo; i < hi; i++) {
                        long tid = targetIds[i];
                        if (val <= tid) {
                            return val == tid ? i : -1;
                        }
                    }
                    return -1;
                }
                return Arrays.binarySearch(targetIds, lo, hi, val);
            }
            return Arrays.binarySearch(targetIds, start, end, val);
        }

        private void recordMatch(int docID, int targetIdx) {
            float score = needsScores ? sanitizeMultipliedScore(targetScores[targetIdx], effectiveBoost) : 0.0f;
            recordMatchWithScore(docID, score);
        }

        private void recordMatchWithScore(int docID, float score) {
            if (matchCount == matchDocs.length) {
                matchDocs = ArrayUtil.grow(matchDocs);
                if (needsScores) {
                    matchScores = ArrayUtil.grow(matchScores);
                }
            }
            matchDocs[matchCount] = docID;
            if (needsScores) {
                matchScores[matchCount] = score;
            }
            matchCount++;
        }

        @Override
        public PointValues.Relation compare(byte[] minPackedValue, byte[] maxPackedValue) {
            long min = LongPoint.decodeDimension(minPackedValue, 0);
            long max = LongPoint.decodeDimension(maxPackedValue, 0);
            if (min > max || sliceMaxTarget < min || sliceMinTarget > max) {
                return PointValues.Relation.CELL_OUTSIDE_QUERY;
            }
            int lo;
            if (sliceMinTarget >= min) {
                lo = start;
            } else {
                int pos = Arrays.binarySearch(targetIds, start, end, min);
                lo = pos >= 0 ? pos : -(pos + 1);
                if (lo >= end || targetIds[lo] > max) {
                    return PointValues.Relation.CELL_OUTSIDE_QUERY;
                }
            }
            int hi;
            if (sliceMaxTarget <= max) {
                hi = end;
            } else if (end - lo <= 8) {
                hi = lo + 1;
                while (hi < end && targetIds[hi] <= max) {
                    hi++;
                }
            } else {
                int pos = Arrays.binarySearch(targetIds, lo + 1, end, max);
                hi = pos >= 0 ? pos + 1 : -(pos + 1);
            }
            leafMin = min;
            leafMax = max;
            leafLo = lo;
            leafHi = hi;
            leafSingleTarget = (hi - lo == 1) ? targetIds[lo] : -1L;
            return PointValues.Relation.CELL_CROSSES_QUERY;
        }
    }

    private static final class ExternalSliceNoScoreScorer extends Scorer {

        private final int[] matchDocs;
        private final int count;
        private int index = -1;

        private final DocIdSetIterator iterator = new DocIdSetIterator() {
            @Override
            public int docID() {
                if (index < 0) {
                    return -1;
                }
                if (index >= count) {
                    return NO_MORE_DOCS;
                }
                return matchDocs[index];
            }

            @Override
            public int nextDoc() {
                index++;
                return index < count ? matchDocs[index] : NO_MORE_DOCS;
            }

            @Override
            public int advance(int target) {
                if (index >= count) {
                    return NO_MORE_DOCS;
                }
                int lo = Math.max(index + 1, 0);
                int pos = Arrays.binarySearch(matchDocs, lo, count, target);
                index = pos >= 0 ? pos : -(pos + 1);
                return index < count ? matchDocs[index] : NO_MORE_DOCS;
            }

            @Override
            public long cost() {
                return count;
            }
        };

        ExternalSliceNoScoreScorer(int[] matchDocs, int count) {
            this.matchDocs = matchDocs;
            this.count = count;
        }

        @Override
        public int docID() {
            return iterator.docID();
        }

        @Override
        public DocIdSetIterator iterator() {
            return iterator;
        }

        @Override
        public float score() {
            return 0.0f;
        }

        @Override
        public float getMaxScore(int upTo) {
            return 0.0f;
        }
    }

    private static final class ExternalSliceScorer extends Scorer {

        private final int[] matchDocs;
        private final float[] matchScores;
        private final float[] suffixMax;
        private final float[] blockMax;
        private final int count;
        private int index = -1;
        private int shallowIndex = 0;

        private final DocIdSetIterator iterator = new DocIdSetIterator() {
            @Override
            public int docID() {
                if (index < 0) {
                    return -1;
                }
                if (index >= count) {
                    return NO_MORE_DOCS;
                }
                return matchDocs[index];
            }

            @Override
            public int nextDoc() {
                index++;
                if (index > shallowIndex) {
                    shallowIndex = index;
                }
                return index < count ? matchDocs[index] : NO_MORE_DOCS;
            }

            @Override
            public int advance(int target) {
                if (index >= count) {
                    return NO_MORE_DOCS;
                }
                int lo = Math.max(index + 1, 0);
                int pos = Arrays.binarySearch(matchDocs, lo, count, target);
                index = pos >= 0 ? pos : -(pos + 1);
                if (index > shallowIndex) {
                    shallowIndex = index;
                }
                return index < count ? matchDocs[index] : NO_MORE_DOCS;
            }

            @Override
            public long cost() {
                return count;
            }
        };

        ExternalSliceScorer(int[] matchDocs, float[] matchScores, float[] suffixMax, float[] blockMax, int count) {
            this.matchDocs = matchDocs;
            this.matchScores = matchScores;
            this.suffixMax = suffixMax;
            this.blockMax = blockMax;
            this.count = count;
        }

        @Override
        public int docID() {
            return iterator.docID();
        }

        @Override
        public DocIdSetIterator iterator() {
            return iterator;
        }

        @Override
        public float score() {
            return matchScores[index];
        }

        @Override
        public int advanceShallow(int target) {
            if (index >= count) {
                return DocIdSetIterator.NO_MORE_DOCS;
            }
            int lo = Math.max(0, index);
            int pos = Arrays.binarySearch(matchDocs, lo, count, target);
            shallowIndex = pos >= 0 ? pos : -(pos + 1);
            if (shallowIndex >= count) {
                return DocIdSetIterator.NO_MORE_DOCS;
            }
            int blockEndIdx = Math.min(count - 1, ((shallowIndex >>> BLOCK_SHIFT) + 1) * BLOCK_SIZE - 1);
            if (blockEndIdx == count - 1) {
                return DocIdSetIterator.NO_MORE_DOCS;
            }
            return Math.max(target, matchDocs[blockEndIdx]);
        }

        @Override
        public float getMaxScore(int upTo) {
            if (index >= count) {
                return 0.0f;
            }
            int fromIdx = Math.max(Math.max(0, index), shallowIndex);
            if (fromIdx >= count || matchDocs[fromIdx] > upTo) {
                return 0.0f;
            }
            if (upTo >= matchDocs[count - 1]) {
                return suffixMax[fromIdx];
            }
            int pos = Arrays.binarySearch(matchDocs, fromIdx, count, upTo);
            int toIdx = pos >= 0 ? pos : (-(pos + 1)) - 1;
            if (toIdx < fromIdx) {
                return 0.0f;
            }
            int startBlock = fromIdx >>> BLOCK_SHIFT;
            int endBlock = toIdx >>> BLOCK_SHIFT;
            if (startBlock == endBlock) {
                int blockStart = startBlock << BLOCK_SHIFT;
                int blockEnd = Math.min(count - 1, blockStart + BLOCK_SIZE - 1);
                if (fromIdx == blockStart && toIdx == blockEnd) {
                    return blockMax[startBlock];
                }
                float max = 0.0f;
                for (int i = fromIdx; i <= toIdx; i++) {
                    if (matchScores[i] > max) {
                        max = matchScores[i];
                    }
                }
                return max;
            }
            float max = 0.0f;
            int firstBlockEnd = ((startBlock + 1) << BLOCK_SHIFT) - 1;
            if (fromIdx == (startBlock << BLOCK_SHIFT)) {
                max = blockMax[startBlock];
            } else {
                for (int i = fromIdx; i <= firstBlockEnd; i++) {
                    if (matchScores[i] > max) {
                        max = matchScores[i];
                    }
                }
            }
            for (int b = startBlock + 1; b < endBlock; b++) {
                if (blockMax[b] > max) {
                    max = blockMax[b];
                }
            }
            int lastBlockStart = endBlock << BLOCK_SHIFT;
            int lastBlockEnd = Math.min(count - 1, lastBlockStart + BLOCK_SIZE - 1);
            if (toIdx == lastBlockEnd) {
                if (blockMax[endBlock] > max) {
                    max = blockMax[endBlock];
                }
            } else {
                for (int i = lastBlockStart; i <= toIdx; i++) {
                    if (matchScores[i] > max) {
                        max = matchScores[i];
                    }
                }
            }
            return max;
        }
    }
}
