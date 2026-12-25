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

import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.elasticsearch.core.Nullable;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

/**
 * Extracts candidate {@code long} document IDs for a shard rescore window directly from Lucene's
 * off-heap {@link SortedNumericDocValues} without touching stored fields or allocating per-doc strings.
 */
public final class ShardDocIdExtractor {

    private ShardDocIdExtractor() {}

    /**
     * Extracted candidate window ready for external rescoring.
     *
     * <p>Documents lacking a value in {@code idField} are omitted from {@link #ids()} so zero wire
     * bytes are wasted on them; {@link #rpcToWindowIndex()} maps each positional RPC entry back to
     * its {@code 0 .. windowCount - 1} slot in {@code topDocs.scoreDocs}.
     */
    public record ExtractedWindow(
        int windowCount,
        long[] ids,
        @Nullable float[] docScores,
        int[] rpcToWindowIndex,
        boolean[] missingDocValue
    ) {
        public boolean hasAnyIds() {
            return ids.length > 0;
        }
    }

    public static ExtractedWindow extract(
        TopDocs topDocs,
        int windowSize,
        IndexSearcher searcher,
        String idField,
        boolean includeScores,
        @Nullable Runnable cancellationChecker
    ) throws IOException {
        ScoreDoc[] scoreDocs = topDocs.scoreDocs;
        int windowCount = Math.min(windowSize, scoreDocs.length);
        if (windowCount <= 0) {
            return new ExtractedWindow(0, new long[0], includeScores ? new float[0] : null, new int[0], new boolean[0]);
        }

        // Pack (globalDocId << 32) | windowIndex so a single primitive sort orders all hits by
        // segment and ascending segment-local docId with zero boxed objects.
        long[] packed = new long[windowCount];
        for (int i = 0; i < windowCount; i++) {
            packed[i] = (((long) scoreDocs[i].doc) << 32) | (i & 0xFFFF_FFFFL);
        }
        Arrays.sort(packed);

        List<LeafReaderContext> leaves = searcher.getIndexReader().leaves();
        long[] windowIds = new long[windowCount];
        boolean[] missingDocValue = new boolean[windowCount];
        Arrays.fill(missingDocValue, true);

        int leafIdx = 0;
        int pos = 0;
        int presentCount = 0;
        while (pos < windowCount) {
            if (cancellationChecker != null) {
                cancellationChecker.run();
            }
            int firstGlobalDoc = (int) (packed[pos] >>> 32);
            leafIdx = ReaderUtil.subIndex(firstGlobalDoc, leaves);
            LeafReaderContext leaf = leaves.get(leafIdx);
            int docBase = leaf.docBase;
            int docEnd = docBase + leaf.reader().maxDoc();

            SortedNumericDocValues dv = DocValues.getSortedNumeric(leaf.reader(), idField);
            while (pos < windowCount) {
                int globalDoc = (int) (packed[pos] >>> 32);
                if (globalDoc >= docEnd) {
                    break;
                }
                int windowIdx = (int) packed[pos];
                int segDoc = globalDoc - docBase;
                if (dv.advanceExact(segDoc)) {
                    int valueCount = dv.docValueCount();
                    if (valueCount > 1) {
                        throw new IllegalStateException(
                            "external_rescore id_field ["
                                + idField
                                + "] must be single-valued, found ["
                                + valueCount
                                + "] values on doc ["
                                + globalDoc
                                + "]"
                        );
                    }
                    if (valueCount == 1) {
                        windowIds[windowIdx] = dv.nextValue();
                        missingDocValue[windowIdx] = false;
                        presentCount++;
                    }
                }
                pos++;
            }
        }

        long[] rpcIds = new long[presentCount];
        float[] rpcDocScores = includeScores ? new float[presentCount] : null;
        int[] rpcToWindowIndex = new int[presentCount];
        int out = 0;
        for (int i = 0; i < windowCount; i++) {
            if (missingDocValue[i] == false) {
                rpcIds[out] = windowIds[i];
                if (rpcDocScores != null) {
                    rpcDocScores[out] = scoreDocs[i].score;
                }
                rpcToWindowIndex[out] = i;
                out++;
            }
        }
        return new ExtractedWindow(windowCount, rpcIds, rpcDocScores, rpcToWindowIndex, missingDocValue);
    }

    @Nullable
    public static Long extractSingleDocId(int globalDocId, IndexSearcher searcher, String idField) throws IOException {
        List<LeafReaderContext> leaves = searcher.getIndexReader().leaves();
        if (leaves.isEmpty()) {
            return null;
        }
        int leafIdx = ReaderUtil.subIndex(globalDocId, leaves);
        LeafReaderContext leaf = leaves.get(leafIdx);
        int segDoc = globalDocId - leaf.docBase;
        if (segDoc < 0 || segDoc >= leaf.reader().maxDoc()) {
            return null;
        }
        SortedNumericDocValues dv = DocValues.getSortedNumeric(leaf.reader(), idField);
        if (dv.advanceExact(segDoc) == false) {
            return null;
        }
        int valueCount = dv.docValueCount();
        if (valueCount > 1) {
            throw new IllegalStateException(
                "external_rescore id_field ["
                    + idField
                    + "] must be single-valued, found ["
                    + valueCount
                    + "] values on doc ["
                    + globalDocId
                    + "]"
            );
        }
        return valueCount == 1 ? dv.nextValue() : null;
    }
}
