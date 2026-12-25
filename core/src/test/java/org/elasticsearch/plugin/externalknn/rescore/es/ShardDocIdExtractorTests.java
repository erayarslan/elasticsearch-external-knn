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

import org.apache.lucene.document.Document;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.elasticsearch.test.ESTestCase;

/**
 * Unit tests for {@link ShardDocIdExtractor} covering multi-segment {@code long} {@code doc_values}
 * extraction, sparse missing values, and fail-fast rejection of multi-valued fields.
 */
public class ShardDocIdExtractorTests extends ESTestCase {

    public void testMultiSegmentExtractionAndSparseMissing() throws Exception {
        try (ByteBuffersDirectory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                // Segment 0: doc 0 -> 100, doc 1 -> missing, doc 2 -> -42 (signed int64)
                Document d0 = new Document();
                d0.add(new NumericDocValuesField("doc_id", 100L));
                writer.addDocument(d0);

                writer.addDocument(new Document()); // doc 1 missing doc_id

                Document d2 = new Document();
                d2.add(new NumericDocValuesField("doc_id", -42L));
                writer.addDocument(d2);
                writer.commit();

                // Segment 1: doc 3 -> 9_000_000_000_001L, doc 4 -> 500
                Document d3 = new Document();
                d3.add(new NumericDocValuesField("doc_id", 9_000_000_000_001L));
                writer.addDocument(d3);

                Document d4 = new Document();
                d4.add(new NumericDocValuesField("doc_id", 500L));
                writer.addDocument(d4);
                writer.commit();
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = new IndexSearcher(reader);
                // Intentionally unsorted global docIds in TopDocs window (simulating BM25 score order)
                ScoreDoc[] hits = new ScoreDoc[] {
                    new ScoreDoc(3, 10.0f),
                    new ScoreDoc(1, 8.0f),  // missing doc_id
                    new ScoreDoc(0, 6.0f),
                    new ScoreDoc(2, 4.0f),
                    new ScoreDoc(4, 2.0f)   // outside windowSize=4
                };
                TopDocs topDocs = new TopDocs(new TotalHits(5, TotalHits.Relation.EQUAL_TO), hits);

                ShardDocIdExtractor.ExtractedWindow extracted = ShardDocIdExtractor.extract(
                    topDocs, 4, searcher, "doc_id", true, null
                );

                assertEquals(4, extracted.windowCount());
                // Preserves original TopDocs window order for present docs (index 0, 2, 3 -> ids 9000000000001, 100, -42)
                assertArrayEquals(new long[] { 9_000_000_000_001L, 100L, -42L }, extracted.ids());
                assertArrayEquals(new float[] { 10.0f, 6.0f, 4.0f }, extracted.docScores(), 0.0f);
                assertArrayEquals(new int[] { 0, 2, 3 }, extracted.rpcToWindowIndex());
                assertFalse(extracted.missingDocValue()[0]);
                assertTrue(extracted.missingDocValue()[1]);
                assertFalse(extracted.missingDocValue()[2]);
                assertFalse(extracted.missingDocValue()[3]);

                assertEquals(Long.valueOf(9_000_000_000_001L), ShardDocIdExtractor.extractSingleDocId(3, searcher, "doc_id"));
                assertNull(ShardDocIdExtractor.extractSingleDocId(1, searcher, "doc_id"));
            }
        }
    }

    public void testMultiValuedLongFieldRejected() throws Exception {
        try (ByteBuffersDirectory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                Document d0 = new Document();
                d0.add(new SortedNumericDocValuesField("doc_id", 10L));
                d0.add(new SortedNumericDocValuesField("doc_id", 20L));
                writer.addDocument(d0);
                writer.commit();
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = new IndexSearcher(reader);
                TopDocs topDocs = new TopDocs(
                    new TotalHits(1, TotalHits.Relation.EQUAL_TO),
                    new ScoreDoc[] { new ScoreDoc(0, 5.0f) }
                );
                IllegalStateException ex = expectThrows(
                    IllegalStateException.class,
                    () -> ShardDocIdExtractor.extract(topDocs, 10, searcher, "doc_id", false, null)
                );
                assertTrue(ex.getMessage().contains("single-valued"));
            }
        }
    }
}
