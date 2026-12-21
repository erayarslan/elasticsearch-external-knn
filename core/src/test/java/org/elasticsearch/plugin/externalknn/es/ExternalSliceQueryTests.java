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

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenFilter;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.core.KeywordTokenizer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopScoreDocCollectorManager;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.index.analysis.AnalyzerScope;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class ExternalSliceQueryTests extends ESTestCase {

    public void testBkdIntersectionScoringBoostAndNotCacheable() throws Exception {
        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                // Segment 1: ext_id 0..49
                for (long extId = 0; extId < 50; extId++) {
                    Document doc = new Document();
                    doc.add(new LongPoint("ext_id", extId));
                    doc.add(new StoredField("ext_id_stored", extId));
                    writer.addDocument(doc);
                }
                writer.commit();
                // Segment 2: ext_id 100..149
                for (long extId = 100; extId < 150; extId++) {
                    Document doc = new Document();
                    doc.add(new LongPoint("ext_id", extId));
                    doc.add(new StoredField("ext_id_stored", extId));
                    writer.addDocument(doc);
                }
                writer.commit();
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = new IndexSearcher(reader);
                // Backing arrays hold extra elements outside slice [1, 4) to prove slicing is strict
                long[] ids = new long[] { 1L, 10L, 42L, 125L, 999L };
                float[] scores = new float[] { 9.9f, 0.35f, 0.95f, 0.70f, 8.8f };

                ExternalSliceQuery query = new ExternalSliceQuery("ext_id", ids, scores, 1, 4, 1.0f);
                Weight weight = searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE, 1.0f);

                // Must never be cacheable in IndicesQueryCache
                for (LeafReaderContext leaf : reader.leaves()) {
                    assertFalse("ExternalSliceQuery must never be cacheable", weight.isCacheable(leaf));
                }

                TopDocs topDocs = searcher.search(query, 10);
                assertThat(topDocs.totalHits.value(), equalTo(3L));

                // Ordered descending by score: 42 (0.95), 125 (0.70), 10 (0.35)
                assertThat(
                    reader.storedFields().document(topDocs.scoreDocs[0].doc).getField("ext_id_stored").numericValue().longValue(),
                    equalTo(42L)
                );
                assertThat((double) topDocs.scoreDocs[0].score, closeTo(0.95, 1e-6));

                assertThat(
                    reader.storedFields().document(topDocs.scoreDocs[1].doc).getField("ext_id_stored").numericValue().longValue(),
                    equalTo(125L)
                );
                assertThat((double) topDocs.scoreDocs[1].score, closeTo(0.70, 1e-6));

                assertThat(
                    reader.storedFields().document(topDocs.scoreDocs[2].doc).getField("ext_id_stored").numericValue().longValue(),
                    equalTo(10L)
                );
                assertThat((double) topDocs.scoreDocs[2].score, closeTo(0.35, 1e-6));

                // Verify BoostQuery multiplies scores cleanly
                TopDocs boosted = searcher.search(new BoostQuery(query, 2.0f), 10);
                assertThat((double) boosted.scoreDocs[0].score, closeTo(1.90, 1e-6));
                assertThat((double) boosted.scoreDocs[1].score, closeTo(1.40, 1e-6));
                assertThat((double) boosted.scoreDocs[2].score, closeTo(0.70, 1e-6));

                // Verify direct query boost
                ExternalSliceQuery directBoost = new ExternalSliceQuery("ext_id", ids, scores, 1, 4, 2.5f);
                TopDocs directBoostDocs = searcher.search(directBoost, 10);
                assertThat((double) directBoostDocs.scoreDocs[0].score, closeTo(0.95 * 2.5, 1e-5));

                // Verify explain for matching and non-matching docs
                Explanation matchExpl = searcher.explain(query, topDocs.scoreDocs[0].doc);
                assertTrue(matchExpl.isMatch());
                assertThat((double) matchExpl.getValue().floatValue(), closeTo(0.95, 1e-6));

                int nonMatchDoc = findDocByExtId(reader, 2L);
                Explanation noMatchExpl = searcher.explain(query, nonMatchDoc);
                assertFalse(noMatchExpl.isMatch());
            }
        }
    }

    public void testBkdCellPruningAndScorerAdvanceAndMaxScore() throws Exception {
        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                // Insert 2000 docs so BKD tree has multiple leaf blocks (> 512 points per block)
                for (long extId = 0; extId < 2000; extId++) {
                    Document doc = new Document();
                    doc.add(new LongPoint("ext_id", extId));
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
                writer.commit();
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                LeafReader rawLeaf = reader.leaves().get(0).reader();
                AtomicInteger visitedLeafBlocks = new AtomicInteger();

                LeafReader countingLeaf = new FilterLeafReader(rawLeaf) {
                    @Override
                    public PointValues getPointValues(String field) throws IOException {
                        PointValues delegate = super.getPointValues(field);
                        if (delegate == null) {
                            return null;
                        }
                        return new PointValues() {
                            @Override
                            public PointTree getPointTree() throws IOException {
                                PointTree delegateTree = delegate.getPointTree();
                                return new PointTree() {
                                    @Override
                                    public PointTree clone() {
                                        return delegateTree.clone();
                                    }

                                    @Override
                                    public boolean moveToChild() throws IOException {
                                        return delegateTree.moveToChild();
                                    }

                                    @Override
                                    public boolean moveToSibling() throws IOException {
                                        return delegateTree.moveToSibling();
                                    }

                                    @Override
                                    public boolean moveToParent() throws IOException {
                                        return delegateTree.moveToParent();
                                    }

                                    @Override
                                    public byte[] getMinPackedValue() {
                                        return delegateTree.getMinPackedValue();
                                    }

                                    @Override
                                    public byte[] getMaxPackedValue() {
                                        return delegateTree.getMaxPackedValue();
                                    }

                                    @Override
                                    public long size() {
                                        return delegateTree.size();
                                    }

                                    @Override
                                    public void visitDocIDs(IntersectVisitor visitor) throws IOException {
                                        delegateTree.visitDocIDs(visitor);
                                    }

                                    @Override
                                    public void visitDocValues(IntersectVisitor visitor) throws IOException {
                                        visitedLeafBlocks.incrementAndGet();
                                        delegateTree.visitDocValues(visitor);
                                    }
                                };
                            }

                            @Override
                            public byte[] getMinPackedValue() throws IOException {
                                return delegate.getMinPackedValue();
                            }

                            @Override
                            public byte[] getMaxPackedValue() throws IOException {
                                return delegate.getMaxPackedValue();
                            }

                            @Override
                            public int getNumDimensions() throws IOException {
                                return delegate.getNumDimensions();
                            }

                            @Override
                            public int getNumIndexDimensions() throws IOException {
                                return delegate.getNumIndexDimensions();
                            }

                            @Override
                            public int getBytesPerDimension() throws IOException {
                                return delegate.getBytesPerDimension();
                            }

                            @Override
                            public long size() {
                                return delegate.size();
                            }

                            @Override
                            public int getDocCount() {
                                return delegate.getDocCount();
                            }
                        };
                    }

                    @Override
                    public CacheHelper getCoreCacheHelper() {
                        return null;
                    }

                    @Override
                    public CacheHelper getReaderCacheHelper() {
                        return null;
                    }
                };

                // Target 3 IDs concentrated in one narrow range -> BKD tree must prune the other 3 leaf blocks!
                long[] ids = new long[] { 10L, 12L, 15L };
                float[] scores = new float[] { 0.4f, 0.9f, 0.6f };
                ExternalSliceQuery query = new ExternalSliceQuery("ext_id", ids, scores, 0, 3);
                IndexSearcher searcher = new IndexSearcher(countingLeaf);
                Weight weight = searcher.createWeight(query, ScoreMode.COMPLETE, 1.0f);
                Scorer scorer = weight.scorer(countingLeaf.getContext());
                assertNotNull(scorer);
                assertThat("Expected BKD pruning to visit only 1 leaf block out of 4", visitedLeafBlocks.get(), equalTo(1));

                // Test getMaxScore and advance
                assertThat((double) scorer.getMaxScore(Integer.MAX_VALUE), closeTo(0.9, 1e-6));
                int first = scorer.iterator().nextDoc();
                assertThat(first, equalTo(10));
                assertThat((double) scorer.score(), closeTo(0.4, 1e-6));
                assertThat((double) scorer.getMaxScore(10), closeTo(0.4, 1e-6));
                assertThat((double) scorer.getMaxScore(15), closeTo(0.9, 1e-6));

                // Advance past doc 12 directly to doc 15
                int advanced = scorer.iterator().advance(14);
                assertThat(advanced, equalTo(15));
                assertThat((double) scorer.score(), closeTo(0.6, 1e-6));
                assertThat((double) scorer.getMaxScore(Integer.MAX_VALUE), closeTo(0.6, 1e-6));

                assertThat(scorer.iterator().nextDoc(), equalTo(DocIdSetIterator.NO_MORE_DOCS));
                assertThat(scorer.getMaxScore(Integer.MAX_VALUE), equalTo(0.0f));
            }
        }
    }

    public void testMissingFieldEmptySliceAndEqualsHashCodeVisit() throws Exception {
        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                Document doc = new Document();
                doc.add(new LongPoint("other_field", 1L));
                writer.addDocument(doc);
                writer.commit();
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = new IndexSearcher(reader);
                ExternalSliceQuery missingField = new ExternalSliceQuery("ext_id", new long[] { 1L }, new float[] { 1.0f }, 0, 1);
                Weight w = searcher.createWeight(missingField, ScoreMode.COMPLETE, 1.0f);
                assertThat(w.scorer(reader.leaves().get(0)), nullValue());

                ExternalSliceQuery emptySlice = new ExternalSliceQuery("other_field", new long[] { 1L }, new float[] { 1.0f }, 1, 1);
                Weight wEmpty = searcher.createWeight(emptySlice, ScoreMode.COMPLETE, 1.0f);
                assertThat(wEmpty.scorer(reader.leaves().get(0)), nullValue());
            }
        }

        // Two slice queries with different backing arrays but identical logical slices must be equal
        ExternalSliceQuery q1 = new ExternalSliceQuery(
            "ext_id",
            new long[] { 1L, 10L, 20L, 99L },
            new float[] { 0.1f, 0.5f, 0.8f, 0.2f },
            1,
            3,
            1.5f
        );
        ExternalSliceQuery q2 = new ExternalSliceQuery("ext_id", new long[] { 10L, 20L }, new float[] { 0.5f, 0.8f }, 0, 2, 1.5f);
        ExternalSliceQuery q3 = new ExternalSliceQuery("ext_id", new long[] { 10L, 21L }, new float[] { 0.5f, 0.8f }, 0, 2, 1.5f);

        assertThat(q1, equalTo(q2));
        assertThat(q1.hashCode(), equalTo(q2.hashCode()));
        assertThat(q1, not(equalTo(q3)));
        assertTrue(q1.toString("ext_id").contains("ext_id"));

        Set<Query> visited = new HashSet<>();
        q1.visit(new QueryVisitor() {
            @Override
            public void visitLeaf(Query query) {
                visited.add(query);
            }
        });
        assertTrue(visited.contains(q1));

        // Defensive copy & validation in public ExternalSliceQuery constructor
        expectThrows(
            IllegalArgumentException.class,
            () -> new ExternalSliceQuery("ext_id", new long[] { 20L, 10L }, new float[] { 0.5f, 0.8f }, 0, 2)
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new ExternalSliceQuery("ext_id", new long[] { -1L, 10L }, new float[] { 0.5f, 0.8f }, 0, 2)
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new ExternalSliceQuery("ext_id", new long[] { 10L, 20L }, new float[] { Float.NaN, 0.8f }, 0, 2)
        );
        long[] rawIds = new long[] { 10L, 20L };
        float[] rawScores = new float[] { 0.5f, 0.8f };
        ExternalSliceQuery copyCheck = new ExternalSliceQuery("ext_id", rawIds, rawScores, 0, 2);
        rawIds[0] = 999L;
        assertArrayEquals(new long[] { 10L, 20L }, copyCheck.ids());

        // ScoreMode.COMPLETE_NO_SCORES uses lightweight zero-score scorer and matches identically
        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                for (int i = 0; i < 5; i++) {
                    Document d = new Document();
                    d.add(new LongPoint("ext_id", i * 10L));
                    writer.addDocument(d);
                }
                writer.commit();
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = new IndexSearcher(reader);
                ExternalSliceQuery q = new ExternalSliceQuery("ext_id", new long[] { 10L, 30L }, new float[] { 0.5f, 0.9f }, 0, 2);
                Weight noScoreWeight = searcher.createWeight(q, ScoreMode.COMPLETE_NO_SCORES, 1.0f);
                Scorer s = noScoreWeight.scorer(reader.leaves().get(0));
                assertNotNull(s);
                assertThat(s.iterator().nextDoc(), equalTo(1));
                assertThat(s.score(), equalTo(0.0f));
                assertThat(s.iterator().advance(3), equalTo(3));
                assertThat(s.iterator().nextDoc(), equalTo(DocIdSetIterator.NO_MORE_DOCS));
            }
        }
    }

    public void testFirstTargetInRangeBoundaryConditions() {
        long[] ids = new long[] { 10L, 20L, 30L };
        assertEquals(3, ExternalSliceQuery.firstTargetInRange(ids, 0, 3, 0L, 9L));
        assertEquals(3, ExternalSliceQuery.firstTargetInRange(ids, 0, 3, 11L, 19L));
        assertEquals(3, ExternalSliceQuery.firstTargetInRange(ids, 0, 3, 31L, 100L));
        assertEquals(0, ExternalSliceQuery.firstTargetInRange(ids, 0, 3, 0L, 10L));
        assertEquals(0, ExternalSliceQuery.firstTargetInRange(ids, 0, 3, 10L, 10L));
        assertEquals(1, ExternalSliceQuery.firstTargetInRange(ids, 0, 3, 11L, 20L));
        assertEquals(1, ExternalSliceQuery.firstTargetInRange(ids, 0, 3, 20L, 25L));
        assertEquals(2, ExternalSliceQuery.firstTargetInRange(ids, 0, 3, 30L, 100L));
        assertEquals(2, ExternalSliceQuery.firstTargetInRange(ids, 1, 2, 10L, 10L));
        assertEquals(1, ExternalSliceQuery.firstTargetInRange(ids, 1, 2, 20L, 20L));
    }

    public void testLargeMatchSetHeapsortMultiValuedDedupWandBlockMaxAndExtremeBoost() throws Exception {
        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                // Index 200 docs with out-of-order ext_ids (exercises heapsort > 32, ArrayUtil.grow, and 64-doc WAND blocks).
                // Doc 0 also has two ext_id values (both matched) to test multi-valued dedup keeping max score.
                for (int d = 0; d < 200; d++) {
                    Document doc = new Document();
                    long extId = (199L - d) * 10L;
                    doc.add(new LongPoint("ext_id", extId));
                    if (d == 0) {
                        doc.add(new LongPoint("ext_id", 5L)); // second value in same doc
                    }
                    doc.add(new StoredField("doc_num", d));
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
                writer.commit();
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                // 151 sorted targets (0, 5, 10, 20, ..., 1490) matching 150 distinct docs (doc 0 matches both 5 and 1990? Wait: doc 199=0,
                // doc 0=1990)
                int count = 151;
                long[] ids = new long[count];
                float[] scores = new float[count];
                ids[0] = 5L;
                scores[0] = 0.99f; // higher score for doc 0
                for (int i = 1; i < count; i++) {
                    ids[i] = (i - 1) * 10L;
                    scores[i] = (i % 70) / 100.0f + 0.05f;
                }
                // Also include 1990L (doc 0's first value) with a lower score 0.10f to verify dedup keeps 0.99f
                long[] idsWithDoc0 = new long[count + 1];
                float[] scoresWithDoc0 = new float[count + 1];
                System.arraycopy(ids, 0, idsWithDoc0, 0, count);
                System.arraycopy(scores, 0, scoresWithDoc0, 0, count);
                idsWithDoc0[count] = 1990L;
                scoresWithDoc0[count] = 0.10f;
                // Re-sort because 0L < 5L
                ShardPartitioner.PartitionedHits sorted = ShardPartitioner.sortAndDeduplicate(idsWithDoc0, scoresWithDoc0);

                ExternalSliceQuery query = new ExternalSliceQuery("ext_id", sorted.ids(), sorted.scores(), 0, sorted.ids().length);
                IndexSearcher searcher = new IndexSearcher(reader);
                Weight weight = searcher.createWeight(query, ScoreMode.TOP_SCORES, 1.0f);
                Scorer scorer = weight.scorer(reader.leaves().get(0));
                assertNotNull(scorer);

                // Verify strictly increasing docIDs and doc 0 keeps max score 0.99f
                int prevDoc = -1;
                int seen = 0;
                float doc0Score = -1.0f;
                int blockEnd = scorer.advanceShallow(0);
                assertTrue(blockEnd >= 0);
                float firstBlockMax = scorer.getMaxScore(blockEnd);
                assertTrue(firstBlockMax >= 0.99f - 1e-6f);

                for (int d = scorer.iterator().nextDoc(); d != DocIdSetIterator.NO_MORE_DOCS; d = scorer.iterator().nextDoc()) {
                    assertTrue("docIDs must be strictly increasing", d > prevDoc);
                    float s = scorer.score();
                    assertTrue(Float.isFinite(s) && s >= 0.0f);
                    if (d == 0) {
                        doc0Score = s;
                    }
                    // Verify getMaxScore(upTo) is always >= score() for any upTo >= d
                    assertTrue(scorer.getMaxScore(d) >= s - 1e-6f);
                    assertTrue(scorer.getMaxScore(d + 50) >= s - 1e-6f);
                    prevDoc = d;
                    seen++;
                }
                assertThat(seen, equalTo(151));
                assertThat((double) doc0Score, closeTo(0.99, 1e-6));

                // Verify extreme boost clamps overflow to Float.MAX_VALUE instead of +Inf/NaN
                ExternalSliceQuery hugeBoost = new ExternalSliceQuery("ext_id", new long[] { 5L }, new float[] { Float.MAX_VALUE }, 0, 1, 10.0f);
                TopDocs td = searcher.search(hugeBoost, 5);
                assertThat(td.totalHits.value(), equalTo(1L));
                assertTrue(Float.isFinite(td.scoreDocs[0].score));
                assertThat(td.scoreDocs[0].score, equalTo(Float.MAX_VALUE));

                // Verify upstream +Infinity weightBoost clamps effectiveBoost to Float.MAX_VALUE instead of zeroing scores
                ExternalSliceQuery normalQuery = new ExternalSliceQuery("ext_id", new long[] { 5L }, new float[] { 0.5f }, 0, 1, 1.0f);
                Weight infWeight = normalQuery.createWeight(searcher, ScoreMode.COMPLETE, Float.POSITIVE_INFINITY);
                Scorer infScorer = infWeight.scorer(reader.leaves().get(0));
                assertNotNull(infScorer);
                assertTrue(infScorer.iterator().nextDoc() != DocIdSetIterator.NO_MORE_DOCS);
                assertTrue(Float.isFinite(infScorer.score()));
                assertThat(infScorer.score(), equalTo(0.5f * Float.MAX_VALUE));
            }
        }
    }

    public void testEmptyPointValuesDoesNotThrowNpe() throws Exception {
        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                Document doc = new Document();
                doc.add(new LongPoint("ext_id", 1L));
                writer.addDocument(doc);
                writer.commit();
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                LeafReader emptyPointsLeaf = new FilterLeafReader(reader.leaves().get(0).reader()) {
                    @Override
                    public PointValues getPointValues(String field) {
                        return new PointValues() {
                            @Override
                            public PointTree getPointTree() {
                                throw new AssertionError("Should not traverse empty PointValues");
                            }

                            @Override
                            public byte[] getMinPackedValue() {
                                return null;
                            }

                            @Override
                            public byte[] getMaxPackedValue() {
                                return null;
                            }

                            @Override
                            public int getNumDimensions() {
                                return 1;
                            }

                            @Override
                            public int getNumIndexDimensions() {
                                return 1;
                            }

                            @Override
                            public int getBytesPerDimension() {
                                return Long.BYTES;
                            }

                            @Override
                            public long size() {
                                return 0;
                            }

                            @Override
                            public int getDocCount() {
                                return 0;
                            }
                        };
                    }

                    @Override
                    public CacheHelper getCoreCacheHelper() {
                        return null;
                    }

                    @Override
                    public CacheHelper getReaderCacheHelper() {
                        return null;
                    }
                };
                ExternalSliceQuery q = new ExternalSliceQuery("ext_id", new long[] { 1L }, new float[] { 1.0f }, 0, 1);
                IndexSearcher searcher = new IndexSearcher(emptyPointsLeaf);
                assertThat(searcher.createWeight(q, ScoreMode.COMPLETE, 1.0f).scorer(emptyPointsLeaf.getContext()), nullValue());
            }
        }
    }

    public void testLeafNarrowedLookupAcrossSingleSmallAndDenseLeafTargets() throws Exception {
        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                for (long extId = 0; extId < 3000; extId++) {
                    Document doc = new Document();
                    doc.add(new LongPoint("ext_id", extId));
                    doc.add(new StoredField("ext_id_stored", extId));
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
                writer.commit();
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = new IndexSearcher(reader);
                // Leaf 0 (~0..511): 1 target (single-target fast path)
                // Leaf 2 (~1024..1535): 4 targets (<= 8 linear-scan fast path)
                // Leaf 4 (~2048..2559): 12 targets (> 8 leaf-narrowed binary-search path)
                long[] ids = new long[] {
                    42L,
                    1050L,
                    1100L,
                    1200L,
                    1400L,
                    2050L,
                    2060L,
                    2070L,
                    2080L,
                    2090L,
                    2100L,
                    2110L,
                    2120L,
                    2130L,
                    2140L,
                    2150L,
                    2160L };
                float[] scores = new float[ids.length];
                for (int i = 0; i < ids.length; i++) {
                    scores[i] = 0.1f + (i + 1) * 0.05f;
                }
                ExternalSliceQuery query = new ExternalSliceQuery("ext_id", ids, scores, 0, ids.length, 1.0f);
                TopDocs topDocs = searcher.search(query, ids.length + 5);
                assertThat(topDocs.totalHits.value(), equalTo((long) ids.length));

                Set<Long> matchedIds = new HashSet<>();
                for (int i = 0; i < topDocs.scoreDocs.length; i++) {
                    long foundId = reader.storedFields()
                        .document(topDocs.scoreDocs[i].doc)
                        .getField("ext_id_stored")
                        .numericValue()
                        .longValue();
                    matchedIds.add(foundId);
                }
                for (long expected : ids) {
                    assertTrue("Missing expected ext_id=" + expected, matchedIds.contains(expected));
                }
                assertThat((double) topDocs.scoreDocs[0].score, closeTo(scores[scores.length - 1], 1e-6));
            }
        }
    }

    public void testKeywordTermsEnumLookupMultiValuedDeletesBoostCountAndBlockMaxWand() throws Exception {
        // Multi-segment index with StringField (keyword) including 0, lexicographical-vs-numeric ordering traps
        // (1, 2, 10, 100), Long.MAX_VALUE, multi-valued doc, and > 150 docs to exercise Block-Max WAND blocks.
        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                // Segment 1: IDs 0..99 + Long.MAX_VALUE + multi-valued doc carrying both "10" and "100"
                for (long id = 0; id < 100; id++) {
                    Document doc = new Document();
                    doc.add(new StringField("ext_id", Long.toString(id), Field.Store.YES));
                    doc.add(new StoredField("label", "single_" + id));
                    writer.addDocument(doc);
                }
                Document maxDoc = new Document();
                maxDoc.add(new StringField("ext_id", Long.toString(Long.MAX_VALUE), Field.Store.YES));
                maxDoc.add(new StoredField("label", "max_long"));
                writer.addDocument(maxDoc);

                Document multiValued = new Document();
                multiValued.add(new StringField("ext_id", "10", Field.Store.YES));
                multiValued.add(new StringField("ext_id", "100", Field.Store.YES));
                multiValued.add(new StoredField("label", "multi_10_100"));
                writer.addDocument(multiValued);
                writer.commit();

                // Segment 2: IDs 101..250 + a deleted doc (id=42)
                for (long id = 101; id <= 250; id++) {
                    Document doc = new Document();
                    doc.add(new StringField("ext_id", Long.toString(id), Field.Store.YES));
                    doc.add(new StoredField("label", "seg2_" + id));
                    writer.addDocument(doc);
                }
                writer.deleteDocuments(new Term("ext_id", "42"));
                writer.commit();
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = new IndexSearcher(reader);

                // Query spanning 0, 2, 10, 42 (deleted), 100, 101..250, Long.MAX_VALUE (155 IDs -> tests >32 heapsort + >64 WAND blocks)
                long[] ids = new long[156];
                float[] scores = new float[156];
                ids[0] = 0L;
                scores[0] = 0.25f;
                ids[1] = 2L;
                scores[1] = 0.85f;
                ids[2] = 10L;
                scores[2] = 0.30f;
                ids[3] = 42L; // deleted
                scores[3] = 0.99f;
                ids[4] = 100L; // multi_10_100 matches both 10 (0.30) and 100 (0.95) -> must keep max score 0.95!
                scores[4] = 0.95f;
                for (int i = 0; i < 150; i++) {
                    ids[5 + i] = 101L + i;
                    scores[5 + i] = 0.10f + (i % 70) * 0.01f;
                }
                ids[155] = Long.MAX_VALUE;
                scores[155] = 0.92f;

                ExternalSliceQuery query = new ExternalSliceQuery(
                    "ext_id",
                    ids,
                    scores,
                    0,
                    ids.length,
                    2.0f,
                    ExternalSliceQuery.LookupMode.KEYWORD_TERM
                );
                assertThat(query.lookupMode(), equalTo(ExternalSliceQuery.LookupMode.KEYWORD_TERM));

                // Never cacheable
                Weight weight = searcher.createWeight(query, ScoreMode.COMPLETE, 1.0f);
                for (LeafReaderContext leaf : reader.leaves()) {
                    assertFalse("keyword ExternalSliceQuery must never be cacheable", weight.isCacheable(leaf));
                }

                // Count (ScoreMode.COMPLETE_NO_SCORES): 0, 2, single_10, multi_10_100, 101..250 (150), max_long = 155 live docs (42 deleted!)
                assertThat(searcher.count(query), equalTo(155));

                // Compare TOP_SCORES (Block-Max WAND) against exhaustive COMPLETE top-10
                TopDocs topWand = searcher.search(query, new TopScoreDocCollectorManager(10, 10));
                TopDocs topComplete = searcher.search(query, new TopScoreDocCollectorManager(10, Integer.MAX_VALUE));
                assertThat(topWand.scoreDocs.length, equalTo(10));
                for (int i = 0; i < 10; i++) {
                    assertThat(topWand.scoreDocs[i].doc, equalTo(topComplete.scoreDocs[i].doc));
                    assertThat((double) topWand.scoreDocs[i].score, closeTo(topComplete.scoreDocs[i].score, 1e-6));
                }

                // Top hit must be multi_10_100 with max(0.30, 0.95) * 2.0 = 1.90
                assertThat(reader.storedFields().document(topComplete.scoreDocs[0].doc).get("label"), equalTo("multi_10_100"));
                assertThat((double) topComplete.scoreDocs[0].score, closeTo(1.90d, 1e-6));

                // Second hit must be max_long (0.92 * 2.0 = 1.84)
                assertThat(reader.storedFields().document(topComplete.scoreDocs[1].doc).get("label"), equalTo("max_long"));
                assertThat((double) topComplete.scoreDocs[1].score, closeTo(1.84d, 1e-6));

                // Explain matches top hit and rejects non-matching doc
                Explanation matchExplain = searcher.explain(query, topComplete.scoreDocs[0].doc);
                assertTrue(matchExplain.isMatch());
                assertThat(matchExplain.getValue().doubleValue(), closeTo(1.90d, 1e-6));

                // equals / hashCode distinguish lookup modes
                ExternalSliceQuery pointQuery = new ExternalSliceQuery(
                    "ext_id",
                    ids,
                    scores,
                    0,
                    ids.length,
                    2.0f,
                    ExternalSliceQuery.LookupMode.LONG_POINT
                );
                assertThat(query, not(equalTo(pointQuery)));

                // Segment min/max term pruning bounds check
                BytesRef[] sorted = { new BytesRef("10"), new BytesRef("20"), new BytesRef("30") };
                assertEquals(3, ExternalSliceQuery.firstTermInRange(sorted, 3, new BytesRef("00"), new BytesRef("09")));
                assertEquals(3, ExternalSliceQuery.firstTermInRange(sorted, 3, new BytesRef("31"), new BytesRef("99")));
                assertEquals(0, ExternalSliceQuery.firstTermInRange(sorted, 3, new BytesRef("10"), new BytesRef("25")));
                assertEquals(1, ExternalSliceQuery.firstTermInRange(sorted, 3, new BytesRef("15"), new BytesRef("25")));
                assertEquals(2, ExternalSliceQuery.firstTermInRange(sorted, 3, new BytesRef("30"), new BytesRef("40")));
            }
        }
    }

    public void testElasticsearchIdTermsEnumLookupWithUidEncoding() throws Exception {
        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                long[] indexedIds = { 0L, 1L, 2L, 9L, 10L, 42L, 1000L, Long.MAX_VALUE };
                for (long id : indexedIds) {
                    Document doc = new Document();
                    doc.add(IdFieldMapper.standardIdField(Long.toString(id)));
                    doc.add(new StoredField("raw_id", Long.toString(id)));
                    writer.addDocument(doc);
                }
                // Non-numeric _id doc should coexist cleanly and never match
                Document uuidDoc = new Document();
                uuidDoc.add(IdFieldMapper.standardIdField("non-numeric-uuid-abc"));
                uuidDoc.add(new StoredField("raw_id", "non-numeric-uuid-abc"));
                writer.addDocument(uuidDoc);
                writer.commit();

                // Delete _id = "42" via encoded Uid term
                writer.deleteDocuments(new Term(IdFieldMapper.NAME, Uid.encodeId("42")));
                writer.commit();
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = new IndexSearcher(reader);
                long[] queryIds = { 0L, 2L, 10L, 42L, 999L, Long.MAX_VALUE };
                float[] queryScores = { 0.40f, 0.70f, 0.90f, 0.99f, 0.80f, 0.95f };

                ExternalSliceQuery query = new ExternalSliceQuery(
                    IdFieldMapper.NAME,
                    queryIds,
                    queryScores,
                    0,
                    queryIds.length,
                    1.5f,
                    ExternalSliceQuery.LookupMode.ES_ID_TERM
                );
                assertThat(query.lookupMode(), equalTo(ExternalSliceQuery.LookupMode.ES_ID_TERM));
                assertThat(searcher.count(query), equalTo(4)); // 0, 2, 10, Long.MAX_VALUE (42 deleted, 999 absent)

                TopDocs hits = searcher.search(query, 10);
                assertThat(hits.totalHits.value(), equalTo(4L));
                assertThat(reader.storedFields().document(hits.scoreDocs[0].doc).get("raw_id"), equalTo(Long.toString(Long.MAX_VALUE)));
                assertThat((double) hits.scoreDocs[0].score, closeTo(0.95d * 1.5d, 1e-6));
                assertThat(reader.storedFields().document(hits.scoreDocs[1].doc).get("raw_id"), equalTo("10"));
                assertThat((double) hits.scoreDocs[1].score, closeTo(0.90d * 1.5d, 1e-6));
                assertThat(reader.storedFields().document(hits.scoreDocs[2].doc).get("raw_id"), equalTo("2"));
                assertThat((double) hits.scoreDocs[2].score, closeTo(0.70d * 1.5d, 1e-6));
                assertThat(reader.storedFields().document(hits.scoreDocs[3].doc).get("raw_id"), equalTo("0"));
                assertThat((double) hits.scoreDocs[3].score, closeTo(0.40d * 1.5d, 1e-6));
            }
        }
    }

    public void testKeywordTermsEnumLookupWithCustomNormalizerAndCollisionDeduplication() throws Exception {
        // Custom normalizer that prefixes "id_" and strips trailing zeros so "10" and "100" both normalize to "id_1"
        Analyzer rawAnalyzer = new Analyzer() {
            @Override
            protected TokenStreamComponents createComponents(String fieldName) {
                KeywordTokenizer tok = new KeywordTokenizer();
                return new TokenStreamComponents(tok, normalize(fieldName, tok));
            }

            @Override
            protected TokenStream normalize(String fieldName, TokenStream in) {
                return new TokenFilter(in) {
                    private final CharTermAttribute termAttr = addAttribute(CharTermAttribute.class);

                    @Override
                    public boolean incrementToken() throws IOException {
                        if (input.incrementToken() == false) {
                            return false;
                        }
                        String s = termAttr.toString();
                        while (s.length() > 1 && s.endsWith("0")) {
                            s = s.substring(0, s.length() - 1);
                        }
                        termAttr.setEmpty().append("id_").append(s);
                        return true;
                    }
                };
            }
        };
        NamedAnalyzer normalizer = new NamedAnalyzer("strip_trailing_zero", AnalyzerScope.INDEX, rawAnalyzer);

        try (Directory dir = new ByteBuffersDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
                Document d1 = new Document();
                d1.add(new StringField("ext_id", "id_1", Field.Store.YES));
                d1.add(new StoredField("tag", "doc_one"));
                writer.addDocument(d1);

                Document d2 = new Document();
                d2.add(new StringField("ext_id", "id_25", Field.Store.YES));
                d2.add(new StoredField("tag", "doc_twentyfive"));
                writer.addDocument(d2);
                writer.commit();
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = new IndexSearcher(reader);
                // IDs 10 (0.40) and 100 (0.90) both normalize to "id_1" -> deduplicated keeping max score 0.90;
                // ID 250 (0.75) normalizes to "id_25".
                ExternalSliceQuery query = ExternalSliceQuery.createTrusted(
                    new ExternalScoreQueryBuilder.ResolvedIdField("ext_id", ExternalSliceQuery.LookupMode.KEYWORD_TERM, normalizer),
                    new long[] { 10L, 100L, 250L },
                    new float[] { 0.40f, 0.90f, 0.75f },
                    0,
                    3
                );
                TopDocs hits = searcher.search(query, 10);
                assertThat(hits.totalHits.value(), equalTo(2L));
                assertThat(reader.storedFields().document(hits.scoreDocs[0].doc).get("tag"), equalTo("doc_one"));
                assertThat((double) hits.scoreDocs[0].score, closeTo(0.90d, 1e-6));
                assertThat(reader.storedFields().document(hits.scoreDocs[1].doc).get("tag"), equalTo("doc_twentyfive"));
                assertThat((double) hits.scoreDocs[1].score, closeTo(0.75d, 1e-6));
            }
        } finally {
            normalizer.close();
        }
    }

    private static int findDocByExtId(DirectoryReader reader, long targetExtId) throws IOException {
        Map<Long, Integer> map = new HashMap<>();
        for (int docId = 0; docId < reader.maxDoc(); docId++) {
            long extId = reader.storedFields().document(docId).getField("ext_id_stored").numericValue().longValue();
            map.put(extId, docId);
        }
        return map.get(targetExtId);
    }
}
