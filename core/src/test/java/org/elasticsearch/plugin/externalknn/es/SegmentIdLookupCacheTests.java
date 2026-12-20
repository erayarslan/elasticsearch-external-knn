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

import org.apache.lucene.document.Document;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class SegmentIdLookupCacheTests extends ESTestCase {
    private static final int POINTS = 1024;
    private static final long TABLE_BYTES = POINTS * (Long.BYTES + Integer.BYTES);

    private static void populate(Directory dir) throws IOException {
        try (IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
            for (int i = 0; i < POINTS; i++) {
                Document doc = new Document();
                doc.add(new LongPoint("ext_id", POINTS - i));
                doc.add(new LongPoint("other_id", Long.MAX_VALUE - i));
                writer.addDocument(doc);
            }
            writer.forceMerge(1);
        }
    }

    private static SegmentIdLookupCache.Table warm(SegmentIdLookupCache cache, LeafReader leaf, String field) throws IOException {
        PointValues points = leaf.getPointValues(field);
        SegmentIdLookupCache.Table table = null;
        for (int i = 0; i < 12; i++) {
            table = cache.get(leaf.getCoreCacheHelper(), field, points, 10);
        }
        return table;
    }

    public void testAdmissionFieldIsolationAndCoreCloseReleasesBudget() throws Exception {
        SegmentIdLookupCache cache = new SegmentIdLookupCache(2 * TABLE_BYTES);
        try (Directory first = new ByteBuffersDirectory(); Directory second = new ByteBuffersDirectory()) {
            populate(first);
            populate(second);
            try (DirectoryReader other = DirectoryReader.open(second)) {
                LeafReader otherLeaf = other.leaves().get(0).reader();
                try (DirectoryReader reader = DirectoryReader.open(first)) {
                    LeafReader leaf = reader.leaves().get(0).reader();
                    PointValues points = leaf.getPointValues("ext_id");
                    assertNull(cache.get(null, "ext_id", points, 100));
                    for (int i = 0; i < 7; i++) {
                        assertNull(cache.get(leaf.getCoreCacheHelper(), "ext_id", points, 10));
                    }
                    var ids = warm(cache, leaf, "ext_id");
                    assertNotNull(ids);
                    assertSame(ids, warm(cache, leaf, "ext_id"));
                    assertEquals(1, ids.ids()[0]);
                    assertEquals(POINTS - 1, ids.docs()[0]);
                    var otherIds = warm(cache, leaf, "other_id");
                    assertEquals(Long.MAX_VALUE, otherIds.ids()[POINTS - 1]);
                    assertNull(warm(cache, otherLeaf, "ext_id"));
                }
                assertNotNull(warm(cache, otherLeaf, "ext_id"));
            }
        }
    }

    public void testConcurrentLookupPublishesOneCompleteTable() throws Exception {
        var cache = new SegmentIdLookupCache(TABLE_BYTES);
        try (Directory dir = new ByteBuffersDirectory()) {
            populate(dir);
            try (DirectoryReader reader = DirectoryReader.open(dir); var workers = Executors.newFixedThreadPool(4)) {
                LeafReader leaf = reader.leaves().get(0).reader();
                var ready = new CyclicBarrier(4);
                var results = new ArrayList<Future<SegmentIdLookupCache.Table>>();
                for (int i = 0; i < 4; i++) {
                    results.add(workers.submit(() -> {
                        ready.await();
                        return warm(cache, leaf, "ext_id");
                    }));
                }
                SegmentIdLookupCache.Table built = null;
                for (var future : results) {
                    var result = future.get();
                    if (result != null) {
                        if (built != null) {
                            assertSame(built, result);
                        }
                        built = result;
                    }
                }
                assertNotNull(built);
                assertSame(built, warm(cache, leaf, "ext_id"));
                for (int i = 0; i < POINTS; i++) {
                    assertEquals(i + 1, built.ids()[i]);
                    assertEquals(POINTS - i - 1, built.docs()[i]);
                }
            }
        }
    }

    public void testDynamicScoresDuplicatePointsAndDeletesMatchUncachedSearch() throws Exception {
        IndexMetadata metadata = IndexMetadata.builder("catalog")
            .settings(Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put(ExternalSliceQuery.CACHE_ID_LOOKUP.getKey(), false))
            .build();
        IndexSettings uncached = new IndexSettings(metadata, Settings.EMPTY);
        try (Directory dir = new ByteBuffersDirectory();
             IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
            for (int i = 0; i < POINTS; i++) {
                Document doc = new Document();
                doc.add(new LongPoint("ext_id", i % 512));
                if (i % 3 == 0) {
                    doc.add(new LongPoint("ext_id", Long.MAX_VALUE));
                }
                writer.addDocument(doc);
            }
            try (DirectoryReader initial = DirectoryReader.open(writer)) {
                IndexSearcher searcher = new IndexSearcher(initial);
                for (int i = 0; i < 18; i++) {
                    assertSameHits(searcher, uncached);
                }
                writer.deleteDocuments(LongPoint.newExactQuery("ext_id", 42));
                Document replacement = new Document();
                replacement.add(new LongPoint("ext_id", 42));
                writer.addDocument(replacement);
                try (DirectoryReader refreshed = DirectoryReader.openIfChanged(initial, writer)) {
                    IndexSearcher updated = new IndexSearcher(refreshed);
                    assertSameHits(updated, uncached);
                    ExternalSliceQuery q = new ExternalSliceQuery("ext_id", new long[] { 42 }, new float[] { 0.7f }, 0, 1);
                    assertEquals(1, updated.count(q));
                    assertEquals(2, searcher.count(q));
                }
            }
        }
    }

    private void assertSameHits(IndexSearcher searcher, IndexSettings uncached) throws IOException {
        long[] ids = { 0, 1, 42, 511, 515, Long.MAX_VALUE };
        float[] scores = { randomFloat(), randomFloat(), randomFloat(), randomFloat(), 0.1f, randomFloat() };
        var bkd = ExternalSliceQuery.createTrusted("ext_id", ids, scores, 0, ids.length, uncached);
        var adaptive = new ExternalSliceQuery("ext_id", ids, scores, 0, ids.length);
        TopDocs expected = searcher.search(bkd, POINTS);
        TopDocs actual = searcher.search(adaptive, POINTS);
        assertEquals(expected.totalHits, actual.totalHits);
        assertEquals(expected.scoreDocs.length, searcher.count(adaptive));
        for (int i = 0; i < expected.scoreDocs.length; i++) {
            assertEquals(expected.scoreDocs[i].doc, actual.scoreDocs[i].doc);
            assertEquals(expected.scoreDocs[i].score, actual.scoreDocs[i].score, 0.0f);
        }
    }
}
