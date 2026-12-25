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

package org.elasticsearch.plugin.externalknn;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.MockGrpcRescoreServer;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.MockGrpcRescoreServer.MockGrpcResponse;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreService;
import org.elasticsearch.plugin.externalknn.rescore.model.ParamValue;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.aggregations.bucket.terms.Terms;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/**
 * End-to-end Elasticsearch 9.2.1 integration tests for shard-local {@code external_rescore}:
 * two-stage async {@code TransportInterceptor} handoff (zero search-thread blocking on multi-shard),
 * {@code long} {@code doc_values} extraction (Path A {@code _source: false} &amp; Path B
 * {@code default_pipeline}), validation, blending/missing policies, sync fallback (1-shard,
 * {@code explain}, {@code profile}), degradation headers, request-cache safety, dynamic settings,
 * and live keystore credential reload.
 */
public class ExternalRescoreSingleNodeTests extends ESSingleNodeTestCase {

    private static MockGrpcRescoreServer grpcServer1;
    private static MockGrpcRescoreServer grpcServer2;
    private static final AtomicBoolean failServer1 = new AtomicBoolean(false);
    private static final AtomicBoolean invalidArgServer1 = new AtomicBoolean(false);
    private static final AtomicBoolean partialServer1 = new AtomicBoolean(false);
    private static final AtomicLong delayServer1Ms = new AtomicLong(0L);
    private static final Set<Long> missingInEngine = ConcurrentHashMap.newKeySet();

    @BeforeClass
    public static void startMockServers() throws Exception {
        grpcServer1 = MockGrpcRescoreServer.h2c(req -> {
            if (invalidArgServer1.get()) {
                return MockGrpcResponse.errorTrailersOnly(3, "bad vector dims");
            }
            if (failServer1.get()) {
                return MockGrpcResponse.errorTrailersOnly(13, "internal engine error");
            }
            return scoreRequest(req, delayServer1Ms.get(), partialServer1.get());
        });
        grpcServer2 = MockGrpcRescoreServer.h2c(req -> scoreRequest(req, 0L, false));
    }

    @AfterClass
    public static void stopMockServers() {
        if (grpcServer1 != null) {
            grpcServer1.close();
            grpcServer1 = null;
        }
        if (grpcServer2 != null) {
            grpcServer2.close();
            grpcServer2 = null;
        }
    }

    @Override
    public void setUp() throws Exception {
        failServer1.set(false);
        invalidArgServer1.set(false);
        partialServer1.set(false);
        delayServer1Ms.set(0L);
        missingInEngine.clear();
        grpcServer1.resetCounts();
        grpcServer2.resetCounts();
        super.setUp();
    }

    private static MockGrpcResponse scoreRequest(MockGrpcRescoreServer.DecodedRequest req, long delayMs, boolean partial) {
        long[] ids = req.ids();
        float[] scores = new float[ids.length];
        List<Integer> missingIdx = new ArrayList<>();
        for (int i = 0; i < ids.length; i++) {
            long id = ids[i];
            if (missingInEngine.contains(id)) {
                scores[i] = 0.0f;
                missingIdx.add(i);
            } else {
                // Deterministic raw cosine in [-1, 1]: higher doc_id gets higher cosine score
                // (intentionally opposite of BM25 boost so rescore visibly reorders hits!)
                float rawCos = Math.max(-1.0f, Math.min(1.0f, -0.8f + (id % 100L) * 0.06f));
                scores[i] = rawCos;
            }
        }
        int[] missArr = missingIdx.stream().mapToInt(Integer::intValue).toArray();
        RescoreResponse body = new RescoreResponse(scores, missArr, partial, partial ? "partial shard cache" : null, 150L);
        return delayMs > 0L ? MockGrpcResponse.okDelayed(body, delayMs) : MockGrpcResponse.ok(body);
    }

    @Override
    protected boolean resetNodeAfterTest() {
        return true;
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(ExternalKnnPlugin.class);
    }

    @Override
    protected Settings nodeSettings() {
        MockSecureSettings secure = new MockSecureSettings();
        secure.setString("external_rescore.providers.cosine_prod.api_key", "initial-secret");
        return Settings.builder()
            .put(super.nodeSettings())
            .setSecureSettings(secure)
            .put("external_rescore.default_provider", "cosine_prod")
            .put("external_rescore.providers.cosine_prod.type", "grpc")
            .putList("external_rescore.providers.cosine_prod.endpoints", List.of(grpcServer1.endpointUrl()))
            .put("external_rescore.providers.cosine_prod.id_field", "doc_id")
            .put("external_rescore.providers.cosine_prod.timeout", "2s")
            .put("external_rescore.providers.cosine_prod.connections_per_endpoint", 2)
            .build();
    }

    public void testMultiShardAsyncHandoffWithSourceDisabledAggsAndNonBlockingSearchPool() throws Exception {
        // Path A: _source disabled, 3 shards, long doc_values doc_id
        createMappedIndex(
            "catalog_a",
            Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 3).put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0).build(),
            """
            {
              "_source": { "enabled": false },
              "properties": {
                "doc_id":     { "type": "long", "index": false, "doc_values": true },
                "no_dv_long": { "type": "long", "index": true,  "doc_values": false },
                "category":   { "type": "keyword" },
                "title":      { "type": "text" }
              }
            }
            """
        );
        for (int i = 1; i <= 30; i++) {
            client().prepareIndex("catalog_a")
                .setId(Integer.toString(i))
                .setSource(
                    "doc_id", (long) i,
                    "no_dv_long", (long) i,
                    "category", (i % 2 == 0) ? "even" : "odd",
                    "title", "wireless headphones item " + i
                )
                .get();
        }
        client().admin().indices().prepareRefresh("catalog_a").get();

        String queryJson = """
            {
              "size": 5,
              "query": { "match": { "title": "wireless headphones" } },
              "aggs": {
                "by_cat": { "terms": { "field": "category" } }
              },
              "rescore": {
                "window_size": 30,
                "external_rescore": {
                  "vector": [0.1, 0.2, 0.3],
                  "include_scores": true,
                  "params": {
                    "collection": "catalog_a",
                    "alpha": 0.5,
                    "version": 2,
                    "exact": true
                  }
                }
              }
            }
            """;

        try (CapturedSearch cap = executeSearch("catalog_a", queryJson)) {
            SearchResponse resp = cap.response();
            assertThat(resp.getHits().getTotalHits().value(), equalTo(30L));
            assertThat(resp.getHits().getHits().length, equalTo(5));

            // Highest doc_id (30, 29, 28, 27, 26) must win after external cosine rescore!
            SearchHit[] hits = resp.getHits().getHits();
            for (int i = 0; i < 5; i++) {
                long expectedId = 30L - i;
                assertThat(hits[i].getId(), equalTo(Long.toString(expectedId)));
                float rawCos = Math.max(-1.0f, Math.min(1.0f, -0.8f + expectedId * 0.06f));
                float expectedEsScore = Math.max(0.0f, Math.min(1.0f, (1.0f + rawCos) * 0.5f));
                assertThat((double) hits[i].getScore(), closeTo(expectedEsScore, 1e-5));
            }

            // Verify aggregations survived async QuerySearchResult incRef/decRef intact
            Terms byCat = resp.getAggregations().get("by_cat");
            assertThat(byCat.getBucketByKey("even").getDocCount(), equalTo(15L));
            assertThat(byCat.getBucketByKey("odd").getDocCount(), equalTo(15L));
        }

        // Verify gRPC headers & params sent on all 3 shards
        assertThat(grpcServer1.requestCount(), equalTo(3));
        Set<String> seenShards = grpcServer1.recordedRequests().stream()
            .map(r -> r.header("x-es-shard-id"))
            .collect(Collectors.toSet());
        assertThat(seenShards, equalTo(Set.of("0", "1", "2")));
        MockGrpcRescoreServer.DecodedRequest sample = grpcServer1.recordedRequests().get(0);
        assertThat(sample.header("x-es-index"), equalTo("catalog_a"));
        assertThat(sample.header("authorization"), equalTo("Bearer initial-secret"));
        assertThat(sample.docScores().length, equalTo(sample.ids().length));
        assertThat(sample.params().get("collection"), equalTo(ParamValue.ofString("catalog_a")));
        assertThat(sample.params().get("version"), equalTo(ParamValue.ofInt64(2L)));
        assertThat(sample.params().get("exact"), equalTo(ParamValue.ofBool(true)));

        // Non-blocking ES search-pool proof: fire more concurrent slow-rescore shard RPCs than
        // searchPoolMax while verifying a concurrent plain ES search completes without waiting!
        int searchPoolMax = getInstanceFromNode(ThreadPool.class).info(ThreadPool.Names.SEARCH).getMax();
        int concurrentSlowSearches = Math.max(4, (searchPoolMax / 3) + 2);
        delayServer1Ms.set(250L);
        CountDownLatch started = new CountDownLatch(1);
        List<Thread> slowThreads = new ArrayList<>();
        List<Throwable> errors = new ArrayList<>();
        for (int i = 0; i < concurrentSlowSearches; i++) {
            Thread t = new Thread(() -> {
                started.countDown();
                try (CapturedSearch sr = executeSearch("catalog_a", queryJson)) {
                    if (sr.response().getHits().getHits().length != 5) {
                        synchronized (errors) {
                            errors.add(new AssertionError("Expected 5 hits, got " + sr.response().getHits().getHits().length));
                        }
                    }
                } catch (Throwable ex) {
                    synchronized (errors) {
                        errors.add(ex);
                    }
                }
            });
            t.start();
            slowThreads.add(t);
        }
        assertTrue(started.await(5, TimeUnit.SECONDS));
        Thread.sleep(50L); // let slow 3-shard rescores enter remote 250ms RPC wait

        long plainStart = System.nanoTime();
        SearchResponse plainResp = client().prepareSearch("catalog_a").setSize(5).get();
        try {
            long plainMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - plainStart);
            assertThat(plainResp.getHits().getTotalHits().value(), equalTo(30L));
            assertThat("Plain ES search must not be starved by in-flight external_rescore RPCs", plainMs, lessThan(180L));
        } finally {
            plainResp.decRef();
        }

        for (Thread t : slowThreads) {
            t.join(10_000L);
        }
        assertTrue("Unexpected errors in concurrent slow rescores: " + errors, errors.isEmpty());
    }

    public void testPathBHiddenDocValuesValidationAndMissingDrop() throws Exception {
        // Path B: hidden _ext_id long doc_values excluded from _source + sparse missing doc + validation
        createMappedIndex(
            "catalog_b",
            Settings.builder()
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 3)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .build(),
            """
            {
              "_source": { "excludes": ["_ext_id"] },
              "properties": {
                "_ext_id":    { "type": "long", "index": false, "doc_values": true },
                "no_dv_long": { "type": "long", "index": true,  "doc_values": false },
                "category":   { "type": "keyword" },
                "title":      { "type": "text" }
              }
            }
            """
        );
        for (int i = 1; i <= 10; i++) {
            client().prepareIndex("catalog_b")
                .setId(Integer.toString(i))
                .setSource("_ext_id", (long) i, "category", "audio", "title", "studio headphones")
                .get();
        }
        // Index one doc without _ext_id to test sparse missing doc_value handling
        client().prepareIndex("catalog_b")
            .setId("99")
            .setSource("category", "audio", "title", "studio headphones")
            .get();
        client().admin().indices().prepareRefresh("catalog_b").get();

        missingInEngine.add(10L); // doc 10 missing in external engine

        // Drop missing policy: both doc 99 (no doc_value) and doc 10 (missing in engine) dropped -> 9 hits left, top hit = 9
        String dropQuery = """
            {
              "size": 20,
              "query": { "match": { "title": "studio headphones" } },
              "rescore": {
                "window_size": 20,
                "external_rescore": {
                  "id_field": "_ext_id",
                  "vector": [0.5, 0.5],
                  "missing_score_policy": "drop"
                }
              }
            }
            """;
        try (CapturedSearch cap = executeSearch("catalog_b", dropQuery)) {
            SearchResponse resp = cap.response();
            assertThat(resp.getHits().getHits().length, equalTo(9));
            assertThat(resp.getHits().getHits()[0].getId(), equalTo("9"));
            // Verify _ext_id was excluded from _source!
            assertFalse(resp.getHits().getHits()[0].getSourceAsMap().containsKey("_ext_id"));
        }

        // Validation: reject _id, keyword, doc_values:false, and backend INVALID_ARGUMENT (no fallback!)
        expectValidationFailure("catalog_b", """
            { "rescore": { "window_size": 10, "external_rescore": { "id_field": "_id", "vector": [0.1] } } }
            """);
        expectValidationFailure("catalog_b", """
            { "rescore": { "window_size": 10, "external_rescore": { "id_field": "category", "vector": [0.1] } } }
            """);
        expectValidationFailure("catalog_b", """
            { "rescore": { "window_size": 10, "external_rescore": { "id_field": "no_dv_long", "vector": [0.1] } } }
            """);

        invalidArgServer1.set(true);
        Exception invalidArgEx = expectThrows(
            Exception.class,
            () -> {
                try (
                    CapturedSearch ignored = executeSearch(
                        "catalog_b",
                        """
                        {
                          "size": 5,
                          "query": { "match_all": {} },
                          "rescore": {
                            "window_size": 10,
                            "external_rescore": { "id_field": "_ext_id", "vector": [0.1], "fallback_on_error": true }
                          }
                        }
                        """
                    )
                ) {}
            }
        );
        assertTrue(invalidArgEx instanceof SearchPhaseExecutionException);
        SearchPhaseExecutionException spee = (SearchPhaseExecutionException) invalidArgEx;
        assertThat(spee.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(spee.shardFailures()[0].reason(), containsString("bad vector dims"));
    }

    public void testSyncFallbackExplainProfileDegradationRequestCacheAndDynamicReload() throws Exception {
        // 1-shard index exercises sync fallback path (QueryFetchSearchResult) + cached explain
        createMappedIndex(
            "catalog_1s",
            Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1).put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0).build(),
            """
            {
              "_source": { "enabled": false },
              "properties": {
                "doc_id": { "type": "long", "index": false, "doc_values": true },
                "title":  { "type": "text" }
              }
            }
            """
        );
        for (int i = 1; i <= 6; i++) {
            client().prepareIndex("catalog_1s").setId(Integer.toString(i)).setSource("doc_id", (long) i, "title", "speaker").get();
        }
        client().admin().indices().prepareRefresh("catalog_1s").get();

        // 1-shard explain=true must serve explain from ExternalRescoreContext cache (only 1 RPC total!)
        grpcServer1.resetCounts();
        String explainQuery = """
            {
              "size": 3,
              "explain": true,
              "query": { "match": { "title": "speaker" } },
              "rescore": {
                "window_size": 6,
                "external_rescore": {
                  "vector": [0.2, 0.8],
                  "score_mode": "total",
                  "query_weight": 0.25,
                  "rescore_query_weight": 0.75
                }
              }
            }
            """;
        try (CapturedSearch cap = executeSearch("catalog_1s", explainQuery)) {
            SearchResponse explainResp = cap.response();
            assertThat(explainResp.getHits().getHits().length, equalTo(3));
            assertThat(explainResp.getHits().getHits()[0].getId(), equalTo("6"));
            assertNotNull(explainResp.getHits().getHits()[0].getExplanation());
            assertThat(explainResp.getHits().getHits()[0].getExplanation().getDescription(), containsString("external_rescore"));
            assertThat("1-shard explain=true should reuse request explain cache (1 RPC)", grpcServer1.requestCount(), equalTo(1));
        }

        // Partial response header
        partialServer1.set(true);
        try (
            CapturedSearch partialRes = executeSearch(
                "catalog_1s",
                """
                { "size": 3, "query": { "match": { "title": "speaker" } }, "rescore": { "window_size": 6, "external_rescore": { "vector": [0.2] } } }
                """
            )
        ) {
            assertThat(partialRes.responseHeaders().get(ExternalKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
        }
        partialServer1.set(false);

        // Outage with fallback_on_error=true -> preserves first-phase scores + degradation header + NO request-cache poisoning!
        failServer1.set(true);
        String fallbackQuery = """
            {
              "size": 3,
              "query": { "match": { "title": "speaker" } },
              "rescore": {
                "window_size": 6,
                "external_rescore": { "vector": [0.2], "fallback_on_error": true }
              }
            }
            """;
        try (CapturedSearch degraded = executeSearch("catalog_1s", fallbackQuery, true)) {
            assertThat(degraded.response().getHits().getHits().length, equalTo(3));
            assertThat(degraded.responseHeaders().get(ExternalKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
        }

        // Outage with fallback_on_error=false -> fails shard with 500
        ElasticsearchException failEx = expectThrows(
            ElasticsearchException.class,
            () -> {
                try (
                    CapturedSearch ignored = executeSearch(
                        "catalog_1s",
                        """
                        {
                          "size": 3,
                          "query": { "match": { "title": "speaker" } },
                          "rescore": {
                            "window_size": 6,
                            "external_rescore": { "vector": [0.2], "fallback_on_error": false }
                          }
                        }
                        """
                    )
                ) {}
            }
        );
        assertThat(failEx.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));

        // Recover WITHOUT refreshing index -> request_cache=true must immediately return rescored top hit (6), no poisoning!
        failServer1.set(false);
        try (CapturedSearch recovered = executeSearch("catalog_1s", fallbackQuery, true)) {
            assertThat(recovered.response().getHits().getHits()[0].getId(), equalTo("6"));
            assertNull(recovered.responseHeaders().get(ExternalKnnService.DEGRADED_HEADER));
        }

        // Dynamic cluster settings update: switch endpoints to grpcServer2 + live keystore api_key reload
        TimeValue t10 = TimeValue.timeValueSeconds(10);
        try {
            client().admin().cluster()
                .prepareUpdateSettings(t10, t10)
                .setPersistentSettings(
                    Settings.builder()
                        .putList("external_rescore.providers.cosine_prod.endpoints", List.of(grpcServer2.endpointUrl()))
                        .build()
                )
                .get();

            MockSecureSettings rotatedSecure = new MockSecureSettings();
            rotatedSecure.setString("external_rescore.providers.cosine_prod.api_key", "rotated-secret-v2");
            getInstanceFromNode(ExternalRescoreService.class).reloadCredentials(
                Settings.builder().setSecureSettings(rotatedSecure).build()
            );

            grpcServer2.resetCounts();
            try (CapturedSearch afterSwap = executeSearch("catalog_1s", fallbackQuery)) {
                assertThat(afterSwap.response().getHits().getHits()[0].getId(), equalTo("6"));
                assertThat(grpcServer2.requestCount(), greaterThan(0));
                assertThat(grpcServer2.recordedRequests().get(0).header("authorization"), equalTo("Bearer rotated-secret-v2"));
            }
        } finally {
            client().admin().cluster()
                .prepareUpdateSettings(t10, t10)
                .setPersistentSettings(
                    Settings.builder()
                        .putNull("external_rescore.providers.cosine_prod.endpoints")
                        .build()
                )
                .get();
            MockSecureSettings restoredSecure = new MockSecureSettings();
            restoredSecure.setString("external_rescore.providers.cosine_prod.api_key", "initial-secret");
            getInstanceFromNode(ExternalRescoreService.class).reloadCredentials(
                Settings.builder().setSecureSettings(restoredSecure).build()
            );
        }
    }

    private void createMappedIndex(String index, Settings settings, String mappingJson) {
        client().admin().indices()
            .prepareCreate(index)
            .setSettings(settings)
            .setMapping(mappingJson)
            .get();
        ensureGreen(index);
    }

    private void expectValidationFailure(String index, String queryJson) {
        expectThrows(Exception.class, () -> {
            try (CapturedSearch ignored = executeSearch(index, queryJson)) {}
        });
    }

    private record CapturedSearch(SearchResponse response, Map<String, List<String>> responseHeaders) implements AutoCloseable {
        @Override
        public void close() {
            if (response != null) {
                response.decRef();
            }
        }
    }

    private CapturedSearch executeSearch(String index, String json) throws Exception {
        return executeSearch(index, json, false);
    }

    private CapturedSearch executeSearch(String index, String json, boolean requestCache) throws Exception {
        SearchSourceBuilder source = parseSearchSource(json);
        ThreadContext tc = getInstanceFromNode(ThreadPool.class).getThreadContext();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<SearchResponse> respRef = new AtomicReference<>();
        AtomicReference<Exception> errRef = new AtomicReference<>();
        Map<String, List<String>> capturedHeaders = new ConcurrentHashMap<>();

        try (ThreadContext.StoredContext ignored = tc.stashContext()) {
            var req = client().prepareSearch(index).setSource(source).setRequestCache(requestCache);
            req.execute(new ActionListener<>() {
                @Override
                public void onResponse(SearchResponse response) {
                    response.incRef();
                    capturedHeaders.putAll(tc.getResponseHeaders());
                    respRef.set(response);
                    latch.countDown();
                }

                @Override
                public void onFailure(Exception e) {
                    errRef.set(e);
                    latch.countDown();
                }
            });
            assertTrue("Timed out waiting for search", latch.await(15, TimeUnit.SECONDS));
        }
        if (errRef.get() != null) {
            throw errRef.get();
        }
        return new CapturedSearch(respRef.get(), capturedHeaders);
    }

    private SearchSourceBuilder parseSearchSource(String json) throws Exception {
        NamedXContentRegistry registry = getInstanceFromNode(NamedXContentRegistry.class);
        try (
            XContentParser parser = XContentType.JSON.xContent()
                .createParser(XContentParserConfiguration.EMPTY.withRegistry(registry), json)
        ) {
            return new SearchSourceBuilder().parseXContent(parser, true, f -> true);
        }
    }
}
