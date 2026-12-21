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

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugin.externalknn.driver.redis.RedisQueryOptions;
import org.elasticsearch.plugin.externalknn.driver.vespa.ForkJoinCommonPoolThreadFilter;
import org.elasticsearch.plugin.externalknn.driver.vespa.MockVespaServer;
import org.elasticsearch.plugin.externalknn.driver.vespa.VespaQueryOptions;
import org.elasticsearch.plugin.externalknn.driver.vespa.VespaTargetHitsMode;
import org.elasticsearch.plugin.externalknn.driver.vespa.VespaVectorEncoding;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;
import org.elasticsearch.plugin.externalknn.es.ExternalKnnQueryBuilder;
import org.elasticsearch.plugin.externalknn.es.ShardPartitioner;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.ExecutionMode;
import org.elasticsearch.plugin.externalknn.model.ScoreNormalization;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * End-to-end 3-shard Elasticsearch 9.2.1 integration test verifying the Vespa driver across
 * both {@code coordinator} and {@code shard} execution modes, all 3 shard-routing strategies
 * (shard-aligned endpoints, {@code {shard_id}} schema template, {@code {shard_id}} YQL filter),
 * partial coverage degradation, request-cache safety, sanitized 500 outages, and strict 400 validation.
 */
@ThreadLeakFilters(defaultFilters = true, filters = ForkJoinCommonPoolThreadFilter.class)
public class ExternalKnnVespaSingleNodeTests extends ESSingleNodeTestCase {

    private final MockVespaServer[] vespaShards = new MockVespaServer[3];
    private final AtomicBoolean failShard1 = new AtomicBoolean(false);
    private final AtomicBoolean partialCoverageMode = new AtomicBoolean(false);
    private final AtomicBoolean matchFeaturesMode = new AtomicBoolean(false);
    private final long[] shardRepresentativeId = new long[3];

    @Override
    public void setUp() throws Exception {
        for (int s = 0; s < 3; s++) {
            final int shardIdx = s;
            vespaShards[s] = MockVespaServer.http(req -> {
                if (shardIdx == 1 && failShard1.get()) {
                    return MockVespaServer.MockResponse.statusJson(500, "{\"error\":\"10.99.88.77:8080 internal_vespa_secret\"}");
                }
                long repId = shardRepresentativeId[shardIdx];
                if (repId <= 0L) {
                    return MockVespaServer.MockResponse.okJson(
                        MockVespaServer.searchResponseJson(new long[0], new double[0], "ext_id")
                    );
                }
                if (matchFeaturesMode.get()) {
                    String mfJson = "{\"root\":{\"coverage\":{\"coverage\":100,\"full\":true},\"children\":["
                        + "{\"id\":\"index:products/0/abc\",\"relevance\":"
                        + (0.90d - (shardIdx * 0.10d))
                        + ",\"fields\":{\"matchfeatures\":{\"attribute(ext_id)\":"
                        + repId
                        + ".0}}}]}}";
                    return MockVespaServer.MockResponse.okJson(mfJson);
                }
                if (partialCoverageMode.get()) {
                    return MockVespaServer.MockResponse.okJson(
                        MockVespaServer.searchResponseJson(new long[] { repId }, new double[] { 0.88d }, "ext_id", 66, true, null)
                    );
                }
                return MockVespaServer.MockResponse.okJson(
                    MockVespaServer.searchResponseJson(
                        new long[] { repId },
                        new double[] { 0.90d - (shardIdx * 0.10d) },
                        "ext_id"
                    )
                );
            });
        }
        super.setUp();
    }

    @Override
    public void tearDown() throws Exception {
        try {
            super.tearDown();
        } finally {
            for (int s = 0; s < 3; s++) {
                if (vespaShards[s] != null) {
                    vespaShards[s].close();
                }
            }
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(ExternalKnnPlugin.class);
    }

    @Override
    protected Settings nodeSettings() {
        return Settings.builder()
            .put(super.nodeSettings())
            .put("external_knn.default_provider", "vespa_main")
            .put("external_knn.providers.vespa_main.type", "vespa")
            .putList(
                "external_knn.providers.vespa_main.endpoints",
                vespaShards[0].baseUrl(),
                vespaShards[1].baseUrl(),
                vespaShards[2].baseUrl()
            )
            .put("external_knn.providers.vespa_main.http_version", "http1_1")
            .put("external_knn.providers.vespa_main.timeout", "3s")
            .put("external_knn.providers.vespa_main.ranking_profile", "semantic_hnsw")
            .build();
    }

    public void testVespaCoordinatorAndShardModesEndToEnd() throws Exception {
        // 1. Create a 3-shard Elasticsearch index and place deterministic docs on shards 0, 1, 2
        client().admin()
            .indices()
            .prepareCreate("catalog")
            .setSettings(Settings.builder().put("index.number_of_shards", 3).put("index.number_of_replicas", 0))
            .setMapping(
                """
                {
                  "properties": {
                    "ext_id": { "type": "long" },
                    "title": { "type": "text" }
                  }
                }
                """
            )
            .get();

        IndexMetadata meta = ShardPartitioner.resolvePartitionableIndex(
            node().injector().getInstance(org.elasticsearch.cluster.service.ClusterService.class).state(),
            "catalog"
        );
        assertNotNull(meta);

        List<List<Long>> idsByShard = List.of(new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
        for (long id = 1; id <= 60; id++) {
            int s = ShardPartitioner.computeShardId(meta, Long.toString(id));
            idsByShard.get(s).add(id);
            client().prepareIndex("catalog")
                .setId(Long.toString(id))
                .setSource("ext_id", id, "title", "wireless headphones item " + id)
                .get();
        }
        client().admin().indices().prepareRefresh("catalog").get();

        for (int s = 0; s < 3; s++) {
            assertFalse("shard " + s + " must have at least one doc", idsByShard.get(s).isEmpty());
            shardRepresentativeId[s] = idsByShard.get(s).get(0);
        }

        // 2. Coordinator mode via real JSON DSL: 1 single Vespa POST total (no ES-side scatter-gather)
        resetAll();
        String coordJson = """
            {
              "size": 5,
              "query": {
                "bool": {
                  "should": [
                    { "match": { "title": "headphones" } },
                    {
                      "external_knn": {
                        "provider": "vespa_main",
                        "index": "products",
                        "field": "embedding",
                        "vector": [1.0, 0.0],
                        "id_field": "ext_id",
                        "k": 10,
                        "target_index": "catalog",
                        "filter": "in_stock = true",
                        "fallback_on_error": false,
                        "execution_mode": "coordinator",
                        "vespa": {
                          "ranking_profile": "semantic_hnsw",
                          "query_tensor": "q_vec",
                          "explore_additional_hits": 128,
                          "approximate": true,
                          "summary": "id_only",
                          "id_from_document_id": true,
                          "target_hits_mode": "total_target_hits",
                          "score_mode": "clamp_zero",
                          "vector_encoding": "hex",
                          "soft_timeout": true
                        }
                      }
                    }
                  ]
                }
              }
            }
            """;
        assertResponse(client().prepareSearch("catalog").setSource(parseSource(coordJson)), coordResp -> {
            assertThat(coordResp.getFailedShards(), equalTo(0));
            int totalCoordCalls = vespaShards[0].requestCount() + vespaShards[1].requestCount() + vespaShards[2].requestCount();
            assertThat("coordinator mode must issue exactly 1 Vespa RPC", totalCoordCalls, equalTo(1));
            assertThat(coordResp.getHits().getTotalHits().value(), greaterThan(0L));
        });

        // Verify YQL + HEX tensor encoding on the captured request
        MockVespaServer.CapturedRequest capturedCoord = null;
        for (MockVespaServer srv : vespaShards) {
            if (srv.lastRequest() != null) {
                capturedCoord = srv.lastRequest();
            }
        }
        assertNotNull(capturedCoord);
        assertThat(capturedCoord.body(), containsString("select documentid from products"));
        assertThat(capturedCoord.body(), containsString("totalTargetHits:10"));
        assertThat(capturedCoord.body(), containsString("hnsw.exploreAdditionalHits:128"));
        assertThat(capturedCoord.body(), containsString("\"input.query(q_vec)\":\"3f80000000000000\""));

        // 3. Shard mode: exact 1 Vespa call per ES shard (zero FetchPhase dupes, zero scatter-gather),
        //    with BOTH {shard_id} schema template AND {shard_id} YQL filter substitution!
        resetAll();
        ExternalKnnService service = node().injector().getInstance(ExternalKnnService.class);
        ExternalKnnQueryBuilder shardQuery = new ExternalKnnQueryBuilder(
            "vespa_main",
            "products_shard_{shard_id}",
            "embedding",
            new float[] { 1.0f, 0.0f },
            "ext_id",
            10,
            null,
            "es_shard_id = {shard_id}",
            null,
            false,
            ExecutionMode.SHARD,
            new VespaQueryOptions("semantic_hnsw", "q", null, null, null, false, null, null, null, null),
            () -> service
        );
        assertResponse(client().prepareSearch("catalog").setQuery(shardQuery).setSize(10), shardResp -> {
            assertThat(shardResp.getFailedShards(), equalTo(0));
            assertThat(shardResp.getHits().getHits().length, equalTo(3));
            for (int s = 0; s < 3; s++) {
                assertThat("shard " + s + " must receive exact 1 Vespa RPC (zero FetchPhase dup)", vespaShards[s].requestCount(), equalTo(1));
                assertThat(vespaShards[s].lastRequest().body(), containsString("from products_shard_" + s));
                assertThat(vespaShards[s].lastRequest().body(), containsString("es_shard_id = " + s));
            }
            // Top hit must be shard 0's rep (score 0.90) > shard 1 (0.80) > shard 2 (0.70)
            SearchHit[] shardHits = shardResp.getHits().getHits();
            assertThat(shardHits[0].getId(), equalTo(Long.toString(shardRepresentativeId[0])));
            assertThat(shardHits[1].getId(), equalTo(Long.toString(shardRepresentativeId[1])));
            assertThat(shardHits[2].getId(), equalTo(Long.toString(shardRepresentativeId[2])));
        });

        // 4. Outage with size:0 + request_cache=true MUST NOT poison request cache upon recovery (no refresh!)
        resetAll();
        failShard1.set(true);
        ExternalKnnQueryBuilder fallbackShardQuery = new ExternalKnnQueryBuilder(
            "vespa_main",
            "products_shard_{shard_id}",
            "embedding",
            new float[] { 1.0f, 0.0f },
            "ext_id",
            10,
            null,
            null,
            null,
            true, // fallback_on_error=true
            ExecutionMode.SHARD,
            null,
            () -> service
        );
        assertResponse(
            client().prepareSearch("catalog").setQuery(fallbackShardQuery).setSize(0).setRequestCache(true),
            degradedCount -> {
                assertThat(degradedCount.getFailedShards(), equalTo(0));
                assertThat("during shard 1 outage only 2 shards match", degradedCount.getHits().getTotalHits().value(), equalTo(2L));
            }
        );

        // Recover shard 1 WITHOUT refreshing ES index — must immediately return 3 hits!
        failShard1.set(false);
        assertResponse(
            client().prepareSearch("catalog").setQuery(fallbackShardQuery).setSize(0).setRequestCache(true),
            recoveredCount -> {
                assertThat(recoveredCount.getFailedShards(), equalTo(0));
                assertThat("request cache must not serve stale fallback", recoveredCount.getHits().getTotalHits().value(), equalTo(3L));
            }
        );

        // 5. Shard outage with fallback_on_error=false returns sanitized HTTP 500 (no IP/secret leak!)
        failShard1.set(true);
        ExternalKnnQueryBuilder strictShardQuery = new ExternalKnnQueryBuilder(
            "vespa_main",
            "products",
            "embedding",
            new float[] { 1.0f, 0.0f },
            "ext_id",
            10,
            null,
            null,
            null,
            false,
            ExecutionMode.SHARD,
            null,
            () -> service
        );
        SearchPhaseExecutionException spe = expectThrows(
            SearchPhaseExecutionException.class,
            () -> client().prepareSearch("catalog")
                .setRouting(Long.toString(shardRepresentativeId[1]))
                .setQuery(strictShardQuery)
                .get()
        );
        assertThat(spe.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
        assertFalse("must not leak internal IP", spe.getDetailedMessage().contains("10.99.88.77"));
        assertFalse("must not leak backend detail", spe.getDetailedMessage().contains("internal_vespa_secret"));
        failShard1.set(false);

        // 6. Client validation errors (mismatched driver block / explicit metric on Vespa) fail fast with HTTP 400
        //    EVEN WHEN fallback_on_error=true!
        ExternalKnnQueryBuilder mismatchedBlock = new ExternalKnnQueryBuilder(
            "vespa_main",
            "products",
            "embedding",
            new float[] { 1.0f, 0.0f },
            "ext_id",
            10,
            null,
            null,
            null,
            true,
            ExecutionMode.COORDINATOR,
            new RedisQueryOptions(64, null, null),
            () -> service
        );
        expectThrows(IllegalArgumentException.class, () -> client().prepareSearch("catalog").setQuery(mismatchedBlock).get());

        ExternalKnnQueryBuilder metricNotAllowedOnVespa = new ExternalKnnQueryBuilder(
            "vespa_main",
            "products",
            "embedding",
            new float[] { 1.0f, 0.0f },
            "ext_id",
            10,
            null,
            null,
            DistanceMetric.COSINE,
            true,
            ExecutionMode.COORDINATOR,
            null,
            () -> service
        );
        expectThrows(IllegalArgumentException.class, () -> client().prepareSearch("catalog").setQuery(metricNotAllowedOnVespa).get());

        // 7. Partial coverage emits degradation headers in BOTH coordinator and shard modes (H4, H16)
        partialCoverageMode.set(true);
        try {
            ExternalKnnQueryBuilder partialCoord = new ExternalKnnQueryBuilder(
                "vespa_main",
                "products",
                "embedding",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                10,
                "catalog",
                null,
                null,
                true,
                ExecutionMode.COORDINATOR,
                null,
                () -> service
            );
            Map<String, List<String>> coordHeaders = executeCapturingHeaders(
                new SearchSourceBuilder().query(partialCoord).size(10)
            );
            assertThat(coordHeaders.get(ExternalKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
            assertFalse(coordHeaders.get(ExternalKnnService.WARNING_HEADER).isEmpty());
            assertTrue(coordHeaders.get(ExternalKnnService.DEGRADED_REASON_HEADER).get(0).contains("partial"));

            ExternalKnnQueryBuilder partialShard = new ExternalKnnQueryBuilder(
                "vespa_main",
                "products",
                "embedding",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                10,
                null,
                null,
                null,
                true,
                ExecutionMode.SHARD,
                null,
                () -> service
            );
            Map<String, List<String>> shardPartialHeaders = executeCapturingHeaders(
                new SearchSourceBuilder().query(partialShard).size(10)
            );
            assertThat("shard-mode partial coverage must propagate X-External-Knn-Degraded", shardPartialHeaders.get(ExternalKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
            assertFalse(shardPartialHeaders.get(ExternalKnnService.WARNING_HEADER).isEmpty());
        } finally {
            partialCoverageMode.set(false);
        }

        // 8. Shard-mode outage with fallback_on_error=true emits sanitized degradation headers (H4).
        //    Route deterministically to the failing shard 1 so ES's single-shard ThreadContext carries
        //    shard 1's response headers without racing against healthy sibling shards.
        failShard1.set(true);
        try {
            Map<String, List<String>> shardFailHeaders = executeCapturingHeaders(
                new SearchSourceBuilder().query(fallbackShardQuery).size(10),
                Long.toString(shardRepresentativeId[1])
            );
            assertThat("shard-mode fallback must emit X-External-Knn-Degraded", shardFailHeaders.get(ExternalKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
            String shardReason = shardFailHeaders.get(ExternalKnnService.DEGRADED_REASON_HEADER).get(0);
            assertTrue("expected backend protocol error in shard degradation header: " + shardReason, shardReason.contains("backend protocol error"));
            assertFalse(shardReason.contains("10.99.88.77"));
            assertFalse(shardReason.contains("internal_vespa_secret"));
        } finally {
            failShard1.set(false);
        }

        // 9. id_from_match_features=true Phase-1-only extraction end-to-end (H16)
        matchFeaturesMode.set(true);
        try {
            resetAll();
            ExternalKnnQueryBuilder mfQuery = new ExternalKnnQueryBuilder(
                "vespa_main",
                "products",
                "embedding",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                10,
                null,
                null,
                null,
                false,
                ExecutionMode.SHARD,
                new VespaQueryOptions("semantic_hnsw", "q", null, null, null, null, true, null, null, null, null),
                () -> service
            );
            assertResponse(client().prepareSearch("catalog").setQuery(mfQuery).setSize(10), mfResp -> {
                assertThat(mfResp.getFailedShards(), equalTo(0));
                assertThat(mfResp.getHits().getHits().length, equalTo(3));
                assertThat(mfResp.getHits().getAt(0).getId(), equalTo(Long.toString(shardRepresentativeId[0])));
            });
            for (int s = 0; s < 3; s++) {
                assertThat(vespaShards[s].lastRequest().body(), containsString("select matchfeatures from products"));
                assertFalse(vespaShards[s].lastRequest().body().contains("presentation.summary"));
            }

            // 10. Native ES _id + vespa.id_field="ext_id" + id_from_match_features=true (no ext_id field in ES)
            client().admin()
                .indices()
                .prepareCreate("catalog_id_only")
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 3)
                        .put("index.number_of_replicas", 0)
                        .put("index.external_knn.routing_id_field", "_id")
                )
                .setMapping("{\"properties\":{\"title\":{\"type\":\"text\"}}}")
                .get();
            for (int s = 0; s < 3; s++) {
                client().prepareIndex("catalog_id_only")
                    .setId(Long.toString(shardRepresentativeId[s]))
                    .setSource("title", "vespa id only doc " + shardRepresentativeId[s])
                    .get();
            }
            client().admin().indices().prepareRefresh("catalog_id_only").get();

            resetAll();
            String idOnlyShardJson = """
                {
                  "size": 10,
                  "query": {
                    "external_knn": {
                      "provider": "vespa_main",
                      "execution_mode": "shard",
                      "index": "products",
                      "field": "embedding",
                      "vector": [1.0, 0.0],
                      "id_field": "_id",
                      "k": 10,
                      "fallback_on_error": false,
                      "vespa": {
                        "ranking_profile": "semantic_hnsw",
                        "query_tensor": "q",
                        "id_field": "ext_id",
                        "id_from_match_features": true
                      }
                    }
                  }
                }
                """;
            assertResponse(client().prepareSearch("catalog_id_only").setSource(parseSource(idOnlyShardJson)), resp -> {
                assertThat(resp.getFailedShards(), equalTo(0));
                assertThat(resp.getHits().getHits().length, equalTo(3));
                assertThat(resp.getHits().getAt(0).getId(), equalTo(Long.toString(shardRepresentativeId[0])));
            });

            resetAll();
            String idOnlyCoordJson = """
                {
                  "size": 10,
                  "query": {
                    "external_knn": {
                      "provider": "vespa_main",
                      "execution_mode": "coordinator",
                      "index": "products",
                      "field": "embedding",
                      "vector": [1.0, 0.0],
                      "id_field": "_id",
                      "k": 10,
                      "target_index": "catalog_id_only",
                      "fallback_on_error": false,
                      "vespa": {
                        "ranking_profile": "semantic_hnsw",
                        "query_tensor": "q",
                        "id_field": "ext_id",
                        "id_from_match_features": true
                      }
                    }
                  }
                }
                """;
            assertResponse(client().prepareSearch("catalog_id_only").setSource(parseSource(idOnlyCoordJson)), resp -> {
                assertThat(resp.getFailedShards(), equalTo(0));
                assertThat(resp.getHits().getHits().length, equalTo(1));
                int totalCalls = vespaShards[0].requestCount() + vespaShards[1].requestCount() + vespaShards[2].requestCount();
                assertThat(totalCalls, equalTo(1));
            });
        } finally {
            matchFeaturesMode.set(false);
        }
    }

    private Map<String, List<String>> executeCapturingHeaders(SearchSourceBuilder source) throws Exception {
        return executeCapturingHeaders(source, null);
    }

    private Map<String, List<String>> executeCapturingHeaders(SearchSourceBuilder source, String routing) throws Exception {
        ThreadContext threadContext = getInstanceFromNode(ThreadPool.class).getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<Throwable> errRef = new AtomicReference<>();
            Map<String, List<String>> responseHeaders = new ConcurrentHashMap<>();
            var req = client().prepareSearch("catalog").setSource(source);
            if (routing != null) {
                req.setRouting(routing);
            }
            req.execute(new ActionListener<>() {
                @Override
                public void onResponse(SearchResponse resp) {
                    try {
                        responseHeaders.putAll(threadContext.getResponseHeaders());
                        assertThat(resp.getFailedShards(), equalTo(0));
                    } catch (Throwable t) {
                        errRef.set(t);
                    } finally {
                        latch.countDown();
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    errRef.set(e);
                    latch.countDown();
                }
            });
            assertTrue(latch.await(10, TimeUnit.SECONDS));
            if (errRef.get() != null) {
                throw new AssertionError("Search failed", errRef.get());
            }
            return responseHeaders;
        }
    }

    private SearchSourceBuilder parseSource(String json) throws Exception {
        NamedXContentRegistry registry = node().injector().getInstance(NamedXContentRegistry.class);
        XContentParserConfiguration cfg = XContentParserConfiguration.EMPTY.withRegistry(registry);
        try (XContentParser parser = XContentType.JSON.xContent().createParser(cfg, json)) {
            return new SearchSourceBuilder().parseXContent(parser, true, f -> true);
        }
    }

    private void resetAll() {
        for (MockVespaServer srv : vespaShards) {
            srv.resetCounts();
        }
    }
}
