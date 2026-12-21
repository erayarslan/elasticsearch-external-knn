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
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugin.externalknn.driver.qdrant.ForkJoinCommonPoolThreadFilter;
import org.elasticsearch.plugin.externalknn.driver.qdrant.MockQdrantServer;
import org.elasticsearch.plugin.externalknn.driver.qdrant.QdrantQueryOptions;
import org.elasticsearch.plugin.externalknn.driver.vespa.VespaQueryOptions;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;
import org.elasticsearch.plugin.externalknn.es.ExternalKnnQueryBuilder;
import org.elasticsearch.plugin.externalknn.es.ShardPartitioner;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.ExecutionMode;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * End-to-end 3-shard Elasticsearch 9.2.1 integration test verifying the Qdrant driver across both
 * {@code coordinator} (scatter-gather) and {@code shard} (1-hop local) execution modes, exact ES
 * cosine score parity, JSON filter validation, and fail-fast/degradation semantics.
 */
@ThreadLeakFilters(defaultFilters = true, filters = ForkJoinCommonPoolThreadFilter.class)
public class ExternalKnnQdrantSingleNodeTests extends ESSingleNodeTestCase {

    private static final MockQdrantServer[] qdrantShards = new MockQdrantServer[3];
    private static final AtomicBoolean failAll = new AtomicBoolean(false);
    private static final AtomicBoolean failShard1 = new AtomicBoolean(false);
    private static final AtomicBoolean payloadIdMode = new AtomicBoolean(false);
    private static final AtomicReference<String> requiredApiKey = new AtomicReference<>(null);
    private static final long[] shardRepresentativeId = new long[3];

    @BeforeClass
    public static void startQdrantShards() throws Exception {
        for (int s = 0; s < 3; s++) {
            final int shardIdx = s;
            qdrantShards[s] = MockQdrantServer.http(req -> {
                String expectedKey = requiredApiKey.get();
                if (expectedKey != null && expectedKey.equals(req.header("api-key")) == false) {
                    return MockQdrantServer.MockResponse.statusJson(401, "{\"status\":{\"error\":\"unauthorized\"}}");
                }
                if (failAll.get() || (shardIdx == 1 && failShard1.get())) {
                    return MockQdrantServer.MockResponse.statusJson(500, "{\"status\":{\"error\":\"10.88.77.66 internal_secret\"}}");
                }
                long repId = shardRepresentativeId[shardIdx];
                if (repId <= 0L) {
                    return MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[0], new double[0]));
                }
                // Raw Qdrant cosines: shard0=0.96 (ES 0.98), shard1=0.78 (ES 0.89), shard2=0.60 (ES 0.80)
                double rawCos = 0.96d - (shardIdx * 0.18d);
                if (payloadIdMode.get()) {
                    String payloadJson = "{\"result\":{\"points\":[{\"id\":\"uuid-"
                        + repId
                        + "\",\"score\":"
                        + rawCos
                        + ",\"payload\":{\"ext_id\":"
                        + repId
                        + "}}]},\"status\":\"ok\",\"time\":0.001}";
                    return MockQdrantServer.MockResponse.okJson(payloadJson);
                }
                return MockQdrantServer.MockResponse.okJson(
                    MockQdrantServer.queryResponseJson(new long[] { repId }, new double[] { rawCos })
                );
            });
        }
    }

    @AfterClass
    public static void stopQdrantShards() {
        for (int s = 0; s < 3; s++) {
            if (qdrantShards[s] != null) {
                qdrantShards[s].close();
                qdrantShards[s] = null;
            }
        }
    }

    @Override
    public void setUp() throws Exception {
        failAll.set(false);
        failShard1.set(false);
        payloadIdMode.set(false);
        requiredApiKey.set(null);
        for (int s = 0; s < 3; s++) {
            shardRepresentativeId[s] = 0L;
            qdrantShards[s].resetRecorded();
        }
        super.setUp();
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(ExternalKnnPlugin.class);
    }

    @Override
    protected Settings nodeSettings() {
        return Settings.builder()
            .put(super.nodeSettings())
            .put("external_knn.default_provider", "qdrant_main")
            .put("external_knn.providers.qdrant_main.type", "qdrant")
            .putList(
                "external_knn.providers.qdrant_main.endpoints",
                qdrantShards[0].baseUrl(),
                qdrantShards[1].baseUrl(),
                qdrantShards[2].baseUrl()
            )
            .put("external_knn.providers.qdrant_main.scatter_gather", true)
            .put("external_knn.providers.qdrant_main.allow_partial_results", false)
            .put("external_knn.providers.qdrant_main.hnsw_ef", 100)
            .put("external_knn.providers.qdrant_main.timeout", "3s")
            .build();
    }

    public void testQdrantCoordinatorAndShardModesEndToEnd() throws Exception {
        client().admin()
            .indices()
            .prepareCreate("catalog")
            .setSettings(Settings.builder().put("index.number_of_shards", 3).put("index.number_of_replicas", 0))
            .setMapping("{\"properties\":{\"ext_id\":{\"type\":\"long\"},\"title\":{\"type\":\"text\"}}}")
            .get();

        IndexMetadata meta = ShardPartitioner.resolvePartitionableIndex(
            node().injector().getInstance(org.elasticsearch.cluster.service.ClusterService.class).state(),
            "catalog"
        );
        for (long id = 1; id < 200; id++) {
            int shard = ShardPartitioner.computeShardId(meta, Long.toString(id));
            if (shardRepresentativeId[shard] == 0L) {
                shardRepresentativeId[shard] = id;
                client().prepareIndex("catalog")
                    .setId(Long.toString(id))
                    .setSource("ext_id", id, "title", "wireless headphones shard " + shard)
                    .get();
            }
            if (shardRepresentativeId[0] > 0 && shardRepresentativeId[1] > 0 && shardRepresentativeId[2] > 0) {
                break;
            }
        }
        client().admin().indices().prepareRefresh("catalog").get();

        ExternalKnnService service = node().injector().getInstance(ExternalKnnService.class);

        // 1. Coordinator mode via real JSON DSL (scatter-gather across all 3 Qdrant shards -> exact ES cosine scores)
        String coordJson = """
            {
              "size": 10,
              "query": {
                "external_knn": {
                  "provider": "qdrant_main",
                  "index": "bench_qdrant",
                  "field": "embedding",
                  "vector": [0.6, 0.8],
                  "id_field": "ext_id",
                  "k": 10,
                  "target_index": "catalog",
                  "filter": "{\\"must\\":[{\\"key\\":\\"category\\",\\"match\\":{\\"value\\":\\"cat_0\\"}}]}",
                  "metric": "cosine",
                  "fallback_on_error": false,
                  "execution_mode": "coordinator",
                  "qdrant": {
                    "hnsw_ef": 100,
                    "exact": false,
                    "id_from_point_id": true
                  }
                }
              }
            }
            """;
        assertResponse(client().prepareSearch("catalog").setSource(parseSource(coordJson)), coordResp -> {
            assertThat(coordResp.getHits().getHits().length, equalTo(3));
            SearchHit topHit = coordResp.getHits().getAt(0);
            assertThat(Long.parseLong(topHit.getId()), equalTo(shardRepresentativeId[0]));
            assertThat((double) topHit.getScore(), closeTo((1.0d + 0.96d) / 2.0d, 1e-5));
        });
        for (int s = 0; s < 3; s++) {
            assertThat(qdrantShards[s].requestCount(), equalTo(1));
            assertThat(qdrantShards[s].lastRequest().body(), containsString("\"hnsw_ef\":100"));
        }

        // Coordinator query builder for fail-fast assertion below
        ExternalKnnQueryBuilder coordQuery = new ExternalKnnQueryBuilder(
            "qdrant_main",
            "bench_qdrant",
            "embedding",
            new float[] { 0.6f, 0.8f },
            "ext_id",
            10,
            "catalog",
            "{\"must\":[{\"key\":\"category\",\"match\":{\"value\":\"cat_0\"}}]}",
            DistanceMetric.COSINE,
            false,
            ExecutionMode.COORDINATOR,
            new QdrantQueryOptions(100, false, null, null, null, true, false, null),
            () -> service
        );

        // 2. Shard mode (1-hop local: each ES shard hits ONLY its aligned Qdrant shard)
        for (int s = 0; s < 3; s++) {
            qdrantShards[s].resetRecorded();
        }
        ExternalKnnQueryBuilder shardQuery = new ExternalKnnQueryBuilder(
            "qdrant_main",
            "bench_qdrant",
            "embedding",
            new float[] { 0.6f, 0.8f },
            "ext_id",
            10,
            null,
            null,
            DistanceMetric.COSINE,
            false,
            ExecutionMode.SHARD,
            new QdrantQueryOptions(100, false, null, null, "shard_{shard_id}", true, false, null),
            () -> service
        );
        assertResponse(client().prepareSearch("catalog").setSource(new SearchSourceBuilder().query(shardQuery).size(10)), shardResp -> {
            assertThat(shardResp.getHits().getHits().length, equalTo(3));
        });
        for (int s = 0; s < 3; s++) {
            assertThat(qdrantShards[s].requestCount(), equalTo(1));
            assertThat(qdrantShards[s].lastRequest().body(), containsString("\"shard_key\":\"shard_" + s + "\""));
        }

        // 3. Strict 400 validation: mismatched driver options block & invalid JSON filter
        ExternalKnnQueryBuilder wrongOpts = new ExternalKnnQueryBuilder(
            "qdrant_main",
            "bench_qdrant",
            "embedding",
            new float[] { 1f, 0f },
            "ext_id",
            5,
            null,
            null,
            DistanceMetric.COSINE,
            true,
            ExecutionMode.COORDINATOR,
            VespaQueryOptions.EMPTY,
            () -> service
        );
        IllegalArgumentException badOptEx = expectThrows(
            IllegalArgumentException.class,
            () -> client().prepareSearch("catalog").setSource(new SearchSourceBuilder().query(wrongOpts)).get()
        );
        assertThat(badOptEx.getMessage(), containsString("qdrant"));

        // 4. Outage: coordinator fallback_on_error=true degrades to lexical clause WITH sanitized headers;
        //    fallback_on_error=false fails sanitized 500
        failAll.set(true);
        BoolQueryBuilder hybridFallback = QueryBuilders.boolQuery()
            .should(QueryBuilders.matchQuery("title", "wireless"))
            .should(
                new ExternalKnnQueryBuilder(
                    "qdrant_main",
                    "bench_qdrant",
                    "embedding",
                    new float[] { 1f, 0f },
                    "ext_id",
                    5,
                    "catalog",
                    null,
                    DistanceMetric.COSINE,
                    true,
                    ExecutionMode.COORDINATOR,
                    QdrantQueryOptions.EMPTY,
                    () -> service
                )
            );
        Map<String, List<String>> coordHeaders = executeCapturingHeaders(
            new SearchSourceBuilder().query(hybridFallback).size(10),
            3L
        );
        assertThat(coordHeaders.get(ExternalKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
        String coordReason = coordHeaders.get(ExternalKnnService.DEGRADED_REASON_HEADER).get(0);
        assertTrue("expected protocol error classification: " + coordReason, coordReason.contains("backend protocol error"));
        assertFalse(coordReason.contains("10.88.77.66"));
        assertFalse(coordReason.contains("internal_secret"));
        assertTrue(coordHeaders.get(ExternalKnnService.WARNING_HEADER).get(0).startsWith("299 Elasticsearch-external-knn "));

        ElasticsearchException failFast = expectThrows(
            ElasticsearchException.class,
            () -> client().prepareSearch("catalog").setSource(new SearchSourceBuilder().query(coordQuery)).get()
        );
        assertThat(failFast.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
        assertFalse(failFast.getMessage().contains("10.88.77.66"));
        assertFalse(failFast.getMessage().contains("internal_secret"));
        failAll.set(false);

        // 5. Shard-mode outage with size:0 + request_cache=true must NOT poison request cache upon recovery,
        //    and shard-mode outage emits sanitized degradation headers (H4).
        failShard1.set(true);
        ExternalKnnQueryBuilder shardFallback = new ExternalKnnQueryBuilder(
            "qdrant_main",
            "bench_qdrant_{shard_id}",
            "embedding",
            new float[] { 0.6f, 0.8f },
            "ext_id",
            10,
            null,
            null,
            DistanceMetric.COSINE,
            true,
            ExecutionMode.SHARD,
            QdrantQueryOptions.EMPTY,
            () -> service
        );
        assertResponse(
            client().prepareSearch("catalog").setQuery(shardFallback).setSize(0).setRequestCache(true),
            degraded -> assertThat(degraded.getHits().getTotalHits().value(), equalTo(2L))
        );
        // Route directly to failing shard 1 so ES deterministically carries shard 1's ThreadContext response headers
        Map<String, List<String>> shardHeaders = executeCapturingHeaders(
            new SearchSourceBuilder().query(shardFallback).size(10),
            0L,
            false,
            Long.toString(shardRepresentativeId[1])
        );
        assertThat("shard-mode fallback must emit X-External-Knn-Degraded", shardHeaders.get(ExternalKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
        String shardReason = shardHeaders.get(ExternalKnnService.DEGRADED_REASON_HEADER).get(0);
        assertTrue(shardReason.contains("backend protocol error"));
        assertFalse(shardReason.contains("10.88.77.66"));
        assertFalse(shardReason.contains("internal_secret"));

        // Recover shard 1 without index refresh -> request_cache must NOT serve stale 2-hit fallback
        failShard1.set(false);
        assertResponse(
            client().prepareSearch("catalog").setQuery(shardFallback).setSize(0).setRequestCache(true),
            recovered -> assertThat(recovered.getHits().getTotalHits().value(), equalTo(3L))
        );

        // 6. id_from_point_id=false payload extraction + {shard_id} collection path substitution (H16)
        payloadIdMode.set(true);
        try {
            for (int s = 0; s < 3; s++) {
                qdrantShards[s].resetRecorded();
            }
            ExternalKnnQueryBuilder payloadShardQuery = new ExternalKnnQueryBuilder(
                "qdrant_main",
                "bench_qdrant_{shard_id}",
                "embedding",
                new float[] { 0.6f, 0.8f },
                "ext_id",
                10,
                null,
                null,
                DistanceMetric.COSINE,
                false,
                ExecutionMode.SHARD,
                new QdrantQueryOptions(100, false, null, null, null, false, false, null),
                () -> service
            );
            assertResponse(
                client().prepareSearch("catalog").setSource(new SearchSourceBuilder().query(payloadShardQuery).size(10)),
                payloadResp -> assertThat(payloadResp.getHits().getHits().length, equalTo(3))
            );
            for (int s = 0; s < 3; s++) {
                assertThat(qdrantShards[s].lastRequest().path(), containsString("/collections/bench_qdrant_" + s + "/points/query"));
                assertThat(qdrantShards[s].lastRequest().body(), containsString("\"with_payload\":{\"include\":[\"ext_id\"]}"));
            }
        } finally {
            payloadIdMode.set(false);
        }

        // 7. End-to-end ExternalKnnPlugin.reload(Settings) for an HTTP driver (C1 + H10):
        //    live API-key rotation survives closing the reload MockSecureSettings (simulating ES 9.2.1 KeyStoreWrapper.close),
        //    and a failed phase-1 reload preserves the previously active API key.
        ExternalKnnPlugin plugin = getInstanceFromNode(PluginsService.class)
            .filterPlugins(ExternalKnnPlugin.class)
            .findFirst()
            .orElseThrow();
        try {
            MockSecureSettings reloadV1 = new MockSecureSettings();
            reloadV1.setString("external_knn.providers.qdrant_main.api_key", "qdrant-key-v1");
            plugin.reload(Settings.builder().setSecureSettings(reloadV1).build());
            reloadV1.close();

            requiredApiKey.set("qdrant-key-v1");
            assertResponse(client().prepareSearch("catalog").setSource(new SearchSourceBuilder().query(coordQuery).size(10)), resp -> {
                assertThat(resp.getHits().getHits().length, equalTo(3));
            });

            // Phase-1 validation failure (corrupted PEM ca_cert) must reject reload without breaking qdrant-key-v1
            MockSecureSettings badReload = new MockSecureSettings();
            badReload.setString("external_knn.providers.qdrant_main.api_key", "qdrant-key-should-not-apply");
            badReload.setString("external_knn.providers.qdrant_main.tls.ca_cert", "NOT-A-VALID-PEM");
            expectThrows(IllegalArgumentException.class, () -> plugin.reload(Settings.builder().setSecureSettings(badReload).build()));
            badReload.close();
            assertResponse(client().prepareSearch("catalog").setSource(new SearchSourceBuilder().query(coordQuery).size(10)), resp -> {
                assertThat(resp.getHits().getHits().length, equalTo(3));
            });

            // Rotate cleanly to v2
            MockSecureSettings reloadV2 = new MockSecureSettings();
            reloadV2.setString("external_knn.providers.qdrant_main.api_key", "qdrant-key-v2");
            plugin.reload(Settings.builder().setSecureSettings(reloadV2).build());
            reloadV2.close();
            requiredApiKey.set("qdrant-key-v2");
            assertResponse(client().prepareSearch("catalog").setSource(new SearchSourceBuilder().query(coordQuery).size(10)), resp -> {
                assertThat(resp.getHits().getHits().length, equalTo(3));
            });
        } finally {
            requiredApiKey.set(null);
            MockSecureSettings clearKey = new MockSecureSettings();
            plugin.reload(Settings.builder().setSecureSettings(clearKey).build());
            clearKey.close();
        }
    }

    public void testKeywordAndEsIdTermsEnumEndToEndCoordinatorAndShardModes() throws Exception {
        // 1. Index mapped with ext_id as keyword (plus routing_id_field) — zero LongPoint / BKD tree!
        client().admin()
            .indices()
            .prepareCreate("catalog_kw")
            .setSettings(
                Settings.builder()
                    .put("index.number_of_shards", 3)
                    .put("index.number_of_replicas", 0)
                    .put("index.external_knn.routing_id_field", "ext_id")
            )
            .setMapping("{\"properties\":{\"ext_id\":{\"type\":\"keyword\"},\"title\":{\"type\":\"text\"}}}")
            .get();

        // 2. Index with NO ext_id field at all — resolves directly against Elasticsearch _id via TermsEnum!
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

        IndexMetadata kwMeta = ShardPartitioner.resolvePartitionableIndex(
            node().injector().getInstance(org.elasticsearch.cluster.service.ClusterService.class).state(),
            "catalog_kw"
        );
        for (int s = 0; s < 3; s++) {
            shardRepresentativeId[s] = 0L;
        }
        for (long id = 1; id < 200; id++) {
            int shard = ShardPartitioner.computeShardId(kwMeta, Long.toString(id));
            if (shardRepresentativeId[shard] == 0L) {
                shardRepresentativeId[shard] = id;
                client().prepareIndex("catalog_kw")
                    .setId(Long.toString(id))
                    .setSource("ext_id", Long.toString(id), "title", "keyword headphones shard " + shard)
                    .get();
                client().prepareIndex("catalog_id_only")
                    .setId(Long.toString(id))
                    .setSource("title", "id-only headphones shard " + shard)
                    .get();
            }
            if (shardRepresentativeId[0] > 0 && shardRepresentativeId[1] > 0 && shardRepresentativeId[2] > 0) {
                break;
            }
        }
        client().admin().indices().prepareRefresh("catalog_kw", "catalog_id_only").get();

        // Keyword ext_id: coordinator mode (partitioned) + shard mode + size:0 (COMPLETE_NO_SCORES)
        String kwCoordJson = """
            {
              "size": 10,
              "explain": true,
              "query": {
                "external_knn": {
                  "provider": "qdrant_main",
                  "index": "bench_qdrant",
                  "field": "embedding",
                  "vector": [0.6, 0.8],
                  "id_field": "ext_id",
                  "k": 10,
                  "target_index": "catalog_kw",
                  "metric": "cosine",
                  "fallback_on_error": false,
                  "execution_mode": "coordinator",
                  "qdrant": { "id_from_point_id": true }
                }
              }
            }
            """;
        assertResponse(client().prepareSearch("catalog_kw").setSource(parseSource(kwCoordJson)), resp -> {
            assertThat(resp.getHits().getHits().length, equalTo(3));
            assertThat(Long.parseLong(resp.getHits().getAt(0).getId()), equalTo(shardRepresentativeId[0]));
            assertThat((double) resp.getHits().getAt(0).getScore(), closeTo((1.0d + 0.96d) / 2.0d, 1e-5));
            assertThat((double) resp.getHits().getAt(1).getScore(), closeTo((1.0d + 0.78d) / 2.0d, 1e-5));
            assertThat((double) resp.getHits().getAt(2).getScore(), closeTo((1.0d + 0.60d) / 2.0d, 1e-5));
        });

        String kwShardJson = """
            {
              "size": 10,
              "query": {
                "external_knn": {
                  "provider": "qdrant_main",
                  "index": "bench_qdrant",
                  "field": "embedding",
                  "vector": [0.6, 0.8],
                  "id_field": "ext_id",
                  "k": 10,
                  "metric": "cosine",
                  "fallback_on_error": false,
                  "execution_mode": "shard",
                  "qdrant": { "id_from_point_id": true }
                }
              }
            }
            """;
        assertResponse(client().prepareSearch("catalog_kw").setSource(parseSource(kwShardJson)), resp -> {
            assertThat(resp.getHits().getHits().length, equalTo(3));
            assertThat(Long.parseLong(resp.getHits().getAt(0).getId()), equalTo(shardRepresentativeId[0]));
        });
        assertResponse(client().prepareSearch("catalog_kw").setSource(parseSource(kwShardJson).size(0)), resp -> {
            assertThat(resp.getHits().getTotalHits().value(), equalTo(3L));
        });

        // Native _id field (zero ext_id field in ES mapping): coordinator mode + shard mode + live delete
        String idCoordJson = """
            {
              "size": 10,
              "query": {
                "external_knn": {
                  "provider": "qdrant_main",
                  "index": "bench_qdrant",
                  "field": "embedding",
                  "vector": [0.6, 0.8],
                  "id_field": "_id",
                  "k": 10,
                  "target_index": "catalog_id_only",
                  "metric": "cosine",
                  "fallback_on_error": false,
                  "execution_mode": "coordinator",
                  "qdrant": { "id_from_point_id": true }
                }
              }
            }
            """;
        assertResponse(client().prepareSearch("catalog_id_only").setSource(parseSource(idCoordJson)), resp -> {
            assertThat(resp.getHits().getHits().length, equalTo(3));
            assertThat(Long.parseLong(resp.getHits().getAt(0).getId()), equalTo(shardRepresentativeId[0]));
            assertThat((double) resp.getHits().getAt(0).getScore(), closeTo((1.0d + 0.96d) / 2.0d, 1e-5));
        });

        String idShardJson = """
            {
              "size": 10,
              "query": {
                "external_knn": {
                  "provider": "qdrant_main",
                  "index": "bench_qdrant",
                  "field": "embedding",
                  "vector": [0.6, 0.8],
                  "id_field": "_id",
                  "k": 10,
                  "metric": "cosine",
                  "fallback_on_error": false,
                  "execution_mode": "shard",
                  "qdrant": { "id_from_point_id": true }
                }
              }
            }
            """;
        assertResponse(client().prepareSearch("catalog_id_only").setSource(parseSource(idShardJson)), resp -> {
            assertThat(resp.getHits().getHits().length, equalTo(3));
        });

        // Delete shard 0's document -> _id TermsEnum must immediately respect liveDocs!
        client().prepareDelete("catalog_id_only", Long.toString(shardRepresentativeId[0])).get();
        client().admin().indices().prepareRefresh("catalog_id_only").get();
        assertResponse(client().prepareSearch("catalog_id_only").setSource(parseSource(idCoordJson)), resp -> {
            assertThat(resp.getHits().getHits().length, equalTo(2));
            assertThat(Long.parseLong(resp.getHits().getAt(0).getId()), equalTo(shardRepresentativeId[1]));
            assertThat((double) resp.getHits().getAt(0).getScore(), closeTo((1.0d + 0.78d) / 2.0d, 1e-5));
        });
    }

    private Map<String, List<String>> executeCapturingHeaders(SearchSourceBuilder source, long expectedTotalHits) throws Exception {
        return executeCapturingHeaders(source, expectedTotalHits, false, null);
    }

    private Map<String, List<String>> executeCapturingHeaders(
        SearchSourceBuilder source,
        long expectedTotalHits,
        boolean requestCache,
        String routing
    ) throws Exception {
        ThreadContext threadContext = getInstanceFromNode(ThreadPool.class).getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<Throwable> errRef = new AtomicReference<>();
            Map<String, List<String>> responseHeaders = new ConcurrentHashMap<>();
            var req = client().prepareSearch("catalog").setSource(source).setRequestCache(requestCache);
            if (routing != null) {
                req.setRouting(routing);
            }
            req.execute(new ActionListener<>() {
                @Override
                public void onResponse(SearchResponse resp) {
                    try {
                        responseHeaders.putAll(threadContext.getResponseHeaders());
                        assertThat(resp.getFailedShards(), equalTo(0));
                        assertThat(resp.getHits().getTotalHits().value(), equalTo(expectedTotalHits));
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
}
