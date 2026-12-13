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
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugin.externalknn.driver.milvus.ForkJoinCommonPoolThreadFilter;
import org.elasticsearch.plugin.externalknn.driver.milvus.MilvusQueryOptions;
import org.elasticsearch.plugin.externalknn.driver.milvus.MockMilvusServer;
import org.elasticsearch.plugin.externalknn.driver.qdrant.QdrantQueryOptions;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;
import org.elasticsearch.plugin.externalknn.es.ExternalKnnQueryBuilder;
import org.elasticsearch.plugin.externalknn.es.ShardPartitioner;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.ExecutionMode;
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
 * End-to-end 3-shard Elasticsearch 9.2.1 integration test verifying the Milvus v2 REST driver
 * across {@code coordinator} (scatter-gather) and {@code shard} (1-hop local) execution modes,
 * exact ES cosine score parity, filter validation, and fail-fast/degradation semantics.
 */
@ThreadLeakFilters(defaultFilters = true, filters = ForkJoinCommonPoolThreadFilter.class)
public class ExternalKnnMilvusSingleNodeTests extends ESSingleNodeTestCase {

    private final MockMilvusServer[] milvusShards = new MockMilvusServer[3];
    private final AtomicBoolean failAll = new AtomicBoolean(false);
    private final AtomicBoolean failShard1 = new AtomicBoolean(false);
    private final AtomicBoolean entityFieldIdMode = new AtomicBoolean(false);
    private final long[] shardRepresentativeId = new long[3];

    @Override
    public void setUp() throws Exception {
        for (int s = 0; s < 3; s++) {
            final int shardIdx = s;
            milvusShards[s] = MockMilvusServer.http(req -> {
                if (failAll.get() || (shardIdx == 1 && failShard1.get())) {
                    return MockMilvusServer.MockResponse.statusJson(500, "{\"code\":500,\"message\":\"10.77.88.99 internal_secret\"}");
                }
                long repId = shardRepresentativeId[shardIdx];
                if (repId <= 0L) {
                    return MockMilvusServer.MockResponse.okJson(MockMilvusServer.searchResponseJson(new long[0], new double[0]));
                }
                double rawCos = 0.96d - (shardIdx * 0.18d);
                if (entityFieldIdMode.get()) {
                    String entityJson = "{\"code\":0,\"data\":[{\"id\":\"pk-uuid-"
                        + repId
                        + "\",\"distance\":"
                        + rawCos
                        + ",\"ext_id\":"
                        + repId
                        + "}]}";
                    return MockMilvusServer.MockResponse.okJson(entityJson);
                }
                return MockMilvusServer.MockResponse.okJson(
                    MockMilvusServer.searchResponseJson(new long[] { repId }, new double[] { rawCos })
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
                if (milvusShards[s] != null) {
                    milvusShards[s].close();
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
            .put("external_knn.default_provider", "milvus_main")
            .put("external_knn.providers.milvus_main.type", "milvus")
            .putList(
                "external_knn.providers.milvus_main.endpoints",
                milvusShards[0].baseUrl(),
                milvusShards[1].baseUrl(),
                milvusShards[2].baseUrl()
            )
            .put("external_knn.providers.milvus_main.scatter_gather", true)
            .put("external_knn.providers.milvus_main.allow_partial_results", false)
            .put("external_knn.providers.milvus_main.ef", 100)
            .put("external_knn.providers.milvus_main.consistency_level", "Eventually")
            .put("external_knn.providers.milvus_main.timeout", "3s")
            .build();
    }

    public void testMilvusCoordinatorAndShardModesEndToEnd() throws Exception {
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

        // 1. Coordinator mode via real JSON DSL (scatter-gather across all 3 Milvus shards -> exact ES cosine scores)
        String coordJson = """
            {
              "size": 10,
              "query": {
                "external_knn": {
                  "provider": "milvus_main",
                  "index": "bench_milvus",
                  "field": "embedding",
                  "vector": [0.6, 0.8],
                  "id_field": "ext_id",
                  "k": 10,
                  "target_index": "catalog",
                  "filter": "category == \\"cat_0\\"",
                  "metric": "cosine",
                  "fallback_on_error": false,
                  "execution_mode": "coordinator",
                  "milvus": {
                    "ef": 100,
                    "consistency_level": "Eventually",
                    "id_from_primary_key": true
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
            assertThat(milvusShards[s].requestCount(), equalTo(1));
            assertThat(milvusShards[s].lastRequest().body(), containsString("\"ef\":100"));
            assertThat(milvusShards[s].lastRequest().body(), containsString("\"consistencyLevel\":\"Eventually\""));
        }

        ExternalKnnQueryBuilder coordQuery = new ExternalKnnQueryBuilder(
            "milvus_main",
            "bench_milvus",
            "embedding",
            new float[] { 0.6f, 0.8f },
            "ext_id",
            10,
            "catalog",
            "category == \"cat_0\"",
            DistanceMetric.COSINE,
            false,
            ExecutionMode.COORDINATOR,
            new MilvusQueryOptions(null, 100, null, null, null, null, "Eventually", true),
            () -> service
        );

        // 2. Shard mode (1-hop local: each ES shard hits ONLY its aligned Milvus shard)
        for (int s = 0; s < 3; s++) {
            milvusShards[s].resetRecorded();
        }
        ExternalKnnQueryBuilder shardQuery = new ExternalKnnQueryBuilder(
            "milvus_main",
            "bench_milvus",
            "embedding",
            new float[] { 0.6f, 0.8f },
            "ext_id",
            10,
            null,
            null,
            DistanceMetric.COSINE,
            false,
            ExecutionMode.SHARD,
            new MilvusQueryOptions(null, 100, null, null, null, List.of("shard_{shard_id}"), "Eventually", true),
            () -> service
        );
        assertResponse(client().prepareSearch("catalog").setSource(new SearchSourceBuilder().query(shardQuery).size(10)), shardResp -> {
            assertThat(shardResp.getHits().getHits().length, equalTo(3));
        });
        for (int s = 0; s < 3; s++) {
            assertThat(milvusShards[s].requestCount(), equalTo(1));
            assertThat(milvusShards[s].lastRequest().body(), containsString("\"partitionNames\":[\"shard_" + s + "\"]"));
        }

        // 3. Strict 400 validation: mismatched driver options block
        ExternalKnnQueryBuilder wrongOpts = new ExternalKnnQueryBuilder(
            "milvus_main",
            "bench_milvus",
            "embedding",
            new float[] { 1f, 0f },
            "ext_id",
            5,
            null,
            null,
            DistanceMetric.COSINE,
            true,
            ExecutionMode.COORDINATOR,
            QdrantQueryOptions.EMPTY,
            () -> service
        );
        IllegalArgumentException badOptEx = expectThrows(
            IllegalArgumentException.class,
            () -> client().prepareSearch("catalog").setSource(new SearchSourceBuilder().query(wrongOpts)).get()
        );
        assertThat(badOptEx.getMessage(), containsString("milvus"));

        // 4. Outage: coordinator fallback_on_error=true degrades to lexical clause WITH sanitized headers
        //    and H7 protocol-error classification; fallback_on_error=false fails sanitized 500
        failAll.set(true);
        BoolQueryBuilder hybridFallback = QueryBuilders.boolQuery()
            .should(QueryBuilders.matchQuery("title", "wireless"))
            .should(
                new ExternalKnnQueryBuilder(
                    "milvus_main",
                    "bench_milvus",
                    "embedding",
                    new float[] { 1f, 0f },
                    "ext_id",
                    5,
                    "catalog",
                    null,
                    DistanceMetric.COSINE,
                    true,
                    ExecutionMode.COORDINATOR,
                    MilvusQueryOptions.EMPTY,
                    () -> service
                )
            );
        Map<String, List<String>> coordHeaders = executeCapturingHeaders(
            new SearchSourceBuilder().query(hybridFallback).size(10),
            3L,
            false
        );
        assertThat(coordHeaders.get(ExternalKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
        String coordReason = coordHeaders.get(ExternalKnnService.DEGRADED_REASON_HEADER).get(0);
        assertTrue("H7: MilvusProtocolException must classify as backend protocol error: " + coordReason, coordReason.contains("backend protocol error"));
        assertFalse(coordReason.contains("10.77.88.99"));
        assertFalse(coordReason.contains("internal_secret"));
        assertTrue(coordHeaders.get(ExternalKnnService.WARNING_HEADER).get(0).startsWith("299 Elasticsearch-external-knn "));

        ElasticsearchException failFast = expectThrows(
            ElasticsearchException.class,
            () -> client().prepareSearch("catalog").setSource(new SearchSourceBuilder().query(coordQuery)).get()
        );
        assertThat(failFast.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
        assertFalse(failFast.getMessage().contains("10.77.88.99"));
        assertFalse(failFast.getMessage().contains("internal_secret"));
        failAll.set(false);

        // 5. Shard-mode outage with size:0 + request_cache=true must NOT poison request cache upon recovery,
        //    and shard-mode outage emits sanitized degradation headers (H4, H7).
        failShard1.set(true);
        ExternalKnnQueryBuilder shardFallback = new ExternalKnnQueryBuilder(
            "milvus_main",
            "bench_milvus_{shard_id}",
            "embedding",
            new float[] { 0.6f, 0.8f },
            "ext_id",
            10,
            null,
            null,
            DistanceMetric.COSINE,
            true,
            ExecutionMode.SHARD,
            MilvusQueryOptions.EMPTY,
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
        assertTrue("H7: Milvus shard protocol error header: " + shardReason, shardReason.contains("backend protocol error"));
        assertFalse(shardReason.contains("10.77.88.99"));
        assertFalse(shardReason.contains("internal_secret"));

        // Recover shard 1 without index refresh -> request_cache must NOT serve stale 2-hit fallback
        failShard1.set(false);
        assertResponse(
            client().prepareSearch("catalog").setQuery(shardFallback).setSize(0).setRequestCache(true),
            recovered -> assertThat(recovered.getHits().getTotalHits().value(), equalTo(3L))
        );

        // 6. id_from_primary_key=false entity field extraction + {shard_id} collection name substitution (H16)
        entityFieldIdMode.set(true);
        try {
            for (int s = 0; s < 3; s++) {
                milvusShards[s].resetRecorded();
            }
            ExternalKnnQueryBuilder entityShardQuery = new ExternalKnnQueryBuilder(
                "milvus_main",
                "bench_milvus_{shard_id}",
                "embedding",
                new float[] { 0.6f, 0.8f },
                "ext_id",
                10,
                null,
                null,
                DistanceMetric.COSINE,
                false,
                ExecutionMode.SHARD,
                new MilvusQueryOptions(null, 100, null, null, null, null, "Eventually", false),
                () -> service
            );
            assertResponse(
                client().prepareSearch("catalog").setSource(new SearchSourceBuilder().query(entityShardQuery).size(10)),
                entityResp -> assertThat(entityResp.getHits().getHits().length, equalTo(3))
            );
            for (int s = 0; s < 3; s++) {
                assertThat(milvusShards[s].lastRequest().body(), containsString("\"collectionName\":\"bench_milvus_" + s + "\""));
                assertThat(milvusShards[s].lastRequest().body(), containsString("\"outputFields\":[\"ext_id\"]"));
            }
        } finally {
            entityFieldIdMode.set(false);
        }
    }

    private Map<String, List<String>> executeCapturingHeaders(
        SearchSourceBuilder source,
        long expectedTotalHits,
        boolean requestCache
    ) throws Exception {
        return executeCapturingHeaders(source, expectedTotalHits, requestCache, null);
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
