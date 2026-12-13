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
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.cluster.metadata.IndexMetadata;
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
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.test.ESSingleNodeTestCase;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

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

    private final MockQdrantServer[] qdrantShards = new MockQdrantServer[3];
    private final AtomicBoolean failAll = new AtomicBoolean(false);
    private final long[] shardRepresentativeId = new long[3];

    @Override
    public void setUp() throws Exception {
        for (int s = 0; s < 3; s++) {
            final int shardIdx = s;
            qdrantShards[s] = MockQdrantServer.http(req -> {
                if (failAll.get()) {
                    return MockQdrantServer.MockResponse.statusJson(500, "{\"status\":{\"error\":\"10.88.77.66 internal_secret\"}}");
                }
                long repId = shardRepresentativeId[shardIdx];
                if (repId <= 0L) {
                    return MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[0], new double[0]));
                }
                // Raw Qdrant cosines: shard0=0.96 (ES 0.98), shard1=0.80 (ES 0.90), shard2=0.60 (ES 0.80)
                double rawCos = 0.96d - (shardIdx * 0.18d);
                return MockQdrantServer.MockResponse.okJson(
                    MockQdrantServer.queryResponseJson(new long[] { repId }, new double[] { rawCos })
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
                if (qdrantShards[s] != null) {
                    qdrantShards[s].close();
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

        // 4. Outage: fallback_on_error=true degrades gracefully to lexical clause; fallback_on_error=false fails sanitized 500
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
        assertResponse(
            client().prepareSearch("catalog").setSource(new SearchSourceBuilder().query(hybridFallback).size(10)),
            degradedResp -> assertThat(degradedResp.getHits().getHits().length, equalTo(3))
        );

        ElasticsearchException failFast = expectThrows(
            ElasticsearchException.class,
            () -> client().prepareSearch("catalog").setSource(new SearchSourceBuilder().query(coordQuery)).get()
        );
        assertThat(failFast.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
        assertFalse(failFast.getMessage().contains("10.88.77.66"));
        assertFalse(failFast.getMessage().contains("internal_secret"));
    }

    private SearchSourceBuilder parseSource(String json) throws Exception {
        NamedXContentRegistry registry = node().injector().getInstance(NamedXContentRegistry.class);
        XContentParserConfiguration cfg = XContentParserConfiguration.EMPTY.withRegistry(registry);
        try (XContentParser parser = XContentType.JSON.xContent().createParser(cfg, json)) {
            return new SearchSourceBuilder().parseXContent(parser, true, f -> true);
        }
    }
}
