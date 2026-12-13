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
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugin.externalknn.driver.redis.MockRedisServer;
import org.elasticsearch.plugin.externalknn.driver.redis.RedisQueryOptions;
import org.elasticsearch.plugin.externalknn.driver.vespa.ForkJoinCommonPoolThreadFilter;
import org.elasticsearch.plugin.externalknn.driver.vespa.MockVespaServer;
import org.elasticsearch.plugin.externalknn.driver.vespa.VespaQueryOptions;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;
import org.elasticsearch.plugin.externalknn.es.ExternalKnnQueryBuilder;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.ExecutionMode;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESSingleNodeTestCase;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;

/**
 * Verifies running BOTH a Redis provider and a Vespa provider side-by-side in the same Elasticsearch
 * cluster — including combining a shard-mode Redis clause and a coordinator-mode Vespa clause inside
 * the SAME {@code bool.should} request, plus dynamic {@code PUT /_cluster/settings} hot-add, default
 * switching, and hot-removal of a provider.
 */
@ThreadLeakFilters(defaultFilters = true, filters = ForkJoinCommonPoolThreadFilter.class)
public class ExternalKnnMultiProviderSingleNodeTests extends ESSingleNodeTestCase {

    private MockRedisServer redisServer;
    private int redisPort;
    private MockVespaServer vespaPrimary;
    private MockVespaServer vespaDynamic;
    private final AtomicInteger redisSearchCalls = new AtomicInteger(0);

    @Override
    public void setUp() throws Exception {
        redisServer = new MockRedisServer(args -> {
            if (args.isEmpty() == false && "FT.SEARCH".equalsIgnoreCase(new String(args.get(0), StandardCharsets.US_ASCII))) {
                redisSearchCalls.incrementAndGet();
                // Return doc 1 with cosine distance 0.2 -> similarity 1 - 0.2/2 = 0.90
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 1L }, new float[] { 0.2f });
            }
            return MockRedisServer.simpleOk();
        });
        redisPort = redisServer.port();
        vespaPrimary = MockVespaServer.http(
            req -> MockVespaServer.MockResponse.okJson(
                MockVespaServer.searchResponseJson(new long[] { 1L, 2L }, new double[] { 0.50d, 0.80d }, "ext_id")
            )
        );
        vespaDynamic = MockVespaServer.http(req -> {
            assertThat("pre-staged keystore api_key must be sent to dynamic provider", req.header("Authorization"), equalTo("Bearer canary-secret-token"));
            return MockVespaServer.MockResponse.okJson(
                MockVespaServer.searchResponseJson(new long[] { 3L }, new double[] { 0.95d }, "ext_id")
            );
        });
        super.setUp();
    }

    @Override
    public void tearDown() throws Exception {
        try {
            super.tearDown();
        } finally {
            if (redisServer != null) {
                redisServer.close();
            }
            if (vespaPrimary != null) {
                vespaPrimary.close();
            }
            if (vespaDynamic != null) {
                vespaDynamic.close();
            }
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(ExternalKnnPlugin.class);
    }

    @Override
    protected Settings nodeSettings() {
        // Pre-stage a keystore secret for a dynamic-only provider ("vespa_canary") that has NO
        // elasticsearch.yml .type entry yet (regression test for CRITICAL #2: must boot cleanly
        // and allow dynamic hot-add + hot-remove without being blocked by the keystore secret!).
        MockSecureSettings secureSettings = new MockSecureSettings();
        secureSettings.setString("external_knn.providers.vespa_canary.api_key", "canary-secret-token");
        return Settings.builder()
            .put(super.nodeSettings())
            .setSecureSettings(secureSettings)
            .put("external_knn.default_provider", "redis_fast")
            .put("external_knn.providers.redis_fast.type", "redis")
            .put("external_knn.providers.redis_fast.host", "127.0.0.1")
            .put("external_knn.providers.redis_fast.port", redisPort)
            .put("external_knn.providers.redis_fast.execution_mode", "shard")
            .put("external_knn.providers.redis_fast.timeout", "3s")
            .put("external_knn.providers.vespa_main.type", "vespa")
            .putList("external_knn.providers.vespa_main.endpoints", vespaPrimary.baseUrl())
            .put("external_knn.providers.vespa_main.http_version", "http1_1")
            .put("external_knn.providers.vespa_main.execution_mode", "coordinator")
            .put("external_knn.providers.vespa_main.timeout", "3s")
            .build();
    }

    public void testSimultaneousRedisAndVespaPlusDynamicProviderLifecycle() throws Exception {
        client().admin()
            .indices()
            .prepareCreate("catalog")
            .setSettings(Settings.builder().put("index.number_of_shards", 2).put("index.number_of_replicas", 0))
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

        for (long id = 1; id <= 3; id++) {
            client().prepareIndex("catalog")
                .setId(Long.toString(id))
                .setSource("ext_id", id, "title", "item " + id)
                .get();
        }
        client().admin().indices().prepareRefresh("catalog").get();

        // 1. Single bool.should combining Redis (per-provider execution_mode=shard) + Vespa (per-provider execution_mode=coordinator)!
        ExternalKnnService service = node().injector().getInstance(ExternalKnnService.class);
        ExternalKnnQueryBuilder redisClause = new ExternalKnnQueryBuilder(
            "redis_fast",
            "idx_vec",
            "embedding",
            new float[] { 1.0f, 0.0f },
            "ext_id",
            10,
            null,
            "*",
            DistanceMetric.COSINE,
            false,
            null, // inherits redis_fast's execution_mode=shard
            new RedisQueryOptions(64, null, null),
            () -> service
        );
        ExternalKnnQueryBuilder vespaClause = new ExternalKnnQueryBuilder(
            "vespa_main",
            "products",
            "embedding",
            new float[] { 1.0f, 0.0f },
            "ext_id",
            10,
            "catalog",
            null,
            null,
            false,
            null, // inherits vespa_main's execution_mode=coordinator
            new VespaQueryOptions("semantic_hnsw", "q", null, null, null, false, null, null, null, null),
            () -> service
        );

        BoolQueryBuilder combined = QueryBuilders.boolQuery().should(redisClause).should(vespaClause);
        assertResponse(client().prepareSearch("catalog").setQuery(combined).setSize(10), resp -> {
            assertThat(resp.getFailedShards(), equalTo(0));
            // Redis ran 1x per ES shard (2 shards); Vespa ran 1x on coordinator!
            assertThat("Redis ran shard-locally once per shard", redisSearchCalls.get(), equalTo(2));
            assertThat("Vespa ran once on coordinator", vespaPrimary.requestCount(), equalTo(1));

            // Doc 1 matched BOTH Redis (0.90) and Vespa (0.50) -> combined score 1.40; Doc 2 matched Vespa (0.80)
            SearchHit[] hits = resp.getHits().getHits();
            assertThat(hits.length, equalTo(2));
            assertThat(hits[0].getId(), equalTo("1"));
            assertThat((double) hits[0].getScore(), closeTo(1.40d, 1e-4));
            assertThat(hits[1].getId(), equalTo("2"));
            assertThat((double) hits[1].getScore(), closeTo(0.80d, 1e-4));
        });

        // 2. Dynamically hot-add a third provider (vespa_canary) and flip external_knn.default_provider to it!
        client().admin()
            .cluster()
            .prepareUpdateSettings(TimeValue.timeValueSeconds(30), TimeValue.timeValueSeconds(30))
            .setPersistentSettings(
                Settings.builder()
                    .put("external_knn.providers.vespa_canary.type", "vespa")
                    .putList("external_knn.providers.vespa_canary.endpoints", vespaDynamic.baseUrl())
                    .put("external_knn.providers.vespa_canary.http_version", "http1_1")
                    .put("external_knn.providers.vespa_canary.timeout", "3s")
                    .put("external_knn.default_provider", "vespa_canary")
            )
            .get();

        // Query omitting provider automatically routes to dynamically added vespa_canary -> returns doc 3!
        ExternalKnnQueryBuilder defaultProvQuery = new ExternalKnnQueryBuilder(
            null,
            "products",
            "embedding",
            new float[] { 1.0f, 0.0f },
            "ext_id",
            10,
            "catalog",
            null,
            null,
            false,
            ExecutionMode.COORDINATOR,
            null,
            () -> service
        );
        assertResponse(client().prepareSearch("catalog").setQuery(defaultProvQuery).setSize(5), canaryResp -> {
            assertThat(canaryResp.getFailedShards(), equalTo(0));
            assertThat(canaryResp.getHits().getHits().length, equalTo(1));
            assertThat(canaryResp.getHits().getHits()[0].getId(), equalTo("3"));
            assertThat(vespaDynamic.requestCount(), equalTo(1));
        });

        // 3. Hot-remove vespa_canary via null cluster settings and confirm queries targeting it fail fast (HTTP 400)
        client().admin()
            .cluster()
            .prepareUpdateSettings(TimeValue.timeValueSeconds(30), TimeValue.timeValueSeconds(30))
            .setPersistentSettings(
                Settings.builder()
                    .putNull("external_knn.providers.vespa_canary.type")
                    .putNull("external_knn.providers.vespa_canary.endpoints")
                    .putNull("external_knn.providers.vespa_canary.http_version")
                    .putNull("external_knn.providers.vespa_canary.timeout")
                    .putNull("external_knn.default_provider")
            )
            .get();

        ExternalKnnQueryBuilder removedQuery = new ExternalKnnQueryBuilder(
            "vespa_canary",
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
            null,
            () -> service
        );
        expectThrows(IllegalArgumentException.class, () -> client().prepareSearch("catalog").setQuery(removedQuery).get());
    }
}
