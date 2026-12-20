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

import org.elasticsearch.plugin.externalknn.driver.redis.ClusterShard;
import org.elasticsearch.plugin.externalknn.driver.redis.MockRedisServer;
import org.elasticsearch.plugin.externalknn.driver.redis.RedisEndpoint;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;
import org.elasticsearch.plugin.externalknn.es.ShardPartitioner;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.alias.Alias;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.plugins.ReloadablePlugin;
import org.elasticsearch.search.aggregations.bucket.terms.Terms;
import org.elasticsearch.search.aggregations.metrics.Avg;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * End-to-end single-node integration test verifying {@link ExternalKnnPlugin} with a real
 * multi-shard Elasticsearch index, Murmur3 shard partitioning, alias targeting,
 * hybrid lexical + vector search, shard-level aggregations, rescore phase, and graceful
 * degradation when Redis is unavailable.
 */
public class ExternalKnnRedisPluginSingleNodeTests extends ESSingleNodeTestCase {

    private static MockRedisServer mockRedis;

    @BeforeClass
    public static void startMockRedis() throws Exception {
        mockRedis = new MockRedisServer(
            args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 1002L, 1004L, 1001L }, new float[] { 0.1f, 0.4f, 0.8f })
        );
    }

    @AfterClass
    public static void stopMockRedis() throws Exception {
        if (mockRedis != null) {
            mockRedis.close();
            mockRedis = null;
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(ExternalKnnPlugin.class);
    }

    @Override
    protected Settings nodeSettings() {
        try {
            return Settings.builder()
                .put(super.nodeSettings())
                .put("external_knn.providers.redis.type", "redis")
                .put("external_knn.providers.redis.host", "127.0.0.1")
                .put("external_knn.providers.redis.port", mockRedis.port())
                .put("external_knn.providers.redis.timeout", "2s")
                .put("external_knn.providers.redis.max_connections", 4)
                .build();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public void testHybridSearchAggregationsRescoreAndGracefulFallback() throws Exception {
        // Restore normal handler in case a prior test altered it
        mockRedis.setHandler(
            args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 1002L, 1004L, 1001L }, new float[] { 0.1f, 0.4f, 0.8f })
        );

        String mapping = """
            {
              "properties": {
                "ext_id": { "type": "long" },
                "title": { "type": "text" },
                "category": { "type": "keyword" },
                "price": { "type": "double" }
              }
            }
            """;

        client().admin()
            .indices()
            .prepareCreate("catalog")
            .setSettings(
                Settings.builder()
                    .put("index.number_of_shards", 3)
                    .put("index.number_of_replicas", 0)
                    .put(ShardPartitioner.ROUTING_ID_FIELD.getKey(), "ext_id")
            )
            .setMapping(mapping)
            .addAlias(new Alias("catalog_alias"))
            .get();

        // Index 5 docs with _id == Long.toString(ext_id) spread across 3 shards
        indexDoc("1001", 1001L, "running shoes lightweight", "footwear", 100.0);
        indexDoc("1002", 1002L, "trail sneakers durable", "footwear", 120.0);
        indexDoc("1003", 1003L, "running shorts breathable", "apparel", 40.0);
        indexDoc("1004", 1004L, "carbon marathon shoes", "footwear", 200.0);
        indexDoc("1005", 1005L, "winter jacket insulated", "apparel", 180.0);
        client().admin().indices().prepareRefresh("catalog").get();

        // 1. Pure redis_knn search using single-target alias (Murmur3 shard partitioning) with boost + _name
        String pureKnnJson = """
            {
              "query": {
                "external_knn": {
                  "index": "redis_catalog",
                  "field": "embedding",
                  "vector": [0.1, 0.2, 0.3],
                  "id_field": "ext_id",
                  "k": 10,
                  "target_index": "catalog_alias",
                  "metric": "cosine",
                  "boost": 2.0,
                  "_name": "semantic_knn"
                }
              }
            }
            """;
        assertResponse(client().prepareSearch("catalog_alias").setSource(parseSearchSource(pureKnnJson)), knnResp -> {
            assertThat(knnResp.getHits().getTotalHits().value(), equalTo(3L));
            // Cosine scores * boost(2.0): 1002 -> 1.90, 1004 -> 1.60, 1001 -> 1.20
            assertThat(knnResp.getHits().getAt(0).getId(), equalTo("1002"));
            assertThat((double) knnResp.getHits().getAt(0).getScore(), closeTo(1.90, 1e-5));
            assertArrayEquals(new String[] { "semantic_knn" }, knnResp.getHits().getAt(0).getMatchedQueries());
            assertThat(knnResp.getHits().getAt(1).getId(), equalTo("1004"));
            assertThat((double) knnResp.getHits().getAt(1).getScore(), closeTo(1.60, 1e-5));
            assertThat(knnResp.getHits().getAt(2).getId(), equalTo("1001"));
            assertThat((double) knnResp.getHits().getAt(2).getScore(), closeTo(1.20, 1e-5));
        });

        // 2. Hybrid search (bool.should lexical + redis_knn) + shard-level aggregations + rescore phase
        String hybridJson = """
            {
              "query": {
                "bool": {
                  "should": [
                    { "match": { "title": "running" } },
                    {
                      "external_knn": {
                        "index": "redis_catalog",
                        "field": "embedding",
                        "vector": [0.1, 0.2, 0.3],
                        "id_field": "ext_id",
                        "k": 10,
                        "target_index": "catalog",
                        "metric": "cosine",
                        "boost": 2.0
                      }
                    }
                  ]
                }
              },
              "aggs": {
                "by_category": { "terms": { "field": "category" } },
                "avg_price": { "avg": { "field": "price" } }
              },
              "rescore": {
                "window_size": 10,
                "query": {
                  "rescore_query": {
                    "match": { "title": "marathon" }
                  },
                  "query_weight": 0.5,
                  "rescore_query_weight": 5.0
                }
              }
            }
            """;
        assertResponse(client().prepareSearch("catalog").setSource(parseSearchSource(hybridJson)), hybridResp -> {
            // Matches: 1001 (lexical + knn), 1002 (knn), 1003 (lexical), 1004 (knn + rescore boost)
            assertThat(hybridResp.getHits().getTotalHits().value(), equalTo(4L));
            // Rescore boosts "marathon" (doc 1004) to top hit!
            assertThat(hybridResp.getHits().getAt(0).getId(), equalTo("1004"));

            Terms byCategory = hybridResp.getAggregations().get("by_category");
            assertThat(byCategory.getBucketByKey("footwear").getDocCount(), equalTo(3L));
            assertThat(byCategory.getBucketByKey("apparel").getDocCount(), equalTo(1L));
            Avg avgPrice = hybridResp.getAggregations().get("avg_price");
            assertThat(avgPrice.getValue(), closeTo((100.0 + 120.0 + 40.0 + 200.0) / 4.0, 1e-5));
        });

        // 3. Graceful degradation (default fallback_on_error=true):
        // Redis returns protocol error -> hybrid search degrades cleanly to lexical search
        // AND attaches sanitized Warning + X-External-Knn-Degraded response headers on the search completion thread!
        ThreadContext threadContext = getInstanceFromNode(ThreadPool.class).getThreadContext();
        mockRedis.setHandler(args -> MockRedisServer.errorReply("ERR 10.99.0.5:6379 Redis cluster down"));
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<Throwable> errRef = new AtomicReference<>();
            Map<String, List<String>> responseHeaders = new ConcurrentHashMap<>();
            client().prepareSearch("catalog").setSource(parseSearchSource(hybridJson)).execute(new ActionListener<>() {
                @Override
                public void onResponse(SearchResponse degradedResp) {
                    try {
                        responseHeaders.putAll(threadContext.getResponseHeaders());
                        // Only lexical matches for "running" (1001, 1003) are returned, no error thrown!
                        assertThat(degradedResp.getHits().getTotalHits().value(), equalTo(2L));
                        assertThat(degradedResp.getHits().getAt(0).getScore(), greaterThan(0.0f));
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
                throw new AssertionError("Degraded search failed", errRef.get());
            }
            assertThat(responseHeaders.get(ExternalKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
            String warningHeader = responseHeaders.get(ExternalKnnService.WARNING_HEADER).get(0);
            String reason = responseHeaders.get(ExternalKnnService.DEGRADED_REASON_HEADER).get(0);
            assertTrue("Expected sanitized protocol error category: " + reason, reason.contains("backend protocol error"));
            assertTrue("Expected RFC 7234 Warning header: " + warningHeader, warningHeader.startsWith("299 Elasticsearch-external-knn "));
            assertFalse("Must not leak internal IP in reason header: " + reason, reason.contains("10.99.0.5"));
            assertFalse("Must not leak internal IP in Warning header: " + warningHeader, warningHeader.contains("10.99.0.5"));
        }

        // 4. Strict mode via per-query fallback_on_error=false -> search fails when Redis is unhealthy
        String strictHybridJson = """
            {
              "query": {
                "bool": {
                  "should": [
                    { "match": { "title": "running" } },
                    {
                      "external_knn": {
                        "index": "redis_catalog",
                        "field": "embedding",
                        "vector": [0.1, 0.2, 0.3],
                        "id_field": "ext_id",
                        "k": 10,
                        "target_index": "catalog",
                        "fallback_on_error": false
                      }
                    }
                  ]
                }
              }
            }
            """;
        Exception strictEx = expectThrows(
            Exception.class,
            () -> client().prepareSearch("catalog").setSource(parseSearchSource(strictHybridJson)).get()
        );
        assertTrue(strictEx.getMessage().contains("backend protocol error"));

        // 5. Dynamic cluster setting external_knn.fallback_on_error=false makes queries without override fail fast
        TimeValue timeout = TimeValue.timeValueSeconds(5);
        client().admin()
            .cluster()
            .prepareUpdateSettings(timeout, timeout)
            .setPersistentSettings(Settings.builder().put("external_knn.fallback_on_error", false).build())
            .get();
        try {
            Exception clusterStrictEx = expectThrows(
                Exception.class,
                () -> client().prepareSearch("catalog").setSource(parseSearchSource(hybridJson)).get()
            );
            assertTrue(clusterStrictEx.getMessage().contains("backend protocol error"));
        } finally {
            client().admin()
                .cluster()
                .prepareUpdateSettings(timeout, timeout)
                .setPersistentSettings(Settings.builder().putNull("external_knn.fallback_on_error").build())
                .get();
        }

        // 6. Dynamic cluster settings validation: cluster.enabled + sentinel.enabled conflict rejected;
        // atomic switch between modes succeeds cleanly in a single update!
        expectThrows(
            IllegalArgumentException.class,
            () -> client().admin()
                .cluster()
                .prepareUpdateSettings(timeout, timeout)
                .setPersistentSettings(
                    Settings.builder().put("external_knn.providers.redis.cluster.enabled", true).put("external_knn.providers.redis.sentinel.enabled", true).build()
                )
                .get()
        );
        try {
            client().admin()
                .cluster()
                .prepareUpdateSettings(timeout, timeout)
                .setPersistentSettings(
                    Settings.builder().put("external_knn.providers.redis.cluster.enabled", true).put("external_knn.providers.redis.sentinel.enabled", false).build()
                )
                .get();
            // Atomic switch from Cluster -> Sentinel in one request must succeed!
            client().admin()
                .cluster()
                .prepareUpdateSettings(timeout, timeout)
                .setPersistentSettings(
                    Settings.builder().put("external_knn.providers.redis.cluster.enabled", false).put("external_knn.providers.redis.sentinel.enabled", true).build()
                )
                .get();
            // Atomic switch back Sentinel -> Cluster must also succeed!
            client().admin()
                .cluster()
                .prepareUpdateSettings(timeout, timeout)
                .setPersistentSettings(
                    Settings.builder().put("external_knn.providers.redis.cluster.enabled", true).put("external_knn.providers.redis.sentinel.enabled", false).build()
                )
                .get();
        } finally {
            client().admin()
                .cluster()
                .prepareUpdateSettings(timeout, timeout)
                .setPersistentSettings(
                    Settings.builder().putNull("external_knn.providers.redis.cluster.enabled").putNull("external_knn.providers.redis.sentinel.enabled").build()
                )
                .get();
        }
    }

    public void testLiveCredentialReloadThroughPluginReload() throws Exception {
        String mapping = """
            {
              "properties": {
                "ext_id": { "type": "long" },
                "title": { "type": "text" }
              }
            }
            """;
        client().admin()
            .indices()
            .prepareCreate("reload_idx")
            .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
            .setMapping(mapping)
            .get();
        client().prepareIndex("reload_idx").setId("1002").setSource("{\"ext_id\":1002,\"title\":\"trail\"}", XContentType.JSON).get();
        client().admin().indices().prepareRefresh("reload_idx").get();

        // Switch mock Redis to require ACL credentials on every new connection
        mockRedis.setConnectionHandler((ctx, args) -> {
            String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
            if ("AUTH".equals(cmd)) {
                if (args.size() == 3
                    && "live_user".equals(new String(args.get(1), StandardCharsets.UTF_8))
                    && "live_secret".equals(new String(args.get(2), StandardCharsets.UTF_8))) {
                    ctx.authenticated = true;
                    return MockRedisServer.simpleOk();
                }
                return MockRedisServer.errorReply("WRONGPASS invalid credentials");
            }
            if (ctx.authenticated == false) {
                return MockRedisServer.errorReply("NOAUTH Authentication required.");
            }
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 1002L }, new float[] { 0.1f });
        });

        PluginsService pluginsService = getInstanceFromNode(PluginsService.class);
        List<ReloadablePlugin> reloadables = pluginsService.filterPlugins(ReloadablePlugin.class)
            .filter(p -> p instanceof ExternalKnnPlugin)
            .toList();
        assertThat(reloadables.size(), equalTo(1));

        try {
            MockSecureSettings secureSettings = new MockSecureSettings();
            secureSettings.setString("external_knn.providers.redis.username", "live_user");
            secureSettings.setString("external_knn.providers.redis.password", "live_secret");
            Settings reloaded = Settings.builder().setSecureSettings(secureSettings).build();
            reloadables.get(0).reload(reloaded);

            String queryJson = """
                {
                  "query": {
                    "external_knn": {
                      "index": "redis_catalog",
                      "field": "embedding",
                      "vector": [0.1, 0.2, 0.3],
                      "id_field": "ext_id",
                      "k": 5,
                      "target_index": "reload_idx",
                      "fallback_on_error": false
                    }
                  }
                }
                """;
            ThreadContext threadContext = getInstanceFromNode(ThreadPool.class).getThreadContext();
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                assertResponse(client().prepareSearch("reload_idx").setSource(parseSearchSource(queryJson)), resp -> {
                    assertThat(resp.getFailedShards(), equalTo(0));
                    assertThat(resp.getHits().getTotalHits().value(), equalTo(1L));
                    assertThat(resp.getHits().getAt(0).getId(), equalTo("1002"));
                });
                assertNull(threadContext.getResponseHeaders().get(ExternalKnnService.DEGRADED_HEADER));
            }
        } finally {
            // Clear credentials and restore unauthenticated mock handler for any subsequent tests
            reloadables.get(0).reload(Settings.EMPTY);
            mockRedis.setHandler(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 1002L, 1004L, 1001L }, new float[] { 0.1f, 0.4f, 0.8f })
            );
        }
    }

    private SearchSourceBuilder parseSearchSource(String json) throws Exception {
        NamedXContentRegistry registry = getInstanceFromNode(NamedXContentRegistry.class);
        XContentParserConfiguration config = XContentParserConfiguration.EMPTY.withRegistry(registry);
        try (XContentParser parser = XContentType.JSON.xContent().createParser(config, json)) {
            return new SearchSourceBuilder().parseXContent(parser, true, f -> true);
        }
    }

    private void indexDoc(String id, long extId, String title, String category, double price) {
        String source = "{\"ext_id\":" + extId + ",\"title\":\"" + title + "\",\"category\":\"" + category + "\",\"price\":" + price + "}";
        client().prepareIndex("catalog").setId(id).setSource(source, XContentType.JSON).get();
    }

    public void testTargetIndexWithDifferentDocumentId() throws Exception {
        checkTargetIndex(false);
    }

    public void testTargetIndexWithOptionalCustomRouting() throws Exception {
        checkTargetIndex(true);
    }

    private void checkTargetIndex(boolean customRouting) throws Exception {
        mockRedis.setHandler(args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 42L }, new float[] { 0.1f }));
        client().admin().indices().prepareCreate("catalog")
            .setSettings(Settings.builder().put("index.number_of_shards", 3).put("index.number_of_replicas", 0))
            .setMapping("{\"properties\":{\"ext_id\":{\"type\":\"long\"}}}")
            .get();
        var meta = ShardPartitioner.resolvePartitionableIndex(getInstanceFromNode(ClusterService.class).state(), "catalog");
        int predictedShard = ShardPartitioner.computeShardId(meta, "42");
        int i = 0;
        while (i < 1000 && ShardPartitioner.computeShardId(meta, "product-" + i) == predictedShard) {
            i++;
        }
        assertTrue("Expected a document key on a different shard", i < 1000);
        var index = client().prepareIndex("catalog").setSource("{\"ext_id\":42}", XContentType.JSON);
        if (customRouting) {
            index.setId("42").setRouting("product-" + i);
        } else {
            index.setId("product-" + i);
        }
        index.get();
        client().admin().indices().prepareRefresh("catalog").get();
        String json = """
            {"query":{"external_knn":{"index":"catalog","field":"embedding","vector":[0.1,0.2],"k":1,"fallback_on_error":false %s}}}
            """;
        assertResponse(client().prepareSearch("catalog").setSource(parseSearchSource(json.formatted(""))), resp -> {
            assertEquals("without target_index", 1L, resp.getHits().getTotalHits().value());
        });
        String targeted = json.formatted(",\"target_index\":\"catalog\"");
        assertResponse(client().prepareSearch("catalog").setSource(parseSearchSource(targeted)), resp -> {
            assertEquals("with target_index", 1L, resp.getHits().getTotalHits().value());
        });
    }
}
