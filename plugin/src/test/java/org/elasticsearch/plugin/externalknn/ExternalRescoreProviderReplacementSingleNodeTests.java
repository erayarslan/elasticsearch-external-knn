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

import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.GrpcRescoreDriver;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.MockGrpcRescoreServer;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.MockGrpcRescoreServer.MockGrpcResponse;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreService;
import org.elasticsearch.plugin.externalknn.rescore.es.ExternalRescoreBuilder;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreRequest;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.equalTo;

/**
 * End-to-end single-node Elasticsearch test reproducing dynamic provider replacement at the
 * {@code external_rescore_selector} slot ceiling while an earlier generation is still draining.
 */
public class ExternalRescoreProviderReplacementSingleNodeTests extends ESSingleNodeTestCase {

    private static MockGrpcRescoreServer server1;
    private static MockGrpcRescoreServer server2;
    private static AtomicLong server1DelayMs;

    @BeforeClass
    public static void startServers() throws Exception {
        server1DelayMs = new AtomicLong(0L);
        server1 = MockGrpcRescoreServer.h2c(req -> {
            float[] scores = new float[req.ids().length];
            java.util.Arrays.fill(scores, 0.25f);
            long delay = server1DelayMs.get();
            return delay > 0L
                ? MockGrpcResponse.okDelayed(new RescoreResponse(scores, null, false, null, 1L), delay)
                : MockGrpcResponse.ok(new RescoreResponse(scores, null, false, null, 1L));
        });
        server2 = MockGrpcRescoreServer.h2c(req -> {
            float[] scores = new float[req.ids().length];
            java.util.Arrays.fill(scores, 0.85f);
            return MockGrpcResponse.ok(new RescoreResponse(scores, null, false, null, 1L));
        });
    }

    @AfterClass
    public static void stopServers() {
        if (server1 != null) {
            server1.close();
            server1 = null;
        }
        if (server2 != null) {
            server2.close();
            server2 = null;
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(ExternalKnnPlugin.class);
    }

    @Override
    protected Settings nodeSettings() {
        // max_worker_threads=4 -> external_rescore_selector pool = 8 total (4 active budget).
        // Pre-declare static NodeScope connections_per_endpoint=4 for d1/d2/d3 (no .type yet so 0 providers at startup).
        return Settings.builder()
            .put(super.nodeSettings())
            .put("external_knn.max_worker_threads", 4)
            .put("external_rescore.providers.d1.connections_per_endpoint", 4)
            .put("external_rescore.providers.d2.connections_per_endpoint", 4)
            .put("external_rescore.providers.d3.connections_per_endpoint", 4)
            .build();
    }

    public void testReplacingIdleProviderWhilePriorGenerationDrainsNeverDropsReplacement() throws Exception {
        TimeValue t10 = TimeValue.timeValueSeconds(10);
        ExternalRescoreService rescoreService = getInstanceFromNode(ExternalRescoreService.class);

        client().admin()
            .indices()
            .prepareCreate("rescore-replace-idx")
            .setSettings(Settings.builder().put("index.number_of_shards", 2).put("index.number_of_replicas", 0))
            .setMapping("{\"properties\":{\"title\":{\"type\":\"text\"},\"item_id\":{\"type\":\"long\"}}}")
            .get();
        client().prepareIndex("rescore-replace-idx")
            .setId("1")
            .setSource("{\"title\":\"alpha\",\"item_id\":101}", XContentType.JSON)
            .get();
        client().prepareIndex("rescore-replace-idx")
            .setId("2")
            .setSource("{\"title\":\"alpha\",\"item_id\":102}", XContentType.JSON)
            .get();
        client().admin().indices().prepareRefresh("rescore-replace-idx").get();

        try {
            // 1. Add dynamic provider d1 (4/8 selector slots) and start a slow in-flight RPC holding d1 open.
            client().admin()
                .cluster()
                .prepareUpdateSettings(t10, t10)
                .setPersistentSettings(
                    Settings.builder()
                        .put("external_rescore.providers.d1.type", "grpc")
                        .putList("external_rescore.providers.d1.endpoints", List.of(server1.endpointUrl()))
                        .put("external_rescore.providers.d1.timeout", "5s")
                        .build()
                )
                .get();

            ExternalRescoreService.ManagedRescoreProvider d1 = rescoreService.resolveProvider("d1");
            server1DelayMs.set(700L);
            server1.resetCounts();
            CompletableFuture<RescoreResponse> d1InFlight = rescoreService.rescoreAsync(
                d1,
                new RescoreRequest(new float[] { 1.0f }, new long[] { 101L }, null, Map.of(), "rescore-replace-idx", 0)
            );
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (server1.requestCount() < 1 && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertTrue("In-flight RPC must reach server1 before replacing d1", server1.requestCount() >= 1);

            // 2. Replace d1 -> d2 while d1 is actively draining (d1 holds 4 slots, d2 takes 4 slots => 8/8 full).
            client().admin()
                .cluster()
                .prepareUpdateSettings(t10, t10)
                .setPersistentSettings(
                    Settings.builder()
                        .putNull("external_rescore.providers.d1.type")
                        .putNull("external_rescore.providers.d1.endpoints")
                        .putNull("external_rescore.providers.d1.timeout")
                        .put("external_rescore.providers.d2.type", "grpc")
                        .putList("external_rescore.providers.d2.endpoints", List.of(server2.endpointUrl()))
                        .build()
                )
                .get();
            assertEquals(4, ((GrpcRescoreDriver) rescoreService.resolveProvider("d2").driver()).activeSelectorShardCount());

            // 3. Immediately replace idle d2 -> d3 while d1 is STILL draining (~600ms left).
            //    Previously, applyAllProviderUpdates() deferred retireProvider(d2) until AFTER creating d3,
            //    causing d3 to fail with RejectedExecutionException while PUT /_cluster/settings returned 200 OK
            //    and left d3 permanently missing on the node!
            assertFalse("d1 in-flight RPC must still be draining during d2->d3 swap", d1InFlight.isDone());
            client().admin()
                .cluster()
                .prepareUpdateSettings(t10, t10)
                .setPersistentSettings(
                    Settings.builder()
                        .putNull("external_rescore.providers.d2.type")
                        .putNull("external_rescore.providers.d2.endpoints")
                        .put("external_rescore.providers.d3.type", "grpc")
                        .putList("external_rescore.providers.d3.endpoints", List.of(server2.endpointUrl()))
                        .build()
                )
                .get();

            ExternalRescoreService.ManagedRescoreProvider d3 = rescoreService.resolveProvider("d3");
            assertEquals(4, ((GrpcRescoreDriver) d3.driver()).activeSelectorShardCount());

            // 4. Execute a real end-to-end multi-shard ES search using external_rescore provider d3.
            server2.resetCounts();
            ExternalRescoreBuilder rescoreBuilder = new ExternalRescoreBuilder(() -> rescoreService)
                .provider("d3")
                .idField("item_id")
                .vector(new float[] { 1.0f })
                .windowSize(10);
            SearchResponse searchResp = client().prepareSearch("rescore-replace-idx")
                .setQuery(QueryBuilders.matchQuery("title", "alpha"))
                .addRescorer(rescoreBuilder)
                .setSize(10)
                .get();
            try {
                assertThat(searchResp.getFailedShards(), equalTo(0));
                assertThat(searchResp.getHits().getHits().length, equalTo(2));
                assertEquals((1.0f + 0.85f) / 2.0f, searchResp.getHits().getHits()[0].getScore(), 1e-5f);
                assertTrue("Expected d3 to dispatch RPCs to server2", server2.requestCount() >= 1);
            } finally {
                searchResp.decRef();
            }

            // 5. Original d1 in-flight RPC still drains cleanly with server1's score.
            RescoreResponse d1Resp = d1InFlight.get(5, TimeUnit.SECONDS);
            assertEquals(0.25f, d1Resp.scores()[0], 1e-6f);
        } finally {
            server1DelayMs.set(0L);
            client().admin()
                .cluster()
                .prepareUpdateSettings(t10, t10)
                .setPersistentSettings(
                    Settings.builder()
                        .putNull("external_rescore.providers.d1.type")
                        .putNull("external_rescore.providers.d1.endpoints")
                        .putNull("external_rescore.providers.d1.timeout")
                        .putNull("external_rescore.providers.d2.type")
                        .putNull("external_rescore.providers.d2.endpoints")
                        .putNull("external_rescore.providers.d3.type")
                        .putNull("external_rescore.providers.d3.endpoints")
                        .build()
                )
                .get();
        }
    }
}
