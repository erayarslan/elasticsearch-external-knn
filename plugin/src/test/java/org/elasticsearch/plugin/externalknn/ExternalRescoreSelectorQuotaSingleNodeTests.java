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

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.GrpcRescoreDriver;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.MockGrpcRescoreServer;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.MockGrpcRescoreServer.MockGrpcResponse;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreService;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreRequest;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * End-to-end single-node test verifying that dynamic {@code PUT /_cluster/settings} validation
 * accounts for static {@code NodeScope} {@code connections_per_endpoint} when enforcing the
 * {@code external_rescore_selector} slot budget.
 */
public class ExternalRescoreSelectorQuotaSingleNodeTests extends ESSingleNodeTestCase {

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
            java.util.Arrays.fill(scores, 0.75f);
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
        // max_worker_threads=4 -> external_rescore_selector pool = 2 * 4 = 8, active budget = 4.
        // Static provider p1 uses connections_per_endpoint=4 -> consumes all 4 active selector slots.
        return Settings.builder()
            .put(super.nodeSettings())
            .put("external_knn.max_worker_threads", 4)
            .put("external_rescore.providers.p1.type", "grpc")
            .putList("external_rescore.providers.p1.endpoints", List.of(server1.endpointUrl()))
            .put("external_rescore.providers.p1.connections_per_endpoint", 4)
            .build();
    }

    public void testDynamicClusterUpdateHonorsStaticConnectionsPerEndpointQuota() {
        TimeValue t10 = TimeValue.timeValueSeconds(10);

        // Adding a 2nd provider p2 (default connections_per_endpoint=2 -> 2 slots) totals 4 + 2 = 6 > 4.
        // Without reading static nodeSettings, validation undercounted p1 as 2 slots (2 + 2 = 4 <= 4) and
        // failed live on cluster-state apply with RejectedExecutionException.
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> client().admin()
                .cluster()
                .prepareUpdateSettings(t10, t10)
                .setPersistentSettings(
                    Settings.builder()
                        .put("external_rescore.providers.p2.type", "grpc")
                        .putList("external_rescore.providers.p2.endpoints", List.of(server2.endpointUrl()))
                        .build()
                )
                .get()
        );
        assertThat(ex.getMessage(), containsString("selector slots"));

        // Updating p1's endpoints in place keeps active slots at 4 (using 2x swap headroom) and MUST succeed cleanly.
        try {
            client().admin()
                .cluster()
                .prepareUpdateSettings(t10, t10)
                .setPersistentSettings(
                    Settings.builder()
                        .putList("external_rescore.providers.p1.endpoints", List.of(server2.endpointUrl()))
                        .build()
                )
                .get();
        } finally {
            client().admin()
                .cluster()
                .prepareUpdateSettings(t10, t10)
                .setPersistentSettings(Settings.builder().putNull("external_rescore.providers.p1.endpoints").build())
                .get();
        }
    }

    public void testBackToBackLiveUpdatesAndInFlightDrainNeverExhaustSelectorPool() throws Exception {
        TimeValue t10 = TimeValue.timeValueSeconds(10);
        ExternalRescoreService rescoreService = getInstanceFromNode(ExternalRescoreService.class);
        ExternalRescoreService.ManagedRescoreProvider provider = rescoreService.resolveProvider("p1");
        GrpcRescoreDriver grpcDriver = (GrpcRescoreDriver) provider.driver();
        assertThat(grpcDriver.activeSelectorShardCount(), equalTo(4));

        try {
            // 1. Six consecutive rapid PUT /_cluster/settings updates within <1s on a tight 4/8 selector pool:
            //    without drain-aware immediate retirement of idle AsyncHttp2GrpcClients, update #2 exhausts
            //    external_rescore_selector (pinned for 5s+ grace) and fails or degrades selector shards to 1.
            for (int round = 0; round < 6; round++) {
                boolean useServer2 = (round % 2) == 0;
                MockGrpcRescoreServer target = useServer2 ? server2 : server1;
                float expectedScore = useServer2 ? 0.75f : 0.25f;
                target.resetCounts();

                client().admin()
                    .cluster()
                    .prepareUpdateSettings(t10, t10)
                    .setPersistentSettings(
                        Settings.builder()
                            .putList("external_rescore.providers.p1.endpoints", List.of(target.endpointUrl()))
                            .put("external_rescore.providers.p1.timeout", (5 + round) + "s")
                            .build()
                    )
                    .get();

                assertThat(
                    "Round " + round + " must retain all 4 selector shards without silent degradation",
                    grpcDriver.activeSelectorShardCount(),
                    equalTo(4)
                );

                RescoreResponse resp = rescoreService.rescoreAsync(
                    provider,
                    new RescoreRequest(new float[] { 1.0f }, new long[] { 10L + round }, null, Map.of(), "idx", 0)
                ).get(5, TimeUnit.SECONDS);
                assertThat(resp.scores().length, equalTo(1));
                assertEquals(expectedScore, resp.scores()[0], 1e-6f);
                assertThat("Round " + round + " must route to updated target", target.requestCount(), equalTo(1));
            }

            // 2. Live endpoint hot-swap while an RPC is actively in flight on server1:
            //    the in-flight RPC must drain cleanly with server1's score, new traffic must hit server2,
            //    and selector permits must release immediately on drain so another update keeps all 4 shards.
            server1DelayMs.set(180L);
            server1.resetCounts();
            server2.resetCounts();
            CompletableFuture<RescoreResponse> inFlight = rescoreService.rescoreAsync(
                provider,
                new RescoreRequest(new float[] { 1.0f }, new long[] { 99L }, null, Map.of(), "idx", 0)
            );
            long waitStart = System.nanoTime();
            while (server1.requestCount() < 1 && TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - waitStart) < 2_000L) {
                Thread.sleep(5);
            }
            assertTrue("In-flight RPC must have reached server1 before hot-swap", server1.requestCount() >= 1);

            client().admin()
                .cluster()
                .prepareUpdateSettings(t10, t10)
                .setPersistentSettings(
                    Settings.builder()
                        .putList("external_rescore.providers.p1.endpoints", List.of(server2.endpointUrl()))
                        .build()
                )
                .get();

            // New request immediately hits server2 while old client is still draining in-flight server1 RPC
            RescoreResponse newResp = rescoreService.rescoreAsync(
                provider,
                new RescoreRequest(new float[] { 1.0f }, new long[] { 100L }, null, Map.of(), "idx", 0)
            ).get(5, TimeUnit.SECONDS);
            assertEquals(0.75f, newResp.scores()[0], 1e-6f);
            assertThat(server2.requestCount(), equalTo(1));

            // Original in-flight RPC completes cleanly with server1's score
            RescoreResponse oldResp = inFlight.get(5, TimeUnit.SECONDS);
            assertEquals(0.25f, oldResp.scores()[0], 1e-6f);

            // Brief beat for async drain-close to exit selector threads, then another hot-swap MUST keep all 4 shards
            Thread.sleep(100);
            client().admin()
                .cluster()
                .prepareUpdateSettings(t10, t10)
                .setPersistentSettings(
                    Settings.builder()
                        .putList("external_rescore.providers.p1.endpoints", List.of(server1.endpointUrl()))
                        .build()
                )
                .get();
            assertThat(grpcDriver.activeSelectorShardCount(), equalTo(4));
        } finally {
            server1DelayMs.set(0L);
            client().admin()
                .cluster()
                .prepareUpdateSettings(t10, t10)
                .setPersistentSettings(
                    Settings.builder()
                        .putNull("external_rescore.providers.p1.endpoints")
                        .putNull("external_rescore.providers.p1.timeout")
                        .build()
                )
                .get();
        }
    }
}
