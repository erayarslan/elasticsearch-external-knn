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
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.MockGrpcRescoreServer;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.MockGrpcRescoreServer.MockGrpcResponse;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.util.Collection;
import java.util.List;

import static org.hamcrest.Matchers.containsString;

/**
 * End-to-end single-node test verifying that dynamic {@code PUT /_cluster/settings} validation
 * accounts for static {@code NodeScope} {@code connections_per_endpoint} when enforcing the
 * {@code external_rescore_selector} slot budget.
 */
public class ExternalRescoreSelectorQuotaSingleNodeTests extends ESSingleNodeTestCase {

    private static MockGrpcRescoreServer server1;
    private static MockGrpcRescoreServer server2;

    @BeforeClass
    public static void startServers() throws Exception {
        server1 = MockGrpcRescoreServer.h2c(req -> MockGrpcResponse.ok(new RescoreResponse(new float[req.ids().length], null, false, null, 1L)));
        server2 = MockGrpcRescoreServer.h2c(req -> MockGrpcResponse.ok(new RescoreResponse(new float[req.ids().length], null, false, null, 1L)));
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
}
