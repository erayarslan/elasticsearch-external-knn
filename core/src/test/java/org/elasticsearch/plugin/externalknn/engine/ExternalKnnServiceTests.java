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

package org.elasticsearch.plugin.externalknn.engine;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.KnnSearchRequest;
import org.elasticsearch.plugin.externalknn.model.ScoreSemantics;
import org.elasticsearch.plugin.externalknn.model.ShardContext;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;
import org.elasticsearch.plugin.externalknn.spi.DriverCapabilities;
import org.elasticsearch.plugin.externalknn.spi.DriverContext;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryOptions;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryValidationException;
import org.elasticsearch.plugin.externalknn.spi.DriverRegistry;
import org.elasticsearch.plugin.externalknn.spi.KnnDriver;
import org.elasticsearch.plugin.externalknn.spi.KnnDriverFactory;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ScalingExecutorBuilder;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentParser;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ExternalKnnServiceTests extends ESTestCase {

    public void testResolveProviderModesAndStoppedState() throws Exception {
        StubDriver d1 = new StubDriver("p1", "stub");
        StubDriver d2 = new StubDriver("p2", "stub");
        DriverRegistry registry = new DriverRegistry(List.of(new StubDriverFactory("stub", null, null)));

        // Sole provider auto-selected when default is blank
        ExternalKnnService sole = new ExternalKnnService(registry, Map.of("p1", d1), "", () -> ClusterState.EMPTY_STATE, null);
        assertThat(sole.resolveProvider(null).name(), equalTo("p1"));
        assertThat(sole.resolveProvider("p1").name(), equalTo("p1"));
        expectThrows(DriverQueryValidationException.class, () -> sole.resolveProvider("missing"));

        // Ambiguous without default_provider
        ExternalKnnService multi = new ExternalKnnService(registry, Map.of("p1", d1, "p2", d2), "", () -> ClusterState.EMPTY_STATE, null);
        expectThrows(DriverQueryValidationException.class, () -> multi.resolveProvider(null));
        multi.setDefaultProvider("p2");
        assertThat(multi.resolveProvider(null).name(), equalTo("p2"));
        multi.setDefaultProvider("unknown");
        expectThrows(DriverQueryValidationException.class, () -> multi.resolveProvider(null));

        // Empty providers
        ExternalKnnService empty = new ExternalKnnService(registry, Map.of(), "", () -> ClusterState.EMPTY_STATE, null);
        expectThrows(DriverQueryValidationException.class, () -> empty.resolveProvider(null));

        // Stopped service throws ClientClosedException (never HTTP 400 validation error)
        sole.start();
        sole.stop();
        expectThrows(ClientClosedException.class, () -> sole.resolveProvider("p1"));
        expectThrows(ClientClosedException.class, () -> sole.resolveProvider(null));
    }

    public void testDegradationWarningCapAndSanitization() {
        ThreadContext ctx = new ThreadContext(Settings.EMPTY);
        DriverRegistry registry = new DriverRegistry(List.of(new StubDriverFactory("stub", null, null)));
        ExternalKnnService service = new ExternalKnnService(registry, Map.of(), "", () -> ClusterState.EMPTY_STATE, ctx);

        service.recordDegradationWarning("bad\r\n\"quote\"\\reason 1");
        service.recordDegradationWarning("reason 2");
        service.recordDegradationWarning("reason 3");
        service.recordDegradationWarning("reason 4 should be capped");

        Map<String, List<String>> headers = ctx.getResponseHeaders();
        assertThat(headers.get(ExternalKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
        List<String> reasons = headers.get(ExternalKnnService.DEGRADED_REASON_HEADER);
        assertThat(reasons.size(), equalTo(3));
        assertThat(reasons.get(0), not(containsString("\r")));
        assertThat(reasons.get(0), not(containsString("\n")));
        assertThat(reasons.get(0), not(containsString("\"")));
        assertThat(reasons.get(0), not(containsString("\\")));
        assertThat(headers.get(ExternalKnnService.WARNING_HEADER).size(), equalTo(3));
    }

    public void testSearchShardBlockingRecordsPartialDegradationAndPropagatesCancellation() throws Exception {
        ThreadContext ctx = new ThreadContext(Settings.EMPTY);
        AtomicReference<KnnHitList> nextResponse = new AtomicReference<>(
            KnnHitList.EMPTY.withPartialFailureMessage("1 of 2 backend shards timed out")
        );
        CountDownLatch blockLatch = new CountDownLatch(1);
        AtomicBoolean blockForever = new AtomicBoolean(false);
        StubDriver driver = new StubDriver("p1", "stub") {
            @Override
            public void searchShard(ShardContext shard, KnnSearchRequest request, ActionListener<KnnHitList> listener) {
                if (blockForever.get()) {
                    blockLatch.countDown();
                    return;
                }
                listener.onResponse(nextResponse.get());
            }
        };
        DriverRegistry registry = new DriverRegistry(List.of(new StubDriverFactory("stub", null, null)));
        ExternalKnnService service = new ExternalKnnService(registry, Map.of("p1", driver), "p1", () -> ClusterState.EMPTY_STATE, ctx);
        ExternalKnnService.ManagedProvider mp = service.resolveProvider("p1");
        ShardContext shard = new ShardContext(0, "idx", "uuid");
        KnnSearchRequest req = new KnnSearchRequest("idx", "vec", new float[] { 1.0f }, "ext_id", 5, null, null, null);

        // Even when partial backend failure yields 0 hits, degradation headers MUST be emitted
        var emptyHits = service.searchShardBlocking(mp, shard, req);
        assertTrue(emptyHits.isEmpty());
        assertThat(ctx.getResponseHeaders().get(ExternalKnnService.DEGRADED_HEADER), equalTo(List.of("true")));
        assertThat(ctx.getResponseHeaders().get(ExternalKnnService.DEGRADED_REASON_HEADER).get(0), containsString("partial backend coverage"));

        // Interrupting shard wait must propagate TaskCancelledException cleanly
        blockForever.set(true);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            try {
                service.searchShardBlocking(mp, shard, req);
            } catch (Throwable t) {
                thrown.set(t);
            }
        });
        worker.start();
        assertTrue(blockLatch.await(5, TimeUnit.SECONDS));
        worker.interrupt();
        worker.join(5_000L);
        assertTrue("Expected TaskCancelledException, got: " + thrown.get(), thrown.get() instanceof TaskCancelledException);
    }

    public void testMaxProvidersAndRedisSelectorHeadroomAndSharedDnsPermits() throws Exception {
        AtomicReference<DriverContext> capturedContext = new AtomicReference<>();
        DriverRegistry registry = new DriverRegistry(
            List.of(
                new StubDriverFactory("redis", capturedContext, null),
                new StubDriverFactory("qdrant", capturedContext, null)
            )
        );
        TestThreadPool pool = new TestThreadPool(
            "external-knn-service-test",
            new ScalingExecutorBuilder(ExternalKnnService.EXECUTOR_NAME, 1, 4, org.elasticsearch.core.TimeValue.timeValueSeconds(30), false)
        );
        try {
            // Pool max=4 -> maxRedisProviders = 4 - 3 = 1. Two redis providers must fail.
            Settings twoRedis = Settings.builder()
                .put("external_knn.providers.r1.type", "redis")
                .put("external_knn.providers.r2.type", "redis")
                .build();
            ClusterService csTwo = mockClusterService(registry, twoRedis);
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> new ExternalKnnService(twoRedis, csTwo, pool, registry)
            );
            assertThat(ex.getMessage(), containsString("exceed safe limit [1]"));

            // One redis provider fits on pool max=4 and receives bounded shared DNS permits (>= 1, <= 1 for 4-thread pool)
            Settings oneRedis = Settings.builder().put("external_knn.providers.r1.type", "redis").build();
            ClusterService csOne = mockClusterService(registry, oneRedis);
            try (ExternalKnnService service = new ExternalKnnService(oneRedis, csOne, pool, registry)) {
                assertThat(capturedContext.get(), notNullValue());
                assertThat(capturedContext.get().maxWorkerThreads(), equalTo(4));
                assertThat(capturedContext.get().dnsPermits(), notNullValue());
                assertThat(capturedContext.get().dnsPermits().availablePermits(), greaterThanOrEqualTo(1));
                assertThat(capturedContext.get().dnsPermits().availablePermits(), lessThanOrEqualTo(2));
            }

            // 33 non-redis providers exceeds MAX_PROVIDERS=32
            Settings.Builder tooMany = Settings.builder();
            for (int i = 0; i <= ExternalKnnSettings.MAX_PROVIDERS; i++) {
                tooMany.put("external_knn.providers.q" + i + ".type", "qdrant");
            }
            Settings tooManySettings = tooMany.build();
            ClusterService csTooMany = mockClusterService(registry, tooManySettings);
            IllegalArgumentException maxEx = expectThrows(
                IllegalArgumentException.class,
                () -> new ExternalKnnService(tooManySettings, csTooMany, pool, registry)
            );
            assertThat(maxEx.getMessage(), containsString("exceed maximum [32]"));
        } finally {
            ThreadPool.terminate(pool, 5, TimeUnit.SECONDS);
        }
    }

    public void testThreadPoolMaxBelowReservedRejectsEvenSingleRedisProvider() {
        DriverRegistry registry = new DriverRegistry(List.of(new StubDriverFactory("redis", null, null)));
        TestThreadPool tinyPool = new TestThreadPool(
            "external-knn-tiny-pool",
            new ScalingExecutorBuilder(ExternalKnnService.EXECUTOR_NAME, 1, 2, org.elasticsearch.core.TimeValue.timeValueSeconds(30), false)
        );
        try {
            Settings oneRedis = Settings.builder().put("external_knn.providers.r1.type", "redis").build();
            ClusterService cs = mockClusterService(registry, oneRedis);
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> new ExternalKnnService(oneRedis, cs, tinyPool, registry)
            );
            assertThat(ex.getMessage(), containsString("exceed safe limit [0]"));
        } finally {
            ThreadPool.terminate(tinyPool, 5, TimeUnit.SECONDS);
        }
    }

    public void testTwoPhaseReloadCredentialsRollsBackRotatedProvidersOnPhase2Failure() throws Exception {
        Map<String, StubDriver> created = new ConcurrentHashMap<>();
        DriverRegistry registry = new DriverRegistry(List.of(new StubDriverFactory("stub", null, created)));
        TestThreadPool pool = new TestThreadPool(
            "external-knn-reload-test",
            new ScalingExecutorBuilder(ExternalKnnService.EXECUTOR_NAME, 1, 8, org.elasticsearch.core.TimeValue.timeValueSeconds(30), false)
        );
        try {
            MockSecureSettings initialSecure = new MockSecureSettings();
            initialSecure.setString("external_knn.providers.a.api_key", "old-a");
            initialSecure.setString("external_knn.providers.b.api_key", "old-b");
            Settings nodeSettings = Settings.builder()
                .setSecureSettings(initialSecure)
                .put("external_knn.providers.a.type", "stub")
                .put("external_knn.providers.b.type", "stub")
                .build();
            ClusterService cs = mockClusterService(registry, nodeSettings);
            try (ExternalKnnService service = new ExternalKnnService(nodeSettings, cs, pool, registry)) {
                StubDriver driverA = created.get("a");
                StubDriver driverB = created.get("b");
                assertNotNull(driverA);
                assertNotNull(driverB);

                // Make whichever driver is called second fail in phase 2
                AtomicInteger callCount = new AtomicInteger();
                driverA.failOnReloadCallNumber = 2;
                driverA.sharedReloadCounter = callCount;
                driverB.failOnReloadCallNumber = 2;
                driverB.sharedReloadCounter = callCount;

                MockSecureSettings newSecure = new MockSecureSettings();
                newSecure.setString("external_knn.providers.a.api_key", "new-a");
                newSecure.setString("external_knn.providers.b.api_key", "new-b");
                Settings nextSettings = Settings.builder().setSecureSettings(newSecure).build();

                expectThrows(IllegalStateException.class, () -> service.reloadCredentials(nextSettings));

                // Both providers must end up on the previous secure settings (rolled back cleanly)
                assertThat(driverA.lastReloadedSettings.get(), equalTo(nodeSettings));
                assertThat(driverB.lastReloadedSettings.get(), equalTo(nodeSettings));
            }
        } finally {
            ThreadPool.terminate(pool, 5, TimeUnit.SECONDS);
        }
    }

    public void testDynamicTypeHotSwapAndRemovalClosesOldDriver() throws Exception {
        Map<String, StubDriver> created = new ConcurrentHashMap<>();
        DriverRegistry registry = new DriverRegistry(
            List.of(new StubDriverFactory("qdrant", null, created), new StubDriverFactory("milvus", null, created))
        );
        TestThreadPool pool = new TestThreadPool(
            "external-knn-swap-test",
            new ScalingExecutorBuilder(ExternalKnnService.EXECUTOR_NAME, 1, 8, org.elasticsearch.core.TimeValue.timeValueSeconds(30), false)
        );
        try {
            Settings nodeSettings = Settings.EMPTY;
            ClusterSettings clusterSettings = new ClusterSettings(nodeSettings, Set.copyOf(ExternalKnnSettings.getSettings(registry)));
            ClusterService cs = mock(ClusterService.class);
            when(cs.getClusterSettings()).thenReturn(clusterSettings);
            when(cs.state()).thenReturn(ClusterState.EMPTY_STATE);

            try (ExternalKnnService service = new ExternalKnnService(nodeSettings, cs, pool, registry)) {
                // Dynamically add qdrant provider
                Settings s1 = Settings.builder().put("external_knn.providers.vec.type", "qdrant").build();
                clusterSettings.applySettings(s1);
                assertThat(service.resolveProvider("vec").type(), equalTo("qdrant"));
                StubDriver qdrantDriver = created.get("vec");
                assertNotNull(qdrantDriver);

                // Hot-swap provider type from qdrant -> milvus
                Settings s2 = Settings.builder().put("external_knn.providers.vec.type", "milvus").build();
                clusterSettings.applySettings(s2);
                assertThat(service.resolveProvider("vec").type(), equalTo("milvus"));
                StubDriver milvusDriver = created.get("vec");
                assertNotSame(qdrantDriver, milvusDriver);
                assertTrue(qdrantDriver.closedLatch.await(5, TimeUnit.SECONDS));

                // Dynamically remove provider
                clusterSettings.applySettings(Settings.EMPTY);
                expectThrows(DriverQueryValidationException.class, () -> service.resolveProvider("vec"));
                assertTrue(milvusDriver.closedLatch.await(5, TimeUnit.SECONDS));
            }
        } finally {
            ThreadPool.terminate(pool, 5, TimeUnit.SECONDS);
        }
    }

    public void testHttpEndpointValidationRedactsCredentialsAndRejectsHttp2RestrictedHeaders() {
        IllegalArgumentException badSyntax = expectThrows(
            IllegalArgumentException.class,
            () -> ExternalKnnSettings.PROVIDER_ENDPOINTS.getConcreteSettingForNamespace("p")
                .get(Settings.builder().putList("external_knn.providers.p.endpoints", "http://user:supersecret@bad host:6333").build())
        );
        assertThat(badSyntax.getMessage(), not(containsString("supersecret")));
        assertThat(badSyntax.getMessage(), not(containsString("user:")));

        IllegalArgumentException badSchemeWithCreds = expectThrows(
            IllegalArgumentException.class,
            () -> ExternalKnnSettings.PROVIDER_ENDPOINTS.getConcreteSettingForNamespace("p")
                .get(Settings.builder().putList("external_knn.providers.p.endpoints", "ftp://alice:topsecret@host:6333").build())
        );
        assertThat(badSchemeWithCreds.getMessage(), not(containsString("topsecret")));
        assertThat(badSchemeWithCreds.getMessage(), containsString("must not embed credentials"));

        for (String restricted : List.of("keep-alive", "Proxy-Connection", "TE")) {
            expectThrows(
                IllegalArgumentException.class,
                () -> ExternalKnnSettings.PROVIDER_AUTH_HEADER.getConcreteSettingForNamespace("p")
                    .get(Settings.builder().put("external_knn.providers.p.auth_header", restricted).build())
            );
        }
    }

    private static ClusterService mockClusterService(DriverRegistry registry, Settings nodeSettings) {
        ClusterSettings clusterSettings = new ClusterSettings(nodeSettings, Set.copyOf(ExternalKnnSettings.getSettings(registry)));
        ClusterService cs = mock(ClusterService.class);
        when(cs.getClusterSettings()).thenReturn(clusterSettings);
        when(cs.state()).thenReturn(ClusterState.EMPTY_STATE);
        return cs;
    }

    private static final class StubDriverFactory implements KnnDriverFactory {
        private final String type;
        @Nullable
        private final AtomicReference<DriverContext> capturedContext;
        @Nullable
        private final Map<String, StubDriver> created;

        StubDriverFactory(
            String type,
            @Nullable AtomicReference<DriverContext> capturedContext,
            @Nullable Map<String, StubDriver> created
        ) {
            this.type = type;
            this.capturedContext = capturedContext;
            this.created = created;
        }

        @Override
        public String type() {
            return type;
        }

        @Override
        public List<Setting<?>> registerSettings() {
            return List.of();
        }

        @Override
        public List<Setting.AffixSetting<?>> dynamicAffixSettings() {
            return List.of();
        }

        @Override
        public void validateProviderSettings(String providerName, Settings providerSettings) {}

        @Override
        public KnnDriver create(
            String providerName,
            Settings nodeSettings,
            Settings providerSettings,
            Settings secureSettings,
            DriverContext context
        ) {
            if (capturedContext != null) {
                capturedContext.set(context);
            }
            StubDriver driver = new StubDriver(providerName, type);
            driver.lastReloadedSettings.set(secureSettings);
            if (created != null) {
                created.put(providerName, driver);
            }
            return driver;
        }

        @Override
        public DriverQueryOptions parseQueryOptions(XContentParser parser) {
            throw new UnsupportedOperationException();
        }

        @Override
        public DriverQueryOptions readQueryOptions(StreamInput in) {
            throw new UnsupportedOperationException();
        }
    }

    private static class StubDriver implements KnnDriver {
        private final String providerName;
        private final String type;
        final CountDownLatch closedLatch = new CountDownLatch(1);
        final AtomicReference<Settings> lastReloadedSettings = new AtomicReference<>(Settings.EMPTY);
        final List<Settings> reloadHistory = new ArrayList<>();
        int failOnReloadCallNumber = -1;
        AtomicInteger sharedReloadCounter;

        StubDriver(String providerName, String type) {
            this.providerName = providerName;
            this.type = type;
        }

        @Override
        public String providerName() {
            return providerName;
        }

        @Override
        public String type() {
            return type;
        }

        @Override
        public DriverCapabilities capabilities() {
            return new DriverCapabilities(ScoreSemantics.RELEVANCE, true, true, true);
        }

        @Override
        public long timeoutNanos() {
            return TimeUnit.SECONDS.toNanos(1);
        }

        @Override
        public void validateRequest(KnnSearchRequest request, boolean shardMode) {}

        @Override
        public void searchGlobal(KnnSearchRequest request, ActionListener<KnnHitList> listener) {
            listener.onResponse(KnnHitList.EMPTY);
        }

        @Override
        public void searchShard(ShardContext shard, KnnSearchRequest request, ActionListener<KnnHitList> listener) {
            listener.onResponse(KnnHitList.EMPTY);
        }

        @Override
        public void updateDynamicSettings(Settings providerSettings) {}

        @Override
        public void reloadCredentials(Settings secureSettings) {
            if (sharedReloadCounter != null && failOnReloadCallNumber > 0) {
                int n = sharedReloadCounter.incrementAndGet();
                if (n == failOnReloadCallNumber) {
                    throw new IllegalStateException("simulated phase-2 reload failure");
                }
            }
            reloadHistory.add(secureSettings);
            lastReloadedSettings.set(secureSettings);
        }

        @Override
        public void close() {
            closedLatch.countDown();
        }
    }
}
