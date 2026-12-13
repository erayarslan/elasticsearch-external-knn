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

package org.elasticsearch.plugin.externalknn.driver.redis;

import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;
import org.elasticsearch.plugin.externalknn.util.HitGatherer;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class AsyncRedisKnnClientTests extends ESTestCase {

    public void testSearchKnnAndConnectionReuse() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try (MockRedisServer server = new MockRedisServer(args -> {
            String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
            assertThat(cmd, equalTo("FT.SEARCH"));
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 101L, 202L }, new float[] { 0.2f, 0.8f });
        });
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueSeconds(2),
                4
            )
        ) {
            KnnHitList first = searchSync(client, "vec_idx", "vec", new float[] { 0.1f, 0.2f }, "ext_id", 10, "*", DistanceMetric.COSINE);
            assertThat(first.size(), equalTo(2));
            assertThat(first.ids()[0], equalTo(101L));
            assertThat((double) first.scores()[0], closeTo(0.9, 1e-6));
            assertThat(first.ids()[1], equalTo(202L));
            assertThat((double) first.scores()[1], closeTo(0.6, 1e-6));

            // Second sequential request should reuse the pooled connection
            KnnHitList second = searchSync(client, "vec_idx", "vec", new float[] { 0.3f, 0.4f }, "ext_id", 10, "*", DistanceMetric.L2);
            assertThat(second.size(), equalTo(2));
            assertThat(server.acceptedConnections(), equalTo(1));
        } finally {
            terminate(executor);
        }
    }

    public void testAclAuthentication() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (MockRedisServer server = new MockRedisServer(args -> {
            String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
            if ("AUTH".equals(cmd)) {
                String user = new String(args.get(1), StandardCharsets.UTF_8);
                String pass = new String(args.get(2), StandardCharsets.UTF_8);
                if ("redis-user".equals(user) && "redis-pass".equals(pass)) {
                    return MockRedisServer.simpleOk();
                }
                return MockRedisServer.errorReply("WRONGPASS invalid credentials");
            }
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 7L }, new float[] { 0.0f });
        });
            SecureString user = new SecureString("redis-user".toCharArray());
            SecureString pass = new SecureString("redis-pass".toCharArray());
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                user,
                pass,
                TimeValue.timeValueSeconds(2),
                2
            )
        ) {
            KnnHitList hits = searchSync(client, "idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
            assertThat(hits.size(), equalTo(1));
            assertThat(hits.ids()[0], equalTo(7L));
            assertThat(server.receivedCommands().size(), equalTo(2));
        } finally {
            terminate(executor);
        }
    }

    public void testTimeoutEnforcementAgainstSlowServer() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch releaseServer = new CountDownLatch(1);
        try (MockRedisServer server = new MockRedisServer(args -> {
            try {
                releaseServer.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 1L }, new float[] { 0.1f });
        });
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueMillis(50),
                2
            )
        ) {
            Exception ex = searchExpectFailure(client);
            assertThat(ex, instanceOf(TimeoutException.class));
        } finally {
            releaseServer.countDown();
            terminate(executor);
        }
    }

    public void testStalePooledConnectionRecovery() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch closedLatch = new CountDownLatch(1);
        try (
            MockRedisServer server = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 55L }, new float[] { 0.5f })
            );
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueSeconds(2),
                2
            )
        ) {
            server.setCloseAfterReply(true);
            server.setOnConnectionClosed(closedLatch::countDown);
            KnnHitList first = searchSync(client, "idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
            assertThat(first.size(), equalTo(1));

            // Wait deterministically for the server socket to close, then send a second request; client transparently reconnects
            assertTrue(closedLatch.await(3, TimeUnit.SECONDS));
            server.setCloseAfterReply(false);
            KnnHitList second = searchSync(client, "idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
            assertThat(second.size(), equalTo(1));
            assertThat(second.ids()[0], equalTo(55L));
        } finally {
            terminate(executor);
        }
    }

    public void testProtocolErrorPropagated() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (
            MockRedisServer server = new MockRedisServer(args -> MockRedisServer.errorReply("ERR index not found"));
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueSeconds(2),
                2
            )
        ) {
            Exception ex = searchExpectFailure(client);
            assertThat(ex, instanceOf(Resp2Codec.RedisProtocolException.class));
            assertTrue(ex.getMessage().contains("index not found"));
        } finally {
            terminate(executor);
        }
    }

    public void testThreadContextIsolationAcrossConcurrentUsers() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExecutorService rawExecutor = Executors.newFixedThreadPool(4);
        // Simulate ES EsThreadPoolExecutor context preservation on submit!
        Executor esLikeExecutor = cmd -> rawExecutor.execute(threadContext.preserveContext(cmd));

        try (
            MockRedisServer server = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 1L }, new float[] { 0.2f })
            );
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                esLikeExecutor,
                threadContext,
                "127.0.0.1",
                server.port(),
                List.of(),
                null,
                null,
                TimeValue.timeValueSeconds(2),
                2,
                2,
                128,
                false,
                TimeValue.timeValueSeconds(30),
                true,
                RedisReadFrom.MASTER,
                false,
                "",
                List.of(),
                List.of(),
                null,
                null
            )
        ) {
            // Request 1 starts the lazy event loop while ThreadContext carries admin header
            AtomicReference<String> user1Seen = new AtomicReference<>();
            CountDownLatch latch1 = new CountDownLatch(1);
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                threadContext.putHeader("x-test-user", "admin");
                client.searchKnn("idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE, new ActionListener<>() {
                    @Override
                    public void onResponse(KnnHitList hits) {
                        user1Seen.set(threadContext.getHeader("x-test-user"));
                        latch1.countDown();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        latch1.countDown();
                    }
                });
            }
            assertTrue(latch1.await(5, TimeUnit.SECONDS));
            assertThat(user1Seen.get(), equalTo("admin"));

            // Request 2 carries guest header -> must see "guest", never leaked "admin" from event loop thread!
            AtomicReference<String> user2Seen = new AtomicReference<>();
            CountDownLatch latch2 = new CountDownLatch(1);
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                threadContext.putHeader("x-test-user", "guest");
                client.searchKnn("idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE, new ActionListener<>() {
                    @Override
                    public void onResponse(KnnHitList hits) {
                        user2Seen.set(threadContext.getHeader("x-test-user"));
                        latch2.countDown();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        latch2.countDown();
                    }
                });
            }
            assertTrue(latch2.await(5, TimeUnit.SECONDS));
            assertThat(user2Seen.get(), equalTo("guest"));

            // Request 3 has empty context -> must see null, never leaked "admin"!
            AtomicReference<String> user3Seen = new AtomicReference<>("UNSET");
            CountDownLatch latch3 = new CountDownLatch(1);
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                client.searchKnn("idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE, new ActionListener<>() {
                    @Override
                    public void onResponse(KnnHitList hits) {
                        user3Seen.set(threadContext.getHeader("x-test-user"));
                        latch3.countDown();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        latch3.countDown();
                    }
                });
            }
            assertTrue(latch3.await(5, TimeUnit.SECONDS));
            assertNull("Must not leak prior user's ThreadContext header", user3Seen.get());
        } finally {
            terminate(rawExecutor);
        }
    }

    public void testCloseWhileRequestsInFlightCompletesAllListeners() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        CountDownLatch serverReceived = new CountDownLatch(2);
        CountDownLatch releaseServer = new CountDownLatch(1);
        try (MockRedisServer server = new MockRedisServer(args -> {
            serverReceived.countDown();
            try {
                releaseServer.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 1L }, new float[] { 0.1f });
        });
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                null,
                null,
                TimeValue.timeValueSeconds(5),
                4
            )
        ) {
            int numRequests = 6;
            CountDownLatch done = new CountDownLatch(numRequests);
            AtomicInteger failures = new AtomicInteger();
            for (int i = 0; i < numRequests; i++) {
                client.searchKnn("idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE, new ActionListener<>() {
                    @Override
                    public void onResponse(KnnHitList hits) {
                        done.countDown();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        failures.incrementAndGet();
                        done.countDown();
                    }
                });
            }
            assertTrue(serverReceived.await(3, TimeUnit.SECONDS));
            client.close();
            releaseServer.countDown();
            assertTrue("All in-flight listeners must complete on close()", done.await(5, TimeUnit.SECONDS));
            assertTrue("Expected in-flight requests to fail on close", failures.get() > 0);
        } finally {
            releaseServer.countDown();
            terminate(executor);
        }
    }

    public void testAsyncDnsFailureAndAtomicCredentialReload() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (
            MockRedisServer server = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 42L }, new float[] { 0.2f })
            );
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "nonexistent.invalid",
                6379,
                null,
                null,
                TimeValue.timeValueSeconds(2),
                2
            )
        ) {
            Exception dnsErr = searchExpectFailure(client);
            assertThat(dnsErr, instanceOf(IOException.class));

            // Switch to healthy endpoint -> must recover cleanly
            client.updateHost("127.0.0.1");
            client.updatePort(server.port());
            KnnHitList hits = searchSync(client, "idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
            assertThat(hits.size(), equalTo(1));

            // Atomic reloadCredentials: invalid Sentinel creds (user without pass) must reject without mutating data creds
            try (
                SecureString dataPass = new SecureString("new-pass".toCharArray());
                SecureString badSentinelUser = new SecureString("sentinel-user-only".toCharArray())
            ) {
                expectThrows(IllegalArgumentException.class, () -> client.reloadCredentials(null, dataPass, badSentinelUser, null));
            }
            // Server still accepts unauthenticated search because dataCredentials were NOT partially mutated
            KnnHitList afterFailedReload = searchSync(client, "idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
            assertThat(afterFailedReload.size(), equalTo(1));
        } finally {
            terminate(executor);
        }
    }

    public void testMultiSeedFailoverWithBlackholedFirstSeed() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        CountDownLatch releaseBlackhole = new CountDownLatch(1);
        AtomicReference<RedisEndpoint> healthyEp = new AtomicReference<>();
        try (
            // First cluster seed accepts TCP and never responds (blackhole)
            MockRedisServer blackholeSeed = new MockRedisServer(args -> {
                try {
                    releaseBlackhole.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                return null;
            });
            // Second cluster seed answers CLUSTER SLOTS and FT.SEARCH normally
            MockRedisServer healthySeed = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("CLUSTER".equals(cmd)) {
                    return MockRedisServer.encodeClusterSlotsReply(List.of(healthyEp.get()), false);
                }
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 808L }, new float[] { 0.1f });
            })
        ) {
            healthyEp.set(new RedisEndpoint("127.0.0.1", healthySeed.port()));
            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    6379,
                    List.of("127.0.0.1:" + blackholeSeed.port(), "127.0.0.1:" + healthySeed.port()),
                    null,
                    null,
                    TimeValue.timeValueMillis(1200),
                    4,
                    true,
                    TimeValue.timeValueSeconds(30),
                    true
                )
            ) {
                // Per-attempt timeout budgeting ensures the blackholed first seed gets at most half the budget,
                // leaving time to fall over to healthySeed and complete the search!
                KnnHitList hits = searchSync(client, "idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
                assertThat(hits.size(), equalTo(1));
                assertThat(hits.ids()[0], equalTo(808L));
            }
        } finally {
            releaseBlackhole.countDown();
            terminate(executor);
        }
    }

    public void testNonFatalRedisErrorDoesNotTearDownPipelinedChannel() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (MockRedisServer server = new MockRedisServer(args -> {
            String idx = new String(args.get(1), StandardCharsets.UTF_8);
            if ("bad_idx".equals(idx)) {
                return MockRedisServer.errorReply("ERR Syntax error at offset 0");
            }
            return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 99L }, new float[] { 0.2f });
        });
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                executor,
                "127.0.0.1",
                server.port(),
                List.of(),
                null,
                null,
                TimeValue.timeValueSeconds(2),
                1,
                1,
                32,
                false,
                TimeValue.timeValueSeconds(30),
                true,
                RedisReadFrom.MASTER,
                false,
                "",
                List.of(),
                List.of(),
                null,
                null
            )
        ) {
            KnnHitList first = searchSync(client, "good_idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
            assertThat(first.ids()[0], equalTo(99L));

            // Generic ERR response must fail only that command without closing the multiplexed TCP connection
            CountDownLatch errLatch = new CountDownLatch(1);
            AtomicReference<Exception> errRef = new AtomicReference<>();
            client.searchKnn(
                "bad_idx",
                "v",
                new float[] { 1.0f },
                "ext_id",
                5,
                "*",
                DistanceMetric.COSINE,
                ActionListener.wrap(h -> errLatch.countDown(), e -> {
                    errRef.set(e);
                    errLatch.countDown();
                })
            );
            assertTrue(errLatch.await(3, TimeUnit.SECONDS));
            assertThat(errRef.get(), instanceOf(Resp2Codec.RedisProtocolException.class));

            KnnHitList second = searchSync(client, "good_idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
            assertThat(second.ids()[0], equalTo(99L));
            assertThat("Generic ERR must not close/reconnect persistent channel", server.acceptedConnections(), equalTo(1));
        } finally {
            terminate(executor);
        }
    }

    public void testRetainedTopologyBackoffSurvivesSentinelOutage() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        AtomicInteger sentinelCalls = new AtomicInteger();
        AtomicReference<RedisEndpoint> masterEp = new AtomicReference<>();
        CountDownLatch releaseBlackhole = new CountDownLatch(1);
        try (
            MockRedisServer dataMaster = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 707L }, new float[] { 0.1f })
            );
            MockRedisServer sentinel = new MockRedisServer(args -> {
                if (sentinelCalls.incrementAndGet() == 1) {
                    return MockRedisServer.encodeSentinelMasterReply(
                        new MockRedisServer.SentinelMasterEntry("mymaster", masterEp.get(), "master")
                    );
                }
                // Simulate Sentinel outage (blackhole) on subsequent refresh attempts
                try {
                    releaseBlackhole.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                return null;
            })
        ) {
            masterEp.set(new RedisEndpoint("127.0.0.1", dataMaster.port()));
            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    6379,
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueMillis(400),
                    4,
                    false,
                    TimeValue.timeValueMillis(100),
                    true,
                    RedisReadFrom.MASTER,
                    true,
                    "mymaster",
                    List.of(),
                    List.of("127.0.0.1:" + sentinel.port()),
                    null,
                    null
                )
            ) {
                // 1. Cold discovery succeeds against Sentinel and queries dataMaster
                KnnHitList first = searchSync(client, "idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
                assertThat(first.ids()[0], equalTo(707L));
                assertThat(sentinelCalls.get(), equalTo(1));

                // 2. Force TTL expiry while Sentinel is now blackholed -> discovery uses at most half the budget,
                // retains previous topology with backoff, AND still completes FT.SEARCH against healthy dataMaster!
                client.updateTopologyRefreshInterval(TimeValue.timeValueMillis(100));
                Thread.sleep(120L);
                KnnHitList duringOutage = searchSync(client, "idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
                assertThat(duringOutage.ids()[0], equalTo(707L));
                assertThat(sentinelCalls.get(), equalTo(2));

                // 3. Immediate follow-up request hits backoff-retained topology without probing dead Sentinel again!
                KnnHitList followUp = searchSync(client, "idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE);
                assertThat(followUp.ids()[0], equalTo(707L));
                assertThat("Retained topology backoff must prevent immediate re-probe storm", sentinelCalls.get(), equalTo(2));
            }
        } finally {
            releaseBlackhole.countDown();
            terminate(executor);
        }
    }

    public void testCrossGenerationDiscoveryWaitersAreIsolated() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        CountDownLatch gen1InFlight = new CountDownLatch(1);
        CountDownLatch releaseGen1 = new CountDownLatch(1);
        AtomicReference<RedisEndpoint> masterEp = new AtomicReference<>();
        AtomicReference<RedisEndpoint> replicaEp = new AtomicReference<>();
        AtomicInteger masterQueries = new AtomicInteger();

        try (
            MockRedisServer master = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 111L }, new float[] { 0.5f })
            );
            MockRedisServer replica = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 222L }, new float[] { 0.1f })
            );
            MockRedisServer sentinel = new MockRedisServer(args -> {
                String sub = new String(args.get(1), StandardCharsets.US_ASCII);
                if ("GET-MASTER-ADDR-BY-NAME".equals(sub)) {
                    if (masterQueries.incrementAndGet() == 1) {
                        gen1InFlight.countDown();
                        try {
                            releaseGen1.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return MockRedisServer.encodeSentinelMasterAddrReply(masterEp.get());
                }
                if ("REPLICAS".equals(sub)) {
                    return MockRedisServer.encodeSentinelReplicasReply(
                        List.of(new MockRedisServer.SentinelReplicaInfo(replicaEp.get(), "slave", "ok"))
                    );
                }
                return MockRedisServer.errorReply("ERR unknown subcommand '" + sub + "'");
            })
        ) {
            masterEp.set(new RedisEndpoint("127.0.0.1", master.port()));
            replicaEp.set(new RedisEndpoint("127.0.0.1", replica.port()));
            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    executor,
                    "127.0.0.1",
                    6379,
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(3),
                    4,
                    false,
                    TimeValue.timeValueSeconds(60),
                    false,
                    RedisReadFrom.MASTER,
                    true,
                    "mymaster",
                    List.of(),
                    List.of("127.0.0.1:" + sentinel.port()),
                    null,
                    null
                )
            ) {
                // Request 1 starts gen-1 discovery (read_from=MASTER, no replicas fetched) and blocks in Sentinel
                CountDownLatch r1Done = new CountDownLatch(1);
                AtomicReference<KnnHitList> r1Hits = new AtomicReference<>();
                client.searchKnn("idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE, ActionListener.wrap(h -> {
                    r1Hits.set(h);
                    r1Done.countDown();
                }, e -> r1Done.countDown()));
                assertTrue(gen1InFlight.await(3, TimeUnit.SECONDS));

                // Dynamically switch to REPLICA_ONLY (bumps topologyGeneration to gen-2) and issue Request 2
                client.updateReadFrom(RedisReadFrom.REPLICA_ONLY);
                CountDownLatch r2Done = new CountDownLatch(1);
                AtomicReference<KnnHitList> r2Hits = new AtomicReference<>();
                AtomicReference<Exception> r2Err = new AtomicReference<>();
                client.searchKnn("idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE, ActionListener.wrap(h -> {
                    r2Hits.set(h);
                    r2Done.countDown();
                }, e -> {
                    r2Err.set(e);
                    r2Done.countDown();
                }));

                // Release gen-1 -> must NOT hijack gen-2 waiter with empty-replica gen-1 snapshot!
                releaseGen1.countDown();
                assertTrue(r2Done.await(5, TimeUnit.SECONDS));
                assertNull("Gen-2 waiter must not fail due to stale gen-1 snapshot: " + r2Err.get(), r2Err.get());
                assertThat(r2Hits.get().ids()[0], equalTo(222L));
                assertTrue(r1Done.await(5, TimeUnit.SECONDS));
            }
        } finally {
            releaseGen1.countDown();
            terminate(executor);
        }
    }

    public void testClusterMovedRedirectParsingAndSentinelMasterFallbackEligibility() {
        // H6: MOVED handles IPv4, bare IPv6, bracketed IPv6, empty/unspecified hosts via sourceHost; ASK returns null
        assertThat(
            AsyncRedisKnnClient.tryParseClusterMovedEndpoint(
                new Resp2Codec.RedisProtocolException("Redis returned error: MOVED 3999 10.0.0.2:7001"),
                "10.0.0.1"
            ),
            equalTo(new RedisEndpoint("10.0.0.2", 7001))
        );
        assertThat(
            AsyncRedisKnnClient.tryParseClusterMovedEndpoint(
                new Resp2Codec.RedisProtocolException("Redis returned error: MOVED 3999 2001:db8::1:7001"),
                "2001:db8::9"
            ),
            equalTo(new RedisEndpoint("2001:db8::1", 7001))
        );
        assertThat(
            AsyncRedisKnnClient.tryParseClusterMovedEndpoint(
                new Resp2Codec.RedisProtocolException("Redis returned error: MOVED 3999 [::1]:7002"),
                "2001:db8::9"
            ),
            equalTo(new RedisEndpoint("::1", 7002))
        );
        assertThat(
            AsyncRedisKnnClient.tryParseClusterMovedEndpoint(
                new Resp2Codec.RedisProtocolException("Redis returned error: MOVED 3999 :7003"),
                "10.0.0.9"
            ),
            equalTo(new RedisEndpoint("10.0.0.9", 7003))
        );
        assertThat(
            AsyncRedisKnnClient.tryParseClusterMovedEndpoint(
                new Resp2Codec.RedisProtocolException("Redis returned error: MOVED 3999 0.0.0.0:7003"),
                "10.0.0.9"
            ),
            equalTo(new RedisEndpoint("10.0.0.9", 7003))
        );
        assertThat(
            AsyncRedisKnnClient.tryParseClusterMovedEndpoint(
                new Resp2Codec.RedisProtocolException("Redis returned error: MOVED 3999 :::7003"),
                "2001:db8::9"
            ),
            equalTo(new RedisEndpoint("2001:db8::9", 7003))
        );
        assertNull(
            "ASK must not be redirected without ASKING handshake",
            AsyncRedisKnnClient.tryParseClusterMovedEndpoint(
                new Resp2Codec.RedisProtocolException("Redis returned error: ASK 3999 10.0.0.2:7001"),
                "10.0.0.1"
            )
        );

        // M6: Sentinel MASTER fallback only triggers on genuine server NOPERM / unknown subcommand errors
        assertTrue(
            AsyncRedisKnnClient.isSentinelMasterFallbackEligible(
                new Resp2Codec.RedisProtocolException("Redis returned error: NOPERM this user has no permissions")
            )
        );
        assertTrue(
            AsyncRedisKnnClient.isSentinelMasterFallbackEligible(
                new Resp2Codec.RedisProtocolException("Redis returned error: ERR unknown subcommand 'master'")
            )
        );
        assertTrue(
            AsyncRedisKnnClient.isSentinelMasterFallbackEligible(
                new Resp2Codec.RedisProtocolException("Redis returned error: ERR Unknown command 'SENTINEL'")
            )
        );
        assertFalse(
            "Unhealthy master role-reported=[unknown] must never bypass health check",
            AsyncRedisKnnClient.isSentinelMasterFallbackEligible(
                new Resp2Codec.RedisProtocolException("Sentinel master [m1] unhealthy: role-reported=[unknown]")
            )
        );
        assertFalse(
            AsyncRedisKnnClient.isSentinelMasterFallbackEligible(
                new Resp2Codec.RedisProtocolException("Redis returned error: ERR unexpected")
            )
        );
        assertFalse(
            AsyncRedisKnnClient.isSentinelMasterFallbackEligible(new java.io.IOException("unknown host"))
        );
    }

    private static KnnHitList searchSync(
        AsyncRedisKnnClient client,
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String filter,
        DistanceMetric metric
    ) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<KnnHitList> result = new AtomicReference<>();
        AtomicReference<Exception> error = new AtomicReference<>();
        client.searchKnn(index, vectorField, vector, idField, k, filter, metric, new ActionListener<>() {
            @Override
            public void onResponse(KnnHitList hits) {
                result.set(hits);
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                error.set(e);
                latch.countDown();
            }
        });
        assertTrue("timed out waiting for async Redis callback", latch.await(5, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw error.get();
        }
        return result.get();
    }

    private static Exception searchExpectFailure(AsyncRedisKnnClient client) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> error = new AtomicReference<>();
        client.searchKnn("idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE, new ActionListener<>() {
            @Override
            public void onResponse(KnnHitList hits) {
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                error.set(e);
                latch.countDown();
            }
        });
        assertTrue("timed out waiting for async Redis failure callback", latch.await(5, TimeUnit.SECONDS));
        assertNotNull("expected failure exception", error.get());
        return error.get();
    }
}
