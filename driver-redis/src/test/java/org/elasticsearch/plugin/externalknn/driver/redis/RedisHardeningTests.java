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

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.KnnSearchRequest;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryValidationException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class RedisHardeningTests extends ESTestCase {

    public void testValidateRedisFilterBlocksSingleQuoteGroupingBreakoutAndAllowsApostrophesAndTagWildcards() throws Exception {
        // H13: bare single quotes must NOT suppress parenthesis tracking
        expectThrows(IllegalArgumentException.class, () -> RedisQueryOptions.validateRedisFilter("@tenant:{a}') | (*'"));
        expectThrows(IllegalArgumentException.class, () -> RedisQueryOptions.validateRedisFilter("@tag:{w'a)b'}"));
        expectThrows(IllegalArgumentException.class, () -> RedisQueryOptions.validateRedisFilter("@tag:{w'unclosed}"));

        // Legitimate apostrophes and DIALECT 2 tag wildcards must be accepted
        RedisQueryOptions.validateRedisFilter("@title:don't");
        RedisQueryOptions.validateRedisFilter("@tag:{w'abc*'}");
        RedisQueryOptions.validateRedisFilter("(@tag:{w'foo*'|bar}) @title:o'reilly");

        // L6: float ef_runtime must be rejected by strict parser.intValue(false)
        try (
            XContentParser parser = XContentType.JSON.xContent().createParser(
                XContentParserConfiguration.EMPTY,
                "{\"ef_runtime\": 64.5}"
            )
        ) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            expectThrows(Exception.class, () -> RedisQueryOptions.fromXContent(parser));
        }
    }

    public void testResp2CodecValidationAndAlignmentAndDriverWildcardChecks() throws Exception {
        // L7: encodeFtSearchCommand rejects k < 1
        expectThrows(
            IllegalArgumentException.class,
            () -> Resp2Codec.encodeFtSearchCommand("idx", "vec", new float[] { 1.0f }, "ext_id", 0, "*")
        );

        // L7: parseFtSearchResponse rejects leading "+42" consistently with streaming decoder
        List<Object> replyWithPlusId = List.of(
            1L,
            "doc:1".getBytes(StandardCharsets.UTF_8),
            List.of(
                "ext_id".getBytes(StandardCharsets.UTF_8),
                "+42".getBytes(StandardCharsets.UTF_8),
                Resp2Codec.VECTOR_DISTANCE_FIELD.getBytes(StandardCharsets.UTF_8),
                "0.1".getBytes(StandardCharsets.UTF_8)
            )
        );
        KnnHitList hits = Resp2Codec.parseFtSearchResponse(replyWithPlusId, "ext_id", DistanceMetric.COSINE, 5);
        assertTrue(hits.isEmpty());

        // L7: Sentinel replica role-reported="replica" is accepted as healthy
        List<Object> replicasReply = List.of(
            List.of(
                "ip".getBytes(StandardCharsets.UTF_8),
                "127.0.0.1".getBytes(StandardCharsets.UTF_8),
                "port".getBytes(StandardCharsets.UTF_8),
                "6380".getBytes(StandardCharsets.UTF_8),
                "flags".getBytes(StandardCharsets.UTF_8),
                "slave".getBytes(StandardCharsets.UTF_8),
                "master-link-status".getBytes(StandardCharsets.UTF_8),
                "ok".getBytes(StandardCharsets.UTF_8),
                "role-reported".getBytes(StandardCharsets.UTF_8),
                "replica".getBytes(StandardCharsets.UTF_8)
            )
        );
        List<RedisEndpoint> parsedReplicas = Resp2Codec.parseSentinelReplicasResponse(replicasReply, "127.0.0.1");
        assertThat(parsedReplicas.size(), equalTo(1));
        assertThat(parsedReplicas.get(0).port(), equalTo(6380));

        // L7: RedisKnnDriver rejects '*' in vectorField and idField
        ExecutorService exec = Executors.newSingleThreadExecutor();
        try (
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(exec, "127.0.0.1", 6379, null, null, TimeValue.timeValueSeconds(1), 2);
            RedisKnnDriver driver = new RedisKnnDriver("r", client)
        ) {
            expectThrows(
                DriverQueryValidationException.class,
                () -> driver.validateRequest(new KnnSearchRequest("idx", "vec*", new float[] { 1.0f }, "ext_id", 5, null, null, null), false)
            );
            expectThrows(
                DriverQueryValidationException.class,
                () -> driver.validateRequest(new KnnSearchRequest("idx", "vec", new float[] { 1.0f }, "id*", 5, null, null, null), false)
            );
        } finally {
            terminate(exec);
        }
    }

    public void testConnectHandshakeSlowerThanSingleRequestTimeoutDoesNotLivelock() throws Exception {
        // H10: Request 1 starts AUTH with a 400ms timeout; Request 2 joins ~220ms later (deadline ~620ms),
        // advancing connectDeadlineNanos past Request 1's timeout. Once Request 1 times out individually,
        // AUTH completes cleanly on the same connection so Request 2 succeeds with generous margin!
        ExecutorService exec = Executors.newFixedThreadPool(4);
        AtomicInteger authAttempts = new AtomicInteger();
        CountDownLatch authEntered = new CountDownLatch(1);
        CountDownLatch releaseAuth = new CountDownLatch(1);
        try (
            MockRedisServer server = new MockRedisServer(args -> {
                String cmd = new String(args.get(0), StandardCharsets.US_ASCII);
                if ("AUTH".equals(cmd)) {
                    authAttempts.incrementAndGet();
                    authEntered.countDown();
                    try {
                        releaseAuth.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    }
                    return MockRedisServer.simpleOk();
                }
                return MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 77L }, new float[] { 0.1f });
            });
            SecureString pass = new SecureString("secret".toCharArray());
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                exec,
                "127.0.0.1",
                server.port(),
                null,
                pass,
                TimeValue.timeValueMillis(400),
                1
            )
        ) {
            CountDownLatch r1Done = new CountDownLatch(1);
            CountDownLatch r2Done = new CountDownLatch(1);
            AtomicReference<KnnHitList> r2Hits = new AtomicReference<>();
            AtomicReference<Exception> r2Err = new AtomicReference<>();

            client.searchKnn("idx", "vec", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE, ActionListener.wrap(
                h -> r1Done.countDown(),
                e -> r1Done.countDown()
            ));
            assertTrue("AUTH handshake must start before Request 2 joins", authEntered.await(3, TimeUnit.SECONDS));
            Thread.sleep(200L);
            client.searchKnn("idx", "vec", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE, ActionListener.wrap(
                h -> {
                    r2Hits.set(h);
                    r2Done.countDown();
                },
                e -> {
                    r2Err.set(e);
                    r2Done.countDown();
                }
            ));

            assertTrue("Request 1 must time out individually while AUTH is held", r1Done.await(3, TimeUnit.SECONDS));
            releaseAuth.countDown();
            assertTrue(r2Done.await(5, TimeUnit.SECONDS));
            assertNull("Expected Request 2 to succeed without connect livelock, got: " + r2Err.get(), r2Err.get());
            assertThat(r2Hits.get().ids()[0], equalTo(77L));
            assertThat(authAttempts.get(), equalTo(1));
        } finally {
            releaseAuth.countDown();
            terminate(exec);
        }
    }

    public void testSentinelReplicasFailureRetainsPreviousReplicasAndSentinelMasterRejectsODown() throws Exception {
        // H11 + M15d: Sentinel #1 reports master as o_down -> fails over to Sentinel #2's healthy master + replica.
        // Then on refresh, SENTINEL REPLICAS fails on ALL Sentinels -> previous replica is retained so replica_only still works!
        ExecutorService exec = Executors.newFixedThreadPool(4);
        AtomicBoolean failAllReplicas = new AtomicBoolean(false);
        AtomicReference<RedisEndpoint> masterEp = new AtomicReference<>();
        AtomicReference<RedisEndpoint> replicaEp = new AtomicReference<>();

        try (
            MockRedisServer master = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 1L }, new float[] { 0.5f })
            );
            MockRedisServer replica = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 2L }, new float[] { 0.1f })
            );
            MockRedisServer sentinel1 = new MockRedisServer(args -> {
                String sub = new String(args.get(1), StandardCharsets.US_ASCII);
                if ("MASTER".equals(sub)) {
                    // Reports o_down -> must be rejected by SENTINEL MASTER health check (M15d)
                    return MockRedisServer.encodeSentinelMasterReply(
                        new MockRedisServer.SentinelMasterEntry("shard0", masterEp.get(), "master,o_down")
                    );
                }
                return MockRedisServer.errorReply("ERR replicas unavailable");
            });
            MockRedisServer sentinel2 = new MockRedisServer(args -> {
                String sub = new String(args.get(1), StandardCharsets.US_ASCII);
                if ("MASTER".equals(sub)) {
                    return MockRedisServer.encodeSentinelMasterReply(
                        new MockRedisServer.SentinelMasterEntry("shard0", masterEp.get(), "master")
                    );
                }
                if ("REPLICAS".equals(sub)) {
                    if (failAllReplicas.get()) {
                        return MockRedisServer.errorReply("ERR transient replicas timeout");
                    }
                    return MockRedisServer.encodeSentinelReplicasReply(
                        List.of(new MockRedisServer.SentinelReplicaInfo(replicaEp.get(), "slave", "ok"))
                    );
                }
                return MockRedisServer.errorReply("ERR unknown");
            })
        ) {
            masterEp.set(new RedisEndpoint("127.0.0.1", master.port()));
            replicaEp.set(new RedisEndpoint("127.0.0.1", replica.port()));
            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    exec,
                    "127.0.0.1",
                    6379,
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(2),
                    4,
                    false,
                    TimeValue.timeValueMillis(80),
                    false,
                    RedisReadFrom.REPLICA_ONLY,
                    true,
                    "shard0",
                    List.of(),
                    List.of("127.0.0.1:" + sentinel1.port(), "127.0.0.1:" + sentinel2.port()),
                    null,
                    null
                )
            ) {
                KnnHitList first = searchSync(client);
                assertThat(first.ids()[0], equalTo(2L));

                // Trigger refresh while SENTINEL REPLICAS fails on all Sentinels
                failAllReplicas.set(true);
                Thread.sleep(100L);
                KnnHitList afterTransientReplicaErr = searchSync(client);
                assertThat(afterTransientReplicaErr.ids()[0], equalTo(2L));
            }
        } finally {
            terminate(exec);
        }
    }

    public void testSentinelPartialTopologyUnblocksHealthyShardModeWhileCoordinatorEnforcesStrictPartialPolicy() throws Exception {
        // M12: 2 Sentinel shards where shard-1 is o_down and allow_partial_results=false.
        // Shard-mode query on shard 0 MUST succeed; coordinator query MUST fail fast.
        ExecutorService exec = Executors.newFixedThreadPool(4);
        AtomicReference<RedisEndpoint> shard0Ep = new AtomicReference<>();
        try (
            MockRedisServer shard0 = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 100L }, new float[] { 0.1f })
            );
            MockRedisServer sentinel = new MockRedisServer(args -> {
                String sub = new String(args.get(1), StandardCharsets.US_ASCII);
                if ("MASTERS".equals(sub)) {
                    return MockRedisServer.encodeSentinelMastersReply(
                        List.of(
                            new MockRedisServer.SentinelMasterEntry("shard-0", shard0Ep.get(), "master"),
                            new MockRedisServer.SentinelMasterEntry("shard-1", new RedisEndpoint("127.0.0.1", 6399), "master,o_down")
                        )
                    );
                }
                return MockRedisServer.errorReply("ERR unexpected");
            })
        ) {
            shard0Ep.set(new RedisEndpoint("127.0.0.1", shard0.port()));
            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    exec,
                    "127.0.0.1",
                    6379,
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(2),
                    4,
                    false,
                    TimeValue.timeValueSeconds(30),
                    false,
                    RedisReadFrom.MASTER,
                    true,
                    "",
                    List.of(),
                    List.of("127.0.0.1:" + sentinel.port()),
                    null,
                    null
                )
            ) {
                // Shard 0 is healthy -> shard-mode succeeds even though allow_partial_results=false
                CountDownLatch s0Latch = new CountDownLatch(1);
                AtomicReference<KnnHitList> s0Hits = new AtomicReference<>();
                AtomicReference<Exception> s0Err = new AtomicReference<>();
                client.searchKnnForShard(
                    0,
                    "idx",
                    "v",
                    new float[] { 1.0f },
                    "ext_id",
                    5,
                    "*",
                    DistanceMetric.COSINE,
                    null,
                    null,
                    null,
                    ActionListener.wrap(h -> {
                        s0Hits.set(h);
                        s0Latch.countDown();
                    }, e -> {
                        s0Err.set(e);
                        s0Latch.countDown();
                    })
                );
                assertTrue(s0Latch.await(5, TimeUnit.SECONDS));
                assertNull("Healthy shard 0 must succeed: " + s0Err.get(), s0Err.get());
                assertThat(s0Hits.get().ids()[0], equalTo(100L));

                // Coordinator scatter-gather MUST still fail because allow_partial_results=false
                CountDownLatch coordLatch = new CountDownLatch(1);
                AtomicReference<Exception> coordErr = new AtomicReference<>();
                client.searchKnn(
                    "idx",
                    "v",
                    new float[] { 1.0f },
                    "ext_id",
                    5,
                    "*",
                    DistanceMetric.COSINE,
                    ActionListener.wrap(h -> coordLatch.countDown(), e -> {
                        coordErr.set(e);
                        coordLatch.countDown();
                    })
                );
                assertTrue(coordLatch.await(5, TimeUnit.SECONDS));
                assertNotNull("Coordinator mode must reject partial Sentinel topology when allow_partial_results=false", coordErr.get());
            }
        } finally {
            terminate(exec);
        }
    }

    public void testCoordinatorScatterGatherFailsOverDeadReplicaToMaster() throws Exception {
        // M13: Under REPLICA_PREFERRED, a dead replica fails over to the shard's healthy master seamlessly.
        ExecutorService exec = Executors.newFixedThreadPool(4);
        AtomicReference<RedisEndpoint> masterEp = new AtomicReference<>();
        AtomicReference<RedisEndpoint> deadReplicaEp = new AtomicReference<>();
        try (
            MockRedisServer master = new MockRedisServer(
                args -> MockRedisServer.encodeFtSearchReply("ext_id", new long[] { 888L }, new float[] { 0.1f })
            );
            MockRedisServer deadReplica = new MockRedisServer(args -> MockRedisServer.simpleOk());
            MockRedisServer sentinel = new MockRedisServer(args -> {
                String sub = new String(args.get(1), StandardCharsets.US_ASCII);
                if ("MASTER".equals(sub)) {
                    return MockRedisServer.encodeSentinelMasterReply(
                        new MockRedisServer.SentinelMasterEntry("shard0", masterEp.get(), "master")
                    );
                }
                if ("REPLICAS".equals(sub)) {
                    return MockRedisServer.encodeSentinelReplicasReply(
                        List.of(new MockRedisServer.SentinelReplicaInfo(deadReplicaEp.get(), "slave", "ok"))
                    );
                }
                return MockRedisServer.errorReply("ERR unknown");
            })
        ) {
            deadReplica.setCloseOnAccept(true);
            masterEp.set(new RedisEndpoint("127.0.0.1", master.port()));
            deadReplicaEp.set(new RedisEndpoint("127.0.0.1", deadReplica.port()));
            try (
                AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                    exec,
                    "127.0.0.1",
                    6379,
                    List.of(),
                    null,
                    null,
                    TimeValue.timeValueSeconds(2),
                    4,
                    false,
                    TimeValue.timeValueSeconds(30),
                    false,
                    RedisReadFrom.REPLICA_PREFERRED,
                    true,
                    "shard0",
                    List.of(),
                    List.of("127.0.0.1:" + sentinel.port()),
                    null,
                    null
                )
            ) {
                KnnHitList hits = searchSync(client);
                assertThat(hits.size(), equalTo(1));
                assertThat(hits.ids()[0], equalTo(888L));
            }
        } finally {
            terminate(exec);
        }
    }

    public void testDiscoveryWaitersAreBoundedAndSweptOnDeadline() throws Exception {
        // H12: Blackholed Sentinel + 1 channel * 2 in-flight -> maxDiscoveryWaiters = 32.
        // Submitting 40 concurrent requests must fail overflow with PipelineSaturatedException
        // and the scheduled sweeper must time out expired waiters even before Sentinel unblocks!
        ExecutorService exec = Executors.newFixedThreadPool(4);
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        CountDownLatch releaseBlackhole = new CountDownLatch(1);
        try (
            MockRedisServer blackholeSentinel = new MockRedisServer(args -> {
                try {
                    releaseBlackhole.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                return null;
            });
            AsyncRedisKnnClient client = new AsyncRedisKnnClient(
                exec,
                null,
                sched,
                8,
                null,
                "127.0.0.1",
                6379,
                List.of(),
                null,
                null,
                TimeValue.timeValueMillis(150),
                1,
                1,
                2,
                false,
                TimeValue.timeValueSeconds(30),
                true,
                RedisReadFrom.MASTER,
                true,
                "shard0",
                List.of(),
                List.of("127.0.0.1:" + blackholeSentinel.port()),
                null,
                null
            )
        ) {
            int total = 40;
            CountDownLatch allDone = new CountDownLatch(total);
            AtomicInteger saturatedCount = new AtomicInteger();
            AtomicInteger timeoutCount = new AtomicInteger();
            for (int i = 0; i < total; i++) {
                client.searchKnn(
                    "idx",
                    "v",
                    new float[] { 1.0f },
                    "ext_id",
                    5,
                    "*",
                    DistanceMetric.COSINE,
                    ActionListener.wrap(
                        h -> allDone.countDown(),
                        e -> {
                            if (e instanceof RedisEventLoop.PipelineSaturatedException) {
                                saturatedCount.incrementAndGet();
                            } else if (e instanceof TimeoutException) {
                                timeoutCount.incrementAndGet();
                            }
                            allDone.countDown();
                        }
                    )
                );
            }
            assertTrue("Expected all discovery waiters to terminate promptly via cap + sweeper", allDone.await(5, TimeUnit.SECONDS));
            assertThat(saturatedCount.get(), greaterThanOrEqualTo(1));
            assertThat(timeoutCount.get(), greaterThanOrEqualTo(1));
        } finally {
            releaseBlackhole.countDown();
            terminate(sched);
            terminate(exec);
        }
    }

    public void testSharedDnsSemaphoreCapsConcurrencyAcrossEventLoopsAndResetCallbackRunsOnce() throws Exception {
        // H14 + M14: Two RedisEventLoops sharing a 1-permit DNS semaphore never exceed 1 active DNS lookup!
        ExecutorService exec = Executors.newFixedThreadPool(6);
        Semaphore sharedPermits = new Semaphore(1);
        AtomicInteger activeDns = new AtomicInteger();
        AtomicInteger maxObservedDns = new AtomicInteger();
        CountDownLatch dnsEntered = new CountDownLatch(1);
        CountDownLatch releaseDns = new CountDownLatch(1);

        RedisEventLoop.DnsResolver slowResolver = host -> {
            int cur = activeDns.incrementAndGet();
            maxObservedDns.accumulateAndGet(cur, Math::max);
            dnsEntered.countDown();
            try {
                releaseDns.await(5, TimeUnit.SECONDS);
                return InetAddress.getLoopbackAddress();
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new java.io.IOException("interrupted");
            } finally {
                activeDns.decrementAndGet();
            }
        };

        try (
            MockRedisServer server = new MockRedisServer(args -> MockRedisServer.simpleOk());
            RedisEventLoop loop1 = new RedisEventLoop(exec, null, 1, 4, 4, sharedPermits, slowResolver, r -> RedisEventLoop.AuthCredentials.NONE);
            RedisEventLoop loop2 = new RedisEventLoop(exec, null, 1, 4, 4, sharedPermits, slowResolver, r -> RedisEventLoop.AuthCredentials.NONE)
        ) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
            CountDownLatch l1 = new CountDownLatch(1);
            CountDownLatch l2 = new CountDownLatch(1);
            ByteBuffer ping = Resp2Codec.encodeCommand("PING".getBytes(StandardCharsets.US_ASCII));
            loop1.send(
                new RedisEventLoop.PoolKey(new RedisEndpoint("host-a.example.invalid", server.port()), RedisEventLoop.ConnectionRole.DATA_MASTER),
                ping.duplicate(),
                deadline,
                ActionListener.wrap(r -> l1.countDown(), e -> l1.countDown())
            );
            loop2.send(
                new RedisEventLoop.PoolKey(new RedisEndpoint("host-b.example.invalid", server.port()), RedisEventLoop.ConnectionRole.DATA_MASTER),
                ping.duplicate(),
                deadline,
                ActionListener.wrap(r -> l2.countDown(), e -> l2.countDown())
            );
            assertTrue(dnsEntered.await(5, TimeUnit.SECONDS));
            Thread.sleep(60L);
            assertThat("Shared DNS semaphore must cap concurrency to 1 across event loops", maxObservedDns.get(), lessThanOrEqualTo(1));
            releaseDns.countDown();
            assertTrue(l1.await(5, TimeUnit.SECONDS));
            assertTrue(l2.await(5, TimeUnit.SECONDS));
            assertThat(sharedPermits.availablePermits(), equalTo(1));

            // M14: afterReset callback runs exactly once even when racing with close()
            AtomicInteger resetCallbackCount = new AtomicInteger();
            loop1.resetDataConnections("test-rotate", resetCallbackCount::incrementAndGet);
            assertTrue(loop1.closeAndAwaitStop());
            assertThat(resetCallbackCount.get(), equalTo(1));
        } finally {
            releaseDns.countDown();
            terminate(exec);
        }
    }

    public void testRedisDriverFactoryRejectsUnsupportedSharedSettings() {
        RedisDriverFactory factory = new RedisDriverFactory();
        for (String[] pair : new String[][] {
            { "external_knn.providers.r1.allow_partial_results", "false" },
            { "external_knn.providers.r1.scatter_gather", "true" },
            { "external_knn.providers.r1.http_version", "http2" },
            { "external_knn.providers.r1.connect_timeout", "500ms" },
            { "external_knn.providers.r1.max_concurrent_requests", "16" },
            { "external_knn.providers.r1.auth_header", "Authorization" },
            { "external_knn.providers.r1.auth_scheme", "Bearer" }
        }) {
            expectThrows(
                IllegalArgumentException.class,
                () -> factory.validateProviderSettings("r1", Settings.builder().put(pair[0], pair[1]).build())
            );
        }
        expectThrows(
            IllegalArgumentException.class,
            () -> factory.validateProviderSettings(
                "r1",
                Settings.builder().putList("external_knn.providers.r1.endpoints", List.of("http://127.0.0.1:6379")).build()
            )
        );
        MockSecureSettings caSec = new MockSecureSettings();
        caSec.setString("external_knn.providers.r1.tls.ca_cert", "-----BEGIN CERTIFICATE-----\nMII\n-----END CERTIFICATE-----");
        expectThrows(
            IllegalArgumentException.class,
            () -> factory.validateSecureSettings("r1", Settings.builder().setSecureSettings(caSec).build())
        );
        MockSecureSettings apiKeySec = new MockSecureSettings();
        apiKeySec.setString("external_knn.providers.r1.api_key", "secret");
        expectThrows(
            IllegalArgumentException.class,
            () -> factory.validateSecureSettings("r1", Settings.builder().setSecureSettings(apiKeySec).build())
        );
    }

    private static KnnHitList searchSync(AsyncRedisKnnClient client) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<KnnHitList> res = new AtomicReference<>();
        AtomicReference<Exception> err = new AtomicReference<>();
        client.searchKnn("idx", "v", new float[] { 1.0f }, "ext_id", 5, "*", DistanceMetric.COSINE, ActionListener.wrap(h -> {
            res.set(h);
            latch.countDown();
        }, e -> {
            err.set(e);
            latch.countDown();
        }));
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        if (err.get() != null) {
            throw err.get();
        }
        return res.get();
    }
}
