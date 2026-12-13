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

package org.elasticsearch.plugin.externalknn.driver.milvus;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;
import org.elasticsearch.test.ESTestCase;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;

@ThreadLeakFilters(defaultFilters = true, filters = ForkJoinCommonPoolThreadFilter.class)
public class AsyncMilvusClientTests extends ESTestCase {

    public void testScatterGatherMergePartialAndShardMode() throws Exception {
        ExecutorService exec = Executors.newFixedThreadPool(4);
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        try (
            MockMilvusServer s0 = MockMilvusServer.http(req -> {
                assertThat(req.header("Authorization"), equalTo("Bearer milvus-token"));
                return MockMilvusServer.MockResponse.okJson(
                    MockMilvusServer.searchResponseJson(new long[] { 10L, 20L }, new double[] { 0.90, 0.50 })
                );
            });
            MockMilvusServer s1 = MockMilvusServer.http(
                req -> MockMilvusServer.MockResponse.okJson(
                    MockMilvusServer.searchResponseJson(new long[] { 30L, 10L }, new double[] { 0.96, 0.80 })
                )
            );
            MockMilvusServer s2 = MockMilvusServer.http(
                req -> MockMilvusServer.MockResponse.statusJson(503, "{\"code\":503,\"message\":\"busy\"}")
            );
            SecureString apiKey = new SecureString("milvus-token".toCharArray());
            AsyncMilvusClient client = new AsyncMilvusClient(
                exec,
                null,
                sched,
                List.of(s0.baseUrl(), s1.baseUrl(), s2.baseUrl()),
                MilvusHttpVersion.HTTP2,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                32,
                true,
                true,
                "default",
                100,
                "Eventually",
                true,
                "Authorization",
                "Bearer",
                apiKey,
                null
            )
        ) {
            CompletableFuture<KnnHitList> fut = new CompletableFuture<>();
            client.searchGlobal(
                "bench_milvus",
                "embedding",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                2,
                null,
                DistanceMetric.COSINE,
                MilvusQueryOptions.EMPTY,
                ActionListener.wrap(fut::complete, fut::completeExceptionally)
            );
            KnnHitList hits = fut.get(5, TimeUnit.SECONDS);
            assertThat(hits.size(), equalTo(2));
            assertThat(hits.ids()[0], equalTo(30L));
            assertThat((double) hits.scores()[0], closeTo((1.0 + 0.96) / 2.0, 1e-5));
            assertThat(hits.ids()[1], equalTo(10L));
            assertThat((double) hits.scores()[1], closeTo((1.0 + 0.90) / 2.0, 1e-5));
            assertThat(hits.partialFailureMessage(), notNullValue());
            assertThat(hits.partialFailureMessage(), containsString("1/3"));

            // Shard mode hits ONLY shard 1 with {shard_id} substituted in partition_names
            s0.resetRecorded();
            s1.resetRecorded();
            s2.resetRecorded();
            CompletableFuture<KnnHitList> shardFut = new CompletableFuture<>();
            client.searchShard(
                1,
                "bench_milvus",
                "embedding",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                5,
                null,
                DistanceMetric.COSINE,
                new MilvusQueryOptions(null, 64, null, null, null, List.of("shard_{shard_id}"), null, true),
                ActionListener.wrap(shardFut::complete, shardFut::completeExceptionally)
            );
            KnnHitList shardHits = shardFut.get(5, TimeUnit.SECONDS);
            assertThat(shardHits.size(), equalTo(2));
            assertThat(s0.requestCount(), equalTo(0));
            assertThat(s1.requestCount(), equalTo(1));
            assertThat(s2.requestCount(), equalTo(0));
            assertThat(s1.lastRequest().body(), containsString("\"partitionNames\":[\"shard_1\"]"));
            assertThat(s1.lastRequest().body(), containsString("\"ef\":64"));
        } finally {
            terminateQuietly(exec);
            terminateQuietly(sched);
        }
    }

    public void testClusterRoundRobinFailoverOn503() throws Exception {
        ExecutorService exec = Executors.newFixedThreadPool(2);
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        try (
            MockMilvusServer bad = MockMilvusServer.http(
                req -> MockMilvusServer.MockResponse.statusJson(503, "{\"code\":503,\"message\":\"overloaded\"}")
            );
            MockMilvusServer good = MockMilvusServer.http(
                req -> MockMilvusServer.MockResponse.okJson(
                    MockMilvusServer.searchResponseJson(new long[] { 55L }, new double[] { 0.80 })
                )
            );
            AsyncMilvusClient client = new AsyncMilvusClient(
                exec,
                null,
                sched,
                List.of(bad.baseUrl(), good.baseUrl()),
                MilvusHttpVersion.HTTP2,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                false,
                false,
                null,
                0,
                null,
                true,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            CompletableFuture<KnnHitList> fut = new CompletableFuture<>();
            client.searchGlobal(
                "bench_milvus",
                "embedding",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                5,
                null,
                DistanceMetric.COSINE,
                MilvusQueryOptions.EMPTY,
                ActionListener.wrap(fut::complete, fut::completeExceptionally)
            );
            KnnHitList hits = fut.get(5, TimeUnit.SECONDS);
            assertThat(hits.size(), equalTo(1));
            assertThat(hits.ids()[0], equalTo(55L));
            assertThat(bad.requestCount(), equalTo(1));
            assertThat(good.requestCount(), equalTo(1));
        } finally {
            terminateQuietly(exec);
            terminateQuietly(sched);
        }
    }

    public void testTimeoutAndSaturation() throws Exception {
        ExecutorService exec = Executors.newFixedThreadPool(2);
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        CountDownLatch slowEntered = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        try (
            MockMilvusServer slow = MockMilvusServer.http(req -> {
                slowEntered.countDown();
                try {
                    releaseSlow.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                return MockMilvusServer.MockResponse.okJson(
                    MockMilvusServer.searchResponseJson(new long[] { 1L }, new double[] { 0.5 })
                );
            });
            AsyncMilvusClient client = new AsyncMilvusClient(
                exec,
                null,
                sched,
                List.of(slow.baseUrl()),
                MilvusHttpVersion.HTTP1_1,
                TimeValue.timeValueMillis(250),
                TimeValue.timeValueSeconds(2),
                1,
                false,
                false,
                null,
                0,
                null,
                true,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            CompletableFuture<KnnHitList> f1 = new CompletableFuture<>();
            CompletableFuture<KnnHitList> f2 = new CompletableFuture<>();
            client.searchGlobal(
                "bench_milvus",
                "embedding",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                5,
                null,
                DistanceMetric.COSINE,
                MilvusQueryOptions.EMPTY,
                ActionListener.wrap(f1::complete, f1::completeExceptionally)
            );
            assertTrue("First request must enter server handler before issuing second", slowEntered.await(3, TimeUnit.SECONDS));
            client.searchGlobal(
                "bench_milvus",
                "embedding",
                new float[] { 1.0f, 0.0f },
                "ext_id",
                5,
                null,
                DistanceMetric.COSINE,
                MilvusQueryOptions.EMPTY,
                ActionListener.wrap(f2::complete, f2::completeExceptionally)
            );
            Throwable satErr = expectThrows(Exception.class, () -> f2.get(3, TimeUnit.SECONDS)).getCause();
            assertTrue("Expected MilvusSaturatedException, got " + satErr, satErr instanceof AsyncMilvusClient.MilvusSaturatedException);

            Throwable timeoutErr = expectThrows(Exception.class, () -> f1.get(3, TimeUnit.SECONDS)).getCause();
            assertTrue("Expected TimeoutException, got " + timeoutErr, timeoutErr instanceof TimeoutException);
            assertThat(client.inFlightRequests(), equalTo(0));
        } finally {
            releaseSlow.countDown();
            terminateQuietly(exec);
            terminateQuietly(sched);
        }
    }

    public void testHttpsTlsReloadThreadContextAndTransportRebuild() throws Exception {
        Path tmp = createTempDir("milvus-tls");
        MockMilvusServer.TlsMaterial tls = MockMilvusServer.generateSelfSignedTls(tmp);
        ExecutorService exec = Executors.newFixedThreadPool(4);
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        ThreadContext ctx = new ThreadContext(Settings.EMPTY);

        try (
            MockMilvusServer httpsServer = MockMilvusServer.https(tls.serverSslContext(), req -> {
                String auth = req.header("Authorization");
                if ("Bearer tok-v1".equals(auth)) {
                    return MockMilvusServer.MockResponse.okJson(MockMilvusServer.searchResponseJson(new long[] { 11L }, new double[] { 0.8 }));
                }
                if ("Bearer tok-v2".equals(auth)) {
                    return MockMilvusServer.MockResponse.okJson(MockMilvusServer.searchResponseJson(new long[] { 22L }, new double[] { 0.9 }));
                }
                return MockMilvusServer.MockResponse.statusJson(401, "{\"code\":401,\"message\":\"unauthorized\"}");
            });
            SecureString tok1 = new SecureString("tok-v1".toCharArray());
            SecureString caCert = new SecureString(tls.caCertPem().toCharArray());
            AsyncMilvusClient client = new AsyncMilvusClient(
                exec,
                ctx,
                sched,
                List.of(httpsServer.baseUrl()),
                MilvusHttpVersion.HTTP2,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                false,
                false,
                null,
                0,
                null,
                true,
                "Authorization",
                "Bearer",
                tok1,
                caCert
            )
        ) {
            AtomicReference<String> cbTrace = new AtomicReference<>();
            CompletableFuture<KnnHitList> f1 = new CompletableFuture<>();
            try (ThreadContext.StoredContext ignored = ctx.stashContext()) {
                ctx.putHeader("x-trace", "milvus-tenant-9");
                client.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, new ActionListener<>() {
                    @Override
                    public void onResponse(KnnHitList hits) {
                        cbTrace.set(ctx.getHeader("x-trace"));
                        f1.complete(hits);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        f1.completeExceptionally(e);
                    }
                });
            }
            assertThat(f1.get(5, TimeUnit.SECONDS).ids()[0], equalTo(11L));
            assertThat(cbTrace.get(), equalTo("milvus-tenant-9"));

            try (SecureString tok2 = new SecureString("tok-v2".toCharArray())) {
                client.reloadCredentials(tok2, caCert);
            }
            client.updateSettings(
                List.of(httpsServer.baseUrl()),
                MilvusHttpVersion.HTTP1_1,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueMillis(1500),
                16,
                false,
                false,
                null,
                0,
                null,
                true,
                "Authorization",
                "Bearer"
            );
            CompletableFuture<KnnHitList> f2 = new CompletableFuture<>();
            client.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, ActionListener.wrap(f2::complete, f2::completeExceptionally));
            assertThat(f2.get(5, TimeUnit.SECONDS).ids()[0], equalTo(22L));
            assertThat(client.inFlightRequests(), equalTo(0));
        } finally {
            terminateQuietly(exec);
            terminateQuietly(sched);
        }
    }

    public void testOversized2xxLarge400NonRetryStrictPartialAndMidBodyStall() throws Exception {
        ExecutorService exec = Executors.newFixedThreadPool(4);
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        String large400 = "{\"code\":400,\"message\":\"" + "z".repeat(8192) + "\"}";
        String giant200 = "{\"code\":0,\"data\":[\"" + "b".repeat(MilvusCodec.MAX_RESPONSE_BYTES + 1024) + "\"]}";
        CountDownLatch releaseStall = new CountDownLatch(1);

        try (
            MockMilvusServer bad400 = MockMilvusServer.http(req -> MockMilvusServer.MockResponse.statusJson(400, large400));
            MockMilvusServer giant = MockMilvusServer.http(req -> MockMilvusServer.MockResponse.okJson(giant200));
            MockMilvusServer backup = MockMilvusServer.http(
                req -> MockMilvusServer.MockResponse.okJson(MockMilvusServer.searchResponseJson(new long[] { 1L }, new double[] { 0.5 }))
            );
            ServerSocket stallSock = new ServerSocket()
        ) {
            // H1: >4 KiB 400 must fail as non-retryable MilvusProtocolException without retrying backup
            try (
                AsyncMilvusClient c400 = new AsyncMilvusClient(
                    exec,
                    null,
                    sched,
                    List.of(bad400.baseUrl(), backup.baseUrl()),
                    MilvusHttpVersion.HTTP1_1,
                    TimeValue.timeValueSeconds(3),
                    TimeValue.timeValueSeconds(2),
                    16,
                    false,
                    false,
                    null,
                    0,
                    null,
                    true,
                    "Authorization",
                    "Bearer",
                    null,
                    null
                )
            ) {
                CompletableFuture<KnnHitList> f = new CompletableFuture<>();
                c400.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, ActionListener.wrap(f::complete, f::completeExceptionally));
                ExecutionException ex = expectThrows(ExecutionException.class, () -> f.get(5, TimeUnit.SECONDS));
                assertThat(ex.getCause(), instanceOf(MilvusProtocolException.class));
                assertThat(((MilvusProtocolException) ex.getCause()).httpStatus(), equalTo(400));
                assertThat(backup.requestCount(), equalTo(0));
            }

            // H1: >16 MiB 200 must fail as non-retryable MilvusProtocolException without retrying backup
            try (
                AsyncMilvusClient cGiant = new AsyncMilvusClient(
                    exec,
                    null,
                    sched,
                    List.of(giant.baseUrl(), backup.baseUrl()),
                    MilvusHttpVersion.HTTP1_1,
                    TimeValue.timeValueSeconds(5),
                    TimeValue.timeValueSeconds(2),
                    16,
                    false,
                    false,
                    null,
                    0,
                    null,
                    true,
                    "Authorization",
                    "Bearer",
                    null,
                    null
                )
            ) {
                CompletableFuture<KnnHitList> f = new CompletableFuture<>();
                cGiant.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, ActionListener.wrap(f::complete, f::completeExceptionally));
                ExecutionException ex = expectThrows(ExecutionException.class, () -> f.get(5, TimeUnit.SECONDS));
                assertThat(ex.getCause(), instanceOf(MilvusProtocolException.class));
                assertThat(backup.requestCount(), equalTo(0));
            }

            // allow_partial_results=false fails scatter-gather
            try (
                AsyncMilvusClient strict = new AsyncMilvusClient(
                    exec,
                    null,
                    sched,
                    List.of(backup.baseUrl(), bad400.baseUrl()),
                    MilvusHttpVersion.HTTP1_1,
                    TimeValue.timeValueSeconds(3),
                    TimeValue.timeValueSeconds(2),
                    16,
                    true,
                    false,
                    null,
                    0,
                    null,
                    true,
                    "Authorization",
                    "Bearer",
                    null,
                    null
                )
            ) {
                CompletableFuture<KnnHitList> f = new CompletableFuture<>();
                strict.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, ActionListener.wrap(f::complete, f::completeExceptionally));
                ExecutionException ex = expectThrows(ExecutionException.class, () -> f.get(5, TimeUnit.SECONDS));
                assertThat(ex.getCause(), instanceOf(MilvusProtocolException.class));
                assertThat(strict.inFlightRequests(), equalTo(0));
            }

            // Mid-body stall times out cleanly without leaking in-flight permit
            stallSock.bind(new InetSocketAddress("127.0.0.1", 0));
            Thread stallThread = new Thread(() -> {
                try (Socket s = stallSock.accept()) {
                    s.getInputStream().read(new byte[1024]);
                    OutputStream out = s.getOutputStream();
                    out.write(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 4000\r\n\r\n{\"code\":0,\"data\":["
                            .getBytes(StandardCharsets.US_ASCII)
                    );
                    out.flush();
                    releaseStall.await(5, TimeUnit.SECONDS);
                } catch (Exception ignored) {}
            }, "milvus-midbody-stall");
            stallThread.setDaemon(true);
            stallThread.start();
            try (
                AsyncMilvusClient stallClient = new AsyncMilvusClient(
                    exec,
                    null,
                    sched,
                    List.of("http://127.0.0.1:" + stallSock.getLocalPort()),
                    MilvusHttpVersion.HTTP1_1,
                    TimeValue.timeValueMillis(200),
                    TimeValue.timeValueSeconds(2),
                    8,
                    false,
                    false,
                    null,
                    0,
                    null,
                    true,
                    "Authorization",
                    "Bearer",
                    null,
                    null
                )
            ) {
                CompletableFuture<KnnHitList> f = new CompletableFuture<>();
                stallClient.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, ActionListener.wrap(f::complete, f::completeExceptionally));
                ExecutionException ex = expectThrows(ExecutionException.class, () -> f.get(5, TimeUnit.SECONDS));
                assertThat(ex.getCause(), instanceOf(TimeoutException.class));
                assertThat(stallClient.inFlightRequests(), equalTo(0));
            } finally {
                releaseStall.countDown();
                stallThread.join(2000);
            }
        } finally {
            releaseStall.countDown();
            terminateQuietly(exec);
            terminateQuietly(sched);
        }
    }

    public void testCloseDuringInFlightFailFastScatterRejectedSchedulerNullSchedulerAndHttpsCaRotation() throws Exception {
        ExecutorService exec = Executors.newFixedThreadPool(4);
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        CountDownLatch releaseSlow = new CountDownLatch(1);
        CountDownLatch releaseSibling = new CountDownLatch(1);
        CountDownLatch releaseNullSchedStall = new CountDownLatch(1);
        try {
            // 1. H2/H10: close() during in-flight request + post-close ClientClosedException
            CountDownLatch slowEntered = new CountDownLatch(1);
            try (
                MockMilvusServer slow = MockMilvusServer.http(req -> {
                    slowEntered.countDown();
                    try {
                        releaseSlow.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    }
                    return MockMilvusServer.MockResponse.okJson(MockMilvusServer.searchResponseJson(new long[] { 1L }, new double[] { 0.5 }));
                })
            ) {
                AsyncMilvusClient client = new AsyncMilvusClient(
                    exec,
                    null,
                    sched,
                    List.of(slow.baseUrl()),
                    MilvusHttpVersion.HTTP1_1,
                    TimeValue.timeValueSeconds(5),
                    TimeValue.timeValueSeconds(2),
                    8,
                    false,
                    false,
                    null,
                    0,
                    null,
                    true,
                    "Authorization",
                    "Bearer",
                    null,
                    null
                );
                CompletableFuture<KnnHitList> inflight = new CompletableFuture<>();
                client.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, ActionListener.wrap(inflight::complete, inflight::completeExceptionally));
                assertTrue(slowEntered.await(3, TimeUnit.SECONDS));

                client.close();
                releaseSlow.countDown();
                expectThrows(ExecutionException.class, () -> inflight.get(5, TimeUnit.SECONDS));
                assertThat(client.inFlightRequests(), equalTo(0));

                CompletableFuture<KnnHitList> afterClose = new CompletableFuture<>();
                client.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, ActionListener.wrap(afterClose::complete, afterClose::completeExceptionally));
                ExecutionException closedEx = expectThrows(ExecutionException.class, () -> afterClose.get(3, TimeUnit.SECONDS));
                assertThat(closedEx.getCause(), instanceOf(ClientClosedException.class));
                assertThat(client.inFlightRequests(), equalTo(0));
            }

            // 2. M8: scatter-gather allow_partial_results=false fails fast and cancels stalled sibling
            try (
                MockMilvusServer stalled = MockMilvusServer.http(req -> {
                    try {
                        releaseSibling.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    }
                    return MockMilvusServer.MockResponse.okJson(MockMilvusServer.searchResponseJson(new long[] { 1L }, new double[] { 0.5 }));
                });
                MockMilvusServer fast400 = MockMilvusServer.http(req -> MockMilvusServer.MockResponse.statusJson(400, "{\"code\":400,\"message\":\"bad\"}"));
                AsyncMilvusClient failFast = new AsyncMilvusClient(
                    exec,
                    null,
                    sched,
                    List.of(stalled.baseUrl(), fast400.baseUrl()),
                    MilvusHttpVersion.HTTP1_1,
                    TimeValue.timeValueSeconds(10),
                    TimeValue.timeValueSeconds(2),
                    8,
                    true,
                    false,
                    null,
                    0,
                    null,
                    true,
                    "Authorization",
                    "Bearer",
                    null,
                    null
                )
            ) {
                long startNanos = System.nanoTime();
                CompletableFuture<KnnHitList> f = new CompletableFuture<>();
                failFast.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, ActionListener.wrap(f::complete, f::completeExceptionally));
                ExecutionException ex = expectThrows(ExecutionException.class, () -> f.get(3, TimeUnit.SECONDS));
                assertThat(ex.getCause(), instanceOf(MilvusProtocolException.class));
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                assertTrue("Expected fail-fast cancellation well below 10s timeout, took " + elapsedMs + "ms", elapsedMs < 3000L);
                releaseSibling.countDown();
                assertThat(failFast.inFlightRequests(), equalTo(0));
            }

            // 3. M15/L6: rejected deadline scheduler fails non-retryably without backup failover
            ScheduledExecutorService deadSched = Executors.newSingleThreadScheduledExecutor();
            deadSched.shutdownNow();
            assertTrue(deadSched.awaitTermination(5, TimeUnit.SECONDS));
            try (
                MockMilvusServer s0 = MockMilvusServer.http(req -> MockMilvusServer.MockResponse.okJson(MockMilvusServer.searchResponseJson(new long[] { 1L }, new double[] { 0.5 })));
                MockMilvusServer s1 = MockMilvusServer.http(req -> MockMilvusServer.MockResponse.okJson(MockMilvusServer.searchResponseJson(new long[] { 2L }, new double[] { 0.5 })));
                AsyncMilvusClient deadClient = new AsyncMilvusClient(
                    exec,
                    null,
                    deadSched,
                    List.of(s0.baseUrl(), s1.baseUrl()),
                    MilvusHttpVersion.HTTP1_1,
                    TimeValue.timeValueSeconds(2),
                    TimeValue.timeValueSeconds(2),
                    8,
                    false,
                    false,
                    null,
                    0,
                    null,
                    true,
                    "Authorization",
                    "Bearer",
                    null,
                    null
                )
            ) {
                CompletableFuture<KnnHitList> f = new CompletableFuture<>();
                deadClient.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, ActionListener.wrap(f::complete, f::completeExceptionally));
                ExecutionException ex = expectThrows(ExecutionException.class, () -> f.get(3, TimeUnit.SECONDS));
                assertThat(ex.getCause(), instanceOf(RejectedExecutionException.class));
                assertThat(s1.requestCount(), equalTo(0));
                assertThat(deadClient.inFlightRequests(), equalTo(0));
            }

            // 4. M11: null scheduler still times out mid-body stalls cleanly via delayedExecutor fallback
            try (ServerSocket rawServer = new ServerSocket()) {
                rawServer.bind(new InetSocketAddress("127.0.0.1", 0));
                Thread stallThread = new Thread(() -> {
                    try (Socket sock = rawServer.accept()) {
                        sock.getInputStream().read(new byte[1024]);
                        OutputStream out = sock.getOutputStream();
                        out.write(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 4000\r\n\r\n{\"code\":0,\"data\":["
                                .getBytes(StandardCharsets.US_ASCII)
                        );
                        out.flush();
                        releaseNullSchedStall.await(5, TimeUnit.SECONDS);
                    } catch (Exception ignored) {}
                }, "milvus-null-sched-stall");
                stallThread.setDaemon(true);
                stallThread.start();
                try (
                    AsyncMilvusClient nullSchedClient = new AsyncMilvusClient(
                        exec,
                        null,
                        null,
                        List.of("http://127.0.0.1:" + rawServer.getLocalPort()),
                        MilvusHttpVersion.HTTP1_1,
                        TimeValue.timeValueMillis(250),
                        TimeValue.timeValueSeconds(2),
                        8,
                        false,
                        false,
                        null,
                        0,
                        null,
                        true,
                        "Authorization",
                        "Bearer",
                        null,
                        null
                    )
                ) {
                    CompletableFuture<KnnHitList> f = new CompletableFuture<>();
                    nullSchedClient.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, ActionListener.wrap(f::complete, f::completeExceptionally));
                    ExecutionException ex = expectThrows(ExecutionException.class, () -> f.get(5, TimeUnit.SECONDS));
                    assertThat(ex.getCause(), instanceOf(TimeoutException.class));
                    assertThat(nullSchedClient.inFlightRequests(), equalTo(0));
                } finally {
                    releaseNullSchedStall.countDown();
                    stallThread.join(2000);
                }
            }

            // 5. H10: live HTTPS CA1 -> CA2 certificate rotation
            MockMilvusServer.TlsMaterial tls1 = MockMilvusServer.generateSelfSignedTls(createTempDir("milvus-ca1"));
            MockMilvusServer.TlsMaterial tls2 = MockMilvusServer.generateSelfSignedTls(createTempDir("milvus-ca2"));
            try (
                MockMilvusServer srv1 = MockMilvusServer.https(
                    tls1.serverSslContext(),
                    req -> MockMilvusServer.MockResponse.okJson(MockMilvusServer.searchResponseJson(new long[] { 111L }, new double[] { 0.8 }))
                );
                MockMilvusServer srv2 = MockMilvusServer.https(
                    tls2.serverSslContext(),
                    req -> MockMilvusServer.MockResponse.okJson(MockMilvusServer.searchResponseJson(new long[] { 222L }, new double[] { 0.9 }))
                );
                SecureString ca1 = new SecureString(tls1.caCertPem().toCharArray());
                SecureString ca2 = new SecureString(tls2.caCertPem().toCharArray());
                AsyncMilvusClient tlsClient = new AsyncMilvusClient(
                    exec,
                    null,
                    sched,
                    List.of(srv1.baseUrl()),
                    MilvusHttpVersion.HTTP1_1,
                    TimeValue.timeValueSeconds(3),
                    TimeValue.timeValueSeconds(2),
                    8,
                    false,
                    false,
                    null,
                    0,
                    null,
                    true,
                    "Authorization",
                    "Bearer",
                    null,
                    ca1
                )
            ) {
                CompletableFuture<KnnHitList> f1 = new CompletableFuture<>();
                tlsClient.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, ActionListener.wrap(f1::complete, f1::completeExceptionally));
                assertThat(f1.get(5, TimeUnit.SECONDS).ids()[0], equalTo(111L));

                tlsClient.updateSettings(
                    List.of(srv2.baseUrl()),
                    MilvusHttpVersion.HTTP1_1,
                    TimeValue.timeValueSeconds(3),
                    TimeValue.timeValueSeconds(2),
                    8,
                    false,
                    false,
                    null,
                    0,
                    null,
                    true,
                    "Authorization",
                    "Bearer"
                );
                CompletableFuture<KnnHitList> failCa1 = new CompletableFuture<>();
                tlsClient.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, ActionListener.wrap(failCa1::complete, failCa1::completeExceptionally));
                expectThrows(ExecutionException.class, () -> failCa1.get(5, TimeUnit.SECONDS));

                tlsClient.reloadCredentials(null, ca2);
                CompletableFuture<KnnHitList> okCa2 = new CompletableFuture<>();
                tlsClient.searchGlobal("c", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, MilvusQueryOptions.EMPTY, ActionListener.wrap(okCa2::complete, okCa2::completeExceptionally));
                assertThat(okCa2.get(5, TimeUnit.SECONDS).ids()[0], equalTo(222L));
                assertThat(tlsClient.inFlightRequests(), equalTo(0));
            }
        } finally {
            releaseSlow.countDown();
            releaseSibling.countDown();
            releaseNullSchedStall.countDown();
            terminateQuietly(exec);
            terminateQuietly(sched);
        }
    }

    private static void terminateQuietly(ExecutorService service) {
        service.shutdownNow();
        try {
            service.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }
}
