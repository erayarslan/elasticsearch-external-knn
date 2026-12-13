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

package org.elasticsearch.plugin.externalknn.driver.qdrant;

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
public class AsyncQdrantClientTests extends ESTestCase {

    private ExecutorService executor;
    private ScheduledExecutorService scheduler;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        executor = Executors.newFixedThreadPool(4);
        scheduler = Executors.newSingleThreadScheduledExecutor();
    }

    @Override
    public void tearDown() throws Exception {
        scheduler.shutdownNow();
        executor.shutdownNow();
        scheduler.awaitTermination(5, TimeUnit.SECONDS);
        executor.awaitTermination(5, TimeUnit.SECONDS);
        super.tearDown();
    }

    public void testApiKeyAuthReloadAndPlaintextHttp2AvoidsH2cUpgrade() throws Exception {
        try (
            MockQdrantServer qdrant = MockQdrantServer.http(req -> {
                String key = req.header("api-key");
                if ("secret-v1".equals(key)) {
                    return MockQdrantServer.MockResponse.okJson(
                        MockQdrantServer.queryResponseJson(new long[] { 10L, 20L }, new double[] { 0.90d, 0.60d })
                    );
                }
                if ("secret-v2".equals(key)) {
                    return MockQdrantServer.MockResponse.okJson(
                        MockQdrantServer.queryResponseJson(new long[] { 30L }, new double[] { 0.96d })
                    );
                }
                return MockQdrantServer.MockResponse.statusJson(401, "{\"status\":{\"error\":\"unauthorized\"}}");
            });
            SecureString initialKey = new SecureString("secret-v1".toCharArray());
            AsyncQdrantClient client = new AsyncQdrantClient(
                executor,
                null,
                scheduler,
                List.of(qdrant.baseUrl()),
                QdrantHttpVersion.HTTP_2,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                false,
                true,
                100,
                false,
                false,
                true,
                null,
                "api-key",
                "",
                initialKey,
                null
            )
        ) {
            KnnHitList first = searchGlobalSync(client, "products", "embedding", new float[] { 1f, 0f }, 5, null, QdrantQueryOptions.EMPTY);
            assertThat(first.size(), equalTo(2));
            assertThat(first.ids()[0], equalTo(10L));
            assertThat((double) first.scores()[0], closeTo(0.95d, 1e-5)); // (1 + 0.90)/2
            assertNull("Plaintext http:// POST must not send Upgrade: h2c", qdrant.lastRequest().header("Upgrade"));
            assertNull("Plaintext http:// POST must not send HTTP2-Settings", qdrant.lastRequest().header("HTTP2-Settings"));

            try (SecureString rotatedKey = new SecureString("secret-v2".toCharArray())) {
                client.reloadCredentials(rotatedKey, null);
            }
            KnnHitList second = searchGlobalSync(client, "products", "embedding", new float[] { 1f, 0f }, 5, null, QdrantQueryOptions.EMPTY);
            assertThat(second.size(), equalTo(1));
            assertThat(second.ids()[0], equalTo(30L));
            assertThat(client.inFlightRequests(), equalTo(0));
        }
    }

    public void testScatterGatherMergePartialResultsAndShardRouting() throws Exception {
        try (
            MockQdrantServer s0 = MockQdrantServer.http(
                req -> MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[] { 100L }, new double[] { 0.80d }))
            );
            MockQdrantServer s1 = MockQdrantServer.http(
                req -> MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[] { 200L }, new double[] { 0.96d }))
            );
            MockQdrantServer s2 = MockQdrantServer.http(
                req -> MockQdrantServer.MockResponse.statusJson(503, "{\"status\":{\"error\":\"node busy\"}}")
            );
            AsyncQdrantClient client = new AsyncQdrantClient(
                executor,
                null,
                scheduler,
                List.of(s0.baseUrl(), s1.baseUrl(), s2.baseUrl()),
                QdrantHttpVersion.HTTP_2,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                32,
                true, // scatter_gather enabled
                true, // allow_partial_results enabled
                100,
                false,
                false,
                true,
                null,
                "api-key",
                "",
                null,
                null
            )
        ) {
            KnnHitList merged = searchGlobalSync(client, "bench", "embedding", new float[] { 1f, 0f }, 5, null, QdrantQueryOptions.EMPTY);
            assertThat(merged.size(), equalTo(2));
            assertThat(merged.ids()[0], equalTo(200L)); // score (1+0.96)/2 = 0.98
            assertThat(merged.ids()[1], equalTo(100L)); // score (1+0.80)/2 = 0.90
            assertThat(merged.partialFailureMessage(), notNullValue());
            assertThat(merged.partialFailureMessage(), containsString("1/3"));

            // Shard mode targets ONLY deterministic endpoints[shardId % 3] and resolves {shard_id} in shard_key
            s0.resetRecorded();
            s1.resetRecorded();
            s2.resetRecorded();
            QdrantQueryOptions shardOpts = new QdrantQueryOptions(null, null, null, null, "sk_{shard_id}", null, null, null);
            KnnHitList shard1Hits = searchShardSync(client, 1, "bench", "embedding", new float[] { 1f, 0f }, 5, null, shardOpts);
            assertThat(shard1Hits.size(), equalTo(1));
            assertThat(shard1Hits.ids()[0], equalTo(200L));
            assertThat(s0.requestCount(), equalTo(0));
            assertThat(s1.requestCount(), equalTo(1));
            assertThat(s2.requestCount(), equalTo(0));
            assertThat(s1.lastRequest().body(), containsString("\"shard_key\":\"sk_1\""));
            assertThat(client.inFlightRequests(), equalTo(0));
        }
    }

    public void testMidBodyStallTimesOutWithoutLeakingPermit() throws Exception {
        CountDownLatch releaseSocket = new CountDownLatch(1);
        ExecutorService tinyPool = Executors.newFixedThreadPool(2);
        try (ServerSocket rawServer = new ServerSocket()) {
            rawServer.bind(new InetSocketAddress("127.0.0.1", 0));
            int port = rawServer.getLocalPort();
            Thread acceptThread = new Thread(() -> {
                try (Socket sock = rawServer.accept()) {
                    sock.getInputStream().read(new byte[1024]);
                    OutputStream out = sock.getOutputStream();
                    out.write(
                        ("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 5000\r\n\r\n{\"result\":{")
                            .getBytes(StandardCharsets.US_ASCII)
                    );
                    out.flush();
                    releaseSocket.await(5, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    // closed by test
                }
            }, "qdrant-midbody-stall-test");
            acceptThread.setDaemon(true);
            acceptThread.start();

            try (
                AsyncQdrantClient client = new AsyncQdrantClient(
                    tinyPool,
                    null,
                    scheduler,
                    List.of("http://127.0.0.1:" + port),
                    QdrantHttpVersion.HTTP_1_1,
                    TimeValue.timeValueMillis(250),
                    TimeValue.timeValueSeconds(2),
                    16,
                    false,
                    false,
                    0,
                    false,
                    false,
                    true,
                    null,
                    "api-key",
                    "",
                    null,
                    null
                )
            ) {
                ExecutionException ex = expectThrows(
                    ExecutionException.class,
                    () -> searchGlobalSync(client, "products", "embedding", new float[] { 1f }, 5, null, QdrantQueryOptions.EMPTY)
                );
                assertThat(ex.getCause(), instanceOf(TimeoutException.class));
                assertThat(client.inFlightRequests(), equalTo(0));
            } finally {
                releaseSocket.countDown();
                acceptThread.join(2000);
            }
        } finally {
            tinyPool.shutdownNow();
            tinyPool.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    public void testHttpsCustomCaCertAndLiveReloadAndThreadContextIsolation() throws Exception {
        Path tmp = createTempDir("qdrant-tls");
        MockQdrantServer.TlsMaterial tls = MockQdrantServer.generateSelfSignedTls(tmp);
        ThreadContext ctx = new ThreadContext(Settings.EMPTY);

        try (
            MockQdrantServer httpsServer = MockQdrantServer.https(
                tls.serverSslContext(),
                req -> MockQdrantServer.MockResponse.okJson(
                    MockQdrantServer.queryResponseJson(new long[] { 77L }, new double[] { 0.80d })
                )
            );
            SecureString caCert = new SecureString(tls.caCertPem().toCharArray());
            AsyncQdrantClient client = new AsyncQdrantClient(
                executor,
                ctx,
                scheduler,
                List.of(httpsServer.baseUrl()),
                QdrantHttpVersion.HTTP_2,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                false,
                false,
                0,
                false,
                false,
                true,
                null,
                "api-key",
                "",
                null,
                caCert
            )
        ) {
            AtomicReference<String> callbackHeader = new AtomicReference<>();
            CompletableFuture<KnnHitList> future = new CompletableFuture<>();
            try (ThreadContext.StoredContext ignored = ctx.stashContext()) {
                ctx.putHeader("x-user-trace", "qdrant-tenant-42");
                client.searchGlobal("products", "embedding", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, QdrantQueryOptions.EMPTY, new ActionListener<>() {
                    @Override
                    public void onResponse(KnnHitList hits) {
                        callbackHeader.set(ctx.getHeader("x-user-trace"));
                        future.complete(hits);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        future.completeExceptionally(e);
                    }
                });
            }
            KnnHitList hits = future.get(5, TimeUnit.SECONDS);
            assertThat(hits.ids()[0], equalTo(77L));
            assertThat(callbackHeader.get(), equalTo("qdrant-tenant-42"));

            // Live transport rebuild via updateSettings must succeed cleanly with zero "closed" errors
            client.updateSettings(
                List.of(httpsServer.baseUrl()),
                QdrantHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueMillis(1500),
                16,
                false,
                false,
                0,
                false,
                false,
                true,
                null,
                "api-key",
                ""
            );
            KnnHitList afterUpdate = searchGlobalSync(client, "products", "embedding", new float[] { 1f }, 5, null, QdrantQueryOptions.EMPTY);
            assertThat(afterUpdate.ids()[0], equalTo(77L));
            assertThat(client.inFlightRequests(), equalTo(0));
        }
    }

    public void testLargeErrorBodyAndOversized2xxAreNonRetryableProtocolErrorsAndStrictPartialFails() throws Exception {
        String large400Body = "{\"status\":{\"error\":\"" + "x".repeat(8192) + "\"}}";
        byte[] oversized2xx = ("{\"status\":\"ok\",\"result\":{\"points\":[\"" + "a".repeat(QdrantCodec.MAX_RESPONSE_BYTES + 1024) + "\"]}}")
            .getBytes(StandardCharsets.UTF_8);

        try (
            MockQdrantServer bad400 = MockQdrantServer.http(
                req -> MockQdrantServer.MockResponse.statusJson(400, large400Body)
            );
            MockQdrantServer backup = MockQdrantServer.http(
                req -> MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[] { 1L }, new double[] { 0.5d }))
            );
            MockQdrantServer giant200 = MockQdrantServer.http(
                req -> new MockQdrantServer.MockResponse(200, oversized2xx, java.util.Map.of("Content-Type", "application/json"))
            )
        ) {
            // H1: >4 KiB HTTP 400 error must surface as non-retryable QdrantProtocolException (never retry onto backup!)
            try (
                AsyncQdrantClient client400 = new AsyncQdrantClient(
                    executor,
                    null,
                    scheduler,
                    List.of(bad400.baseUrl(), backup.baseUrl()),
                    QdrantHttpVersion.HTTP_1_1,
                    TimeValue.timeValueSeconds(3),
                    TimeValue.timeValueSeconds(2),
                    16,
                    false,
                    false,
                    0,
                    false,
                    false,
                    true,
                    null,
                    "api-key",
                    "",
                    null,
                    null
                )
            ) {
                ExecutionException ex = expectThrows(
                    ExecutionException.class,
                    () -> searchGlobalSync(client400, "p", "v", new float[] { 1f }, 5, null, QdrantQueryOptions.EMPTY)
                );
                assertThat(ex.getCause(), instanceOf(QdrantProtocolException.class));
                QdrantProtocolException qpe = (QdrantProtocolException) ex.getCause();
                assertThat(qpe.httpStatus(), equalTo(400));
                assertFalse(qpe.retryable());
                assertThat("400 error must NOT fail over to backup", backup.requestCount(), equalTo(0));
            }

            // H1: >16 MiB 200 response must fail as non-retryable QdrantProtocolException without retrying backup
            backup.resetRecorded();
            try (
                AsyncQdrantClient clientGiant = new AsyncQdrantClient(
                    executor,
                    null,
                    scheduler,
                    List.of(giant200.baseUrl(), backup.baseUrl()),
                    QdrantHttpVersion.HTTP_1_1,
                    TimeValue.timeValueSeconds(5),
                    TimeValue.timeValueSeconds(2),
                    16,
                    false,
                    false,
                    0,
                    false,
                    false,
                    true,
                    null,
                    "api-key",
                    "",
                    null,
                    null
                )
            ) {
                ExecutionException ex = expectThrows(
                    ExecutionException.class,
                    () -> searchGlobalSync(clientGiant, "p", "v", new float[] { 1f }, 5, null, QdrantQueryOptions.EMPTY)
                );
                assertThat(ex.getCause(), instanceOf(QdrantProtocolException.class));
                assertThat("Oversized 2xx must NOT fail over to backup", backup.requestCount(), equalTo(0));
            }

            // Scatter-gather with allow_partial_results=false fails when 1 shard returns 400
            try (
                AsyncQdrantClient strictScatter = new AsyncQdrantClient(
                    executor,
                    null,
                    scheduler,
                    List.of(backup.baseUrl(), bad400.baseUrl()),
                    QdrantHttpVersion.HTTP_1_1,
                    TimeValue.timeValueSeconds(3),
                    TimeValue.timeValueSeconds(2),
                    16,
                    true,
                    false,
                    0,
                    false,
                    false,
                    true,
                    null,
                    "api-key",
                    "",
                    null,
                    null
                )
            ) {
                ExecutionException ex = expectThrows(
                    ExecutionException.class,
                    () -> searchGlobalSync(strictScatter, "p", "v", new float[] { 1f }, 5, null, QdrantQueryOptions.EMPTY)
                );
                assertThat(ex.getCause(), instanceOf(QdrantProtocolException.class));
                assertThat(strictScatter.inFlightRequests(), equalTo(0));
            }
        }
    }

    public void testSaturationAnd503Failover() throws Exception {
        CountDownLatch releaseSlow = new CountDownLatch(1);
        try (
            MockQdrantServer slow = MockQdrantServer.http(req -> {
                try {
                    releaseSlow.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                return MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[] { 1L }, new double[] { 0.5d }));
            });
            MockQdrantServer bad503 = MockQdrantServer.http(req -> MockQdrantServer.MockResponse.statusJson(503, "{\"status\":{\"error\":\"busy\"}}"));
            MockQdrantServer good = MockQdrantServer.http(
                req -> MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[] { 42L }, new double[] { 0.9d }))
            )
        ) {
            try (
                AsyncQdrantClient satClient = new AsyncQdrantClient(
                    executor,
                    null,
                    scheduler,
                    List.of(slow.baseUrl()),
                    QdrantHttpVersion.HTTP_1_1,
                    TimeValue.timeValueSeconds(2),
                    TimeValue.timeValueSeconds(2),
                    1,
                    false,
                    false,
                    0,
                    false,
                    false,
                    true,
                    null,
                    "api-key",
                    "",
                    null,
                    null
                )
            ) {
                CompletableFuture<KnnHitList> f1 = new CompletableFuture<>();
                CompletableFuture<KnnHitList> f2 = new CompletableFuture<>();
                satClient.searchGlobal("p", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, QdrantQueryOptions.EMPTY, futureListener(f1));
                satClient.searchGlobal("p", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, QdrantQueryOptions.EMPTY, futureListener(f2));
                ExecutionException satEx = expectThrows(ExecutionException.class, () -> f2.get(3, TimeUnit.SECONDS));
                assertThat(satEx.getCause(), instanceOf(AsyncQdrantClient.QdrantSaturatedException.class));
                releaseSlow.countDown();
                assertThat(f1.get(5, TimeUnit.SECONDS).ids()[0], equalTo(1L));
                assertThat(satClient.inFlightRequests(), equalTo(0));
            }

            try (
                AsyncQdrantClient failoverClient = new AsyncQdrantClient(
                    executor,
                    null,
                    scheduler,
                    List.of(bad503.baseUrl(), good.baseUrl()),
                    QdrantHttpVersion.HTTP_1_1,
                    TimeValue.timeValueSeconds(2),
                    TimeValue.timeValueSeconds(2),
                    8,
                    false,
                    false,
                    0,
                    false,
                    false,
                    true,
                    null,
                    "api-key",
                    "",
                    null,
                    null
                )
            ) {
                KnnHitList hits = searchGlobalSync(failoverClient, "p", "v", new float[] { 1f }, 5, null, QdrantQueryOptions.EMPTY);
                assertThat(hits.ids()[0], equalTo(42L));
                assertThat(bad503.requestCount(), equalTo(1));
                assertThat(good.requestCount(), equalTo(1));
            }
        } finally {
            releaseSlow.countDown();
        }
    }

    public void testCloseDuringInFlightFailFastScatterRejectedSchedulerNullSchedulerAndHttpsCaRotation() throws Exception {
        // 1. H2/H10: close() while request is in flight + post-close ClientClosedException, zero leaked permits
        CountDownLatch slowEntered = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        try (
            MockQdrantServer slow = MockQdrantServer.http(req -> {
                slowEntered.countDown();
                try {
                    releaseSlow.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                return MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[] { 1L }, new double[] { 0.5d }));
            })
        ) {
            AsyncQdrantClient client = new AsyncQdrantClient(
                executor,
                null,
                scheduler,
                List.of(slow.baseUrl()),
                QdrantHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(5),
                TimeValue.timeValueSeconds(2),
                8,
                false,
                false,
                0,
                false,
                false,
                true,
                null,
                "api-key",
                "",
                null,
                null
            );
            CompletableFuture<KnnHitList> inflight = new CompletableFuture<>();
            client.searchGlobal("p", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, QdrantQueryOptions.EMPTY, futureListener(inflight));
            assertTrue(slowEntered.await(3, TimeUnit.SECONDS));

            client.close();
            releaseSlow.countDown();
            expectThrows(ExecutionException.class, () -> inflight.get(5, TimeUnit.SECONDS));
            assertThat(client.inFlightRequests(), equalTo(0));

            ExecutionException afterClose = expectThrows(
                ExecutionException.class,
                () -> searchGlobalSync(client, "p", "v", new float[] { 1f }, 5, null, QdrantQueryOptions.EMPTY)
            );
            assertThat(afterClose.getCause(), instanceOf(ClientClosedException.class));
            assertThat(client.inFlightRequests(), equalTo(0));
        } finally {
            releaseSlow.countDown();
        }

        // 2. M8: scatter-gather with allow_partial_results=false fails fast and cancels stalled sibling
        CountDownLatch releaseSibling = new CountDownLatch(1);
        try (
            MockQdrantServer stalled = MockQdrantServer.http(req -> {
                try {
                    releaseSibling.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                return MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[] { 1L }, new double[] { 0.5d }));
            });
            MockQdrantServer fast400 = MockQdrantServer.http(req -> MockQdrantServer.MockResponse.statusJson(400, "{\"status\":{\"error\":\"bad\"}}"));
            AsyncQdrantClient failFastClient = new AsyncQdrantClient(
                executor,
                null,
                scheduler,
                List.of(stalled.baseUrl(), fast400.baseUrl()),
                QdrantHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(10),
                TimeValue.timeValueSeconds(2),
                8,
                true,
                false,
                0,
                false,
                false,
                true,
                null,
                "api-key",
                "",
                null,
                null
            )
        ) {
            long startNanos = System.nanoTime();
            CompletableFuture<KnnHitList> f = new CompletableFuture<>();
            failFastClient.searchGlobal("p", "v", new float[] { 1f }, "ext_id", 5, null, DistanceMetric.COSINE, QdrantQueryOptions.EMPTY, futureListener(f));
            ExecutionException ex = expectThrows(ExecutionException.class, () -> f.get(3, TimeUnit.SECONDS));
            assertThat(ex.getCause(), instanceOf(QdrantProtocolException.class));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            assertTrue("Expected fail-fast cancellation well below 10s timeout, took " + elapsedMs + "ms", elapsedMs < 3000L);
            releaseSibling.countDown();
            assertThat(failFastClient.inFlightRequests(), equalTo(0));
        } finally {
            releaseSibling.countDown();
        }

        // 3. M15/L6: rejected deadline scheduler fails non-retryably with RejectedExecutionException & zero permit leak
        ScheduledExecutorService deadSched = Executors.newSingleThreadScheduledExecutor();
        deadSched.shutdownNow();
        assertTrue(deadSched.awaitTermination(5, TimeUnit.SECONDS));
        try (
            MockQdrantServer s0 = MockQdrantServer.http(req -> MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[] { 1L }, new double[] { 0.5d })));
            MockQdrantServer s1 = MockQdrantServer.http(req -> MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[] { 2L }, new double[] { 0.5d })));
            AsyncQdrantClient deadSchedClient = new AsyncQdrantClient(
                executor,
                null,
                deadSched,
                List.of(s0.baseUrl(), s1.baseUrl()),
                QdrantHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(2),
                TimeValue.timeValueSeconds(2),
                8,
                false,
                false,
                0,
                false,
                false,
                true,
                null,
                "api-key",
                "",
                null,
                null
            )
        ) {
            ExecutionException ex = expectThrows(
                ExecutionException.class,
                () -> searchGlobalSync(deadSchedClient, "p", "v", new float[] { 1f }, 5, null, QdrantQueryOptions.EMPTY)
            );
            assertThat(ex.getCause(), instanceOf(RejectedExecutionException.class));
            assertThat("Rejected scheduler must not fail over to backup endpoint", s1.requestCount(), equalTo(0));
            assertThat(deadSchedClient.inFlightRequests(), equalTo(0));
        }

        // 4. M11: null scheduler still times out mid-body stalls cleanly via delayedExecutor fallback
        CountDownLatch releaseNullSchedStall = new CountDownLatch(1);
        try (ServerSocket rawServer = new ServerSocket()) {
            rawServer.bind(new InetSocketAddress("127.0.0.1", 0));
            Thread stallThread = new Thread(() -> {
                try (Socket sock = rawServer.accept()) {
                    sock.getInputStream().read(new byte[1024]);
                    OutputStream out = sock.getOutputStream();
                    out.write(
                        ("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 5000\r\n\r\n{\"result\":{")
                            .getBytes(StandardCharsets.US_ASCII)
                    );
                    out.flush();
                    releaseNullSchedStall.await(5, TimeUnit.SECONDS);
                } catch (Exception ignored) {}
            }, "qdrant-null-sched-stall");
            stallThread.setDaemon(true);
            stallThread.start();
            try (
                AsyncQdrantClient nullSchedClient = new AsyncQdrantClient(
                    executor,
                    null,
                    null,
                    List.of("http://127.0.0.1:" + rawServer.getLocalPort()),
                    QdrantHttpVersion.HTTP_1_1,
                    TimeValue.timeValueMillis(250),
                    TimeValue.timeValueSeconds(2),
                    8,
                    false,
                    false,
                    0,
                    false,
                    false,
                    true,
                    null,
                    "api-key",
                    "",
                    null,
                    null
                )
            ) {
                ExecutionException ex = expectThrows(
                    ExecutionException.class,
                    () -> searchGlobalSync(nullSchedClient, "p", "v", new float[] { 1f }, 5, null, QdrantQueryOptions.EMPTY)
                );
                assertThat(ex.getCause(), instanceOf(TimeoutException.class));
                assertThat(nullSchedClient.inFlightRequests(), equalTo(0));
            } finally {
                releaseNullSchedStall.countDown();
                stallThread.join(2000);
            }
        }

        // 5. H10: live HTTPS CA1 -> CA2 certificate rotation via reloadCredentials
        MockQdrantServer.TlsMaterial tls1 = MockQdrantServer.generateSelfSignedTls(createTempDir("qdrant-ca1"));
        MockQdrantServer.TlsMaterial tls2 = MockQdrantServer.generateSelfSignedTls(createTempDir("qdrant-ca2"));
        try (
            MockQdrantServer srv1 = MockQdrantServer.https(
                tls1.serverSslContext(),
                req -> MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[] { 101L }, new double[] { 0.8d }))
            );
            MockQdrantServer srv2 = MockQdrantServer.https(
                tls2.serverSslContext(),
                req -> MockQdrantServer.MockResponse.okJson(MockQdrantServer.queryResponseJson(new long[] { 202L }, new double[] { 0.9d }))
            );
            SecureString ca1 = new SecureString(tls1.caCertPem().toCharArray());
            SecureString ca2 = new SecureString(tls2.caCertPem().toCharArray());
            AsyncQdrantClient tlsClient = new AsyncQdrantClient(
                executor,
                null,
                scheduler,
                List.of(srv1.baseUrl()),
                QdrantHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                8,
                false,
                false,
                0,
                false,
                false,
                true,
                null,
                "api-key",
                "",
                null,
                ca1
            )
        ) {
            assertThat(searchGlobalSync(tlsClient, "p", "v", new float[] { 1f }, 5, null, QdrantQueryOptions.EMPTY).ids()[0], equalTo(101L));

            // Point client at srv2 while still trusting only CA1 -> TLS handshake must fail
            tlsClient.updateSettings(
                List.of(srv2.baseUrl()),
                QdrantHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                8,
                false,
                false,
                0,
                false,
                false,
                true,
                null,
                "api-key",
                ""
            );
            expectThrows(
                ExecutionException.class,
                () -> searchGlobalSync(tlsClient, "p", "v", new float[] { 1f }, 5, null, QdrantQueryOptions.EMPTY)
            );

            // Rotate truststore to CA2 -> query against srv2 succeeds cleanly
            tlsClient.reloadCredentials(null, ca2);
            assertThat(searchGlobalSync(tlsClient, "p", "v", new float[] { 1f }, 5, null, QdrantQueryOptions.EMPTY).ids()[0], equalTo(202L));
            assertThat(tlsClient.inFlightRequests(), equalTo(0));
        }
    }

    private static KnnHitList searchGlobalSync(
        AsyncQdrantClient client,
        String col,
        String field,
        float[] vec,
        int k,
        String filter,
        QdrantQueryOptions opts
    ) throws Exception {
        CompletableFuture<KnnHitList> future = new CompletableFuture<>();
        client.searchGlobal(col, field, vec, "ext_id", k, filter, DistanceMetric.COSINE, opts, futureListener(future));
        return future.get(5, TimeUnit.SECONDS);
    }

    private static KnnHitList searchShardSync(
        AsyncQdrantClient client,
        int shardId,
        String col,
        String field,
        float[] vec,
        int k,
        String filter,
        QdrantQueryOptions opts
    ) throws Exception {
        CompletableFuture<KnnHitList> future = new CompletableFuture<>();
        client.searchShard(shardId, col, field, vec, "ext_id", k, filter, DistanceMetric.COSINE, opts, futureListener(future));
        return future.get(5, TimeUnit.SECONDS);
    }

    private static ActionListener<KnnHitList> futureListener(CompletableFuture<KnnHitList> future) {
        return new ActionListener<>() {
            @Override
            public void onResponse(KnnHitList hits) {
                future.complete(hits);
            }

            @Override
            public void onFailure(Exception e) {
                future.completeExceptionally(e);
            }
        };
    }
}
