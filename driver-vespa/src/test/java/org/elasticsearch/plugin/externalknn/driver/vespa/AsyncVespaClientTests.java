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

package org.elasticsearch.plugin.externalknn.driver.vespa;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.ScoreNormalization;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;
import org.elasticsearch.test.ESTestCase;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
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

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;

@ThreadLeakFilters(defaultFilters = true, filters = ForkJoinCommonPoolThreadFilter.class)
public class AsyncVespaClientTests extends ESTestCase {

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

    public void testGlobalSearchBearerAuthAndCredentialReload() throws Exception {
        try (
            MockVespaServer vespa = MockVespaServer.http(req -> {
                String auth = req.header("Authorization");
                if ("Bearer secret-v1".equals(auth)) {
                    return MockVespaServer.MockResponse.okJson(
                        MockVespaServer.searchResponseJson(new long[] { 10L, 20L }, new double[] { 0.9d, 0.7d }, "ext_id")
                    );
                }
                if ("Bearer secret-v2".equals(auth)) {
                    return MockVespaServer.MockResponse.okJson(
                        MockVespaServer.searchResponseJson(new long[] { 30L }, new double[] { 0.99d }, "ext_id")
                    );
                }
                return MockVespaServer.MockResponse.statusJson(401, "{\"error\":\"unauthorized\"}");
            });
            SecureString initialKey = new SecureString("secret-v1".toCharArray());
            AsyncVespaClient client = new AsyncVespaClient(
                executor,
                null,
                scheduler,
                List.of(vespa.baseUrl()),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                "semantic_hnsw",
                "q_vec",
                "id_only",
                true,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.ARRAY,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer",
                initialKey,
                null
            )
        ) {
            KnnHitList first = searchGlobalSync(client, "products", "embedding", new float[] { 1f, 0f }, 5, null, VespaQueryOptions.EMPTY);
            assertThat(first.size(), equalTo(2));
            assertThat(first.ids()[0], equalTo(10L));
            assertThat(vespa.lastRequest().body(), containsString("\"ranking.profile\":\"semantic_hnsw\""));
            assertThat(vespa.lastRequest().body(), containsString("\"presentation.summary\":\"id_only\""));

            // Hot-reload API key to v2 without recreating the client
            try (SecureString rotatedKey = new SecureString("secret-v2".toCharArray())) {
                client.reloadCredentials(rotatedKey, null);
            }
            KnnHitList second = searchGlobalSync(client, "products", "embedding", new float[] { 1f, 0f }, 5, null, VespaQueryOptions.EMPTY);
            assertThat(second.size(), equalTo(1));
            assertThat(second.ids()[0], equalTo(30L));
        }
    }

    public void testGlobalSearchFailoverOn503AndShardModeDeterministicTargeting() throws Exception {
        try (
            MockVespaServer node0 = MockVespaServer.http(
                req -> MockVespaServer.MockResponse.statusJson(503, "{\"error\":\"overloaded\"}")
            );
            MockVespaServer node1 = MockVespaServer.http(
                req -> MockVespaServer.MockResponse.okJson(
                    MockVespaServer.searchResponseJson(new long[] { 111L }, new double[] { 0.85d }, "ext_id")
                )
            );
            AsyncVespaClient client = new AsyncVespaClient(
                executor,
                null,
                scheduler,
                List.of(node0.baseUrl(), node1.baseUrl()),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                null,
                "q",
                null,
                true,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.ARRAY,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            // Coordinator global search starts at node0 (503) and automatically fails over to node1
            KnnHitList global = searchGlobalSync(client, "products", "embedding", new float[] { 1f, 0f }, 5, null, VespaQueryOptions.EMPTY);
            assertThat(global.size(), equalTo(1));
            assertThat(global.ids()[0], equalTo(111L));
            assertThat(node0.requestCount(), equalTo(1));
            assertThat(node1.requestCount(), equalTo(1));

            node0.resetCounts();
            node1.resetCounts();

            // Shard mode targets endpoints[shardId % 2] strictly with zero cross-shard spillover!
            KnnHitList shard1 = searchShardSync(client, 1, "products", "embedding", new float[] { 1f, 0f }, 5, null, VespaQueryOptions.EMPTY);
            assertThat(shard1.size(), equalTo(1));
            assertThat(node0.requestCount(), equalTo(0));
            assertThat(node1.requestCount(), equalTo(1));

            ExecutionException shard0Err = expectThrows(
                ExecutionException.class,
                () -> searchShardSync(client, 0, "products", "embedding", new float[] { 1f, 0f }, 5, null, VespaQueryOptions.EMPTY)
            );
            assertThat(shard0Err.getCause(), instanceOf(VespaProtocolException.class));
            assertThat(node0.requestCount(), equalTo(1));
            assertThat(node1.requestCount(), equalTo(1)); // zero spillover to shard 1's endpoint!
        }
    }

    public void testHttpsWithInMemoryPemCaCertTruststore() throws Exception {
        Path tmpDir = createTempDir();
        MockVespaServer.TlsMaterial tls = MockVespaServer.generateSelfSignedTls(tmpDir);

        try (
            MockVespaServer httpsVespa = MockVespaServer.https(
                tls.serverSslContext(),
                req -> {
                    assertThat(req.header("X-Api-Key"), equalTo("raw-token-99"));
                    return MockVespaServer.MockResponse.okJson(
                        MockVespaServer.searchResponseJson(new long[] { 777L }, new double[] { 0.91d }, "ext_id")
                    );
                }
            );
            SecureString apiKey = new SecureString("raw-token-99".toCharArray());
            SecureString caCert = new SecureString(tls.caCertPem().toCharArray());
            AsyncVespaClient trustedClient = new AsyncVespaClient(
                executor,
                null,
                scheduler,
                List.of(httpsVespa.baseUrl()),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                null,
                "q",
                null,
                true,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.HEX,
                VespaTargetHitsMode.TARGET_HITS,
                "X-Api-Key",
                "",
                apiKey,
                caCert
            );
            AsyncVespaClient untrustedClient = new AsyncVespaClient(
                executor,
                null,
                scheduler,
                List.of(httpsVespa.baseUrl()),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                null,
                "q",
                null,
                true,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.ARRAY,
                VespaTargetHitsMode.TARGET_HITS,
                "X-Api-Key",
                "",
                null,
                null
            )
        ) {
            // Trusted client using in-memory PEM CA cert succeeds over HTTPS
            KnnHitList hits = searchGlobalSync(
                trustedClient,
                "products",
                "embedding",
                new float[] { 1f, 0f },
                5,
                null,
                VespaQueryOptions.EMPTY
            );
            assertThat(hits.size(), equalTo(1));
            assertThat(hits.ids()[0], equalTo(777L));

            // Untrusted client (no custom CA) fails TLS handshake
            expectThrows(
                ExecutionException.class,
                () -> searchGlobalSync(untrustedClient, "products", "embedding", new float[] { 1f, 0f }, 5, null, VespaQueryOptions.EMPTY)
            );
        }
    }

    public void testTimeoutAndConcurrencySaturationBackpressure() throws Exception {
        CountDownLatch slowStarted = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);

        try (
            MockVespaServer slowVespa = MockVespaServer.http(req -> {
                slowStarted.countDown();
                try {
                    releaseSlow.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                return MockVespaServer.MockResponse.okJson(
                    MockVespaServer.searchResponseJson(new long[] { 1L }, new double[] { 0.5d }, "ext_id")
                );
            });
            AsyncVespaClient client = new AsyncVespaClient(
                executor,
                null,
                scheduler,
                List.of(slowVespa.baseUrl()),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueMillis(250),
                TimeValue.timeValueSeconds(2),
                1, // maxConcurrentRequests = 1
                null,
                "q",
                null,
                true,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.ARRAY,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            CompletableFuture<KnnHitList> first = new CompletableFuture<>();
            client.searchGlobal("products", "embedding", new float[] { 1f }, "ext_id", 5, null, VespaQueryOptions.EMPTY, futureListener(first));
            assertTrue("slow request should reach server", slowStarted.await(3, TimeUnit.SECONDS));

            // Second concurrent request immediately rejected with VespaSaturatedException
            CompletableFuture<KnnHitList> second = new CompletableFuture<>();
            client.searchGlobal("products", "embedding", new float[] { 1f }, "ext_id", 5, null, VespaQueryOptions.EMPTY, futureListener(second));
            ExecutionException satEx = expectThrows(ExecutionException.class, () -> second.get(2, TimeUnit.SECONDS));
            assertThat(satEx.getCause(), instanceOf(AsyncVespaClient.VespaSaturatedException.class));

            // First request times out cleanly as TimeoutException
            ExecutionException timeoutEx = expectThrows(ExecutionException.class, () -> first.get(3, TimeUnit.SECONDS));
            assertThat(timeoutEx.getCause(), instanceOf(TimeoutException.class));
            releaseSlow.countDown();
            assertThat(client.inFlightRequests(), equalTo(0));
        }
    }

    /**
     * Regression test for CRITICAL #1: verifies that a server sending HTTP 200 headers and then
     * stalling mid-body hits the end-to-end deadline timer cleanly (no infinite read hang, zero
     * leaked {@code inFlight} permits) and that concurrent requests exceeding executor thread count
     * never self-deadlock the shared worker pool.
     */
    public void testMidBodyStallTimesOutAndDoesNotDeadlockSmallPool() throws Exception {
        final int concurrentRequests = 4; // exceeds 2-thread tinyPool to prove zero pool deadlock
        CountDownLatch releaseSockets = new CountDownLatch(1);
        ExecutorService tinyPool = Executors.newFixedThreadPool(2);
        List<Socket> acceptedSockets = java.util.Collections.synchronizedList(new ArrayList<>());
        try (ServerSocket rawServer = new ServerSocket()) {
            rawServer.bind(new InetSocketAddress("127.0.0.1", 0));
            int port = rawServer.getLocalPort();
            Thread acceptThread = new Thread(() -> {
                while (rawServer.isClosed() == false) {
                    try {
                        Socket sock = rawServer.accept();
                        acceptedSockets.add(sock);
                        Thread worker = new Thread(() -> {
                            try (sock) {
                                sock.getInputStream().read(new byte[1024]);
                                OutputStream out = sock.getOutputStream();
                                // Send HTTP 200 headers with Content-Length: 5000, send 10 bytes, then stall!
                                out.write(
                                    ("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 5000\r\n\r\n{\"root\":{")
                                        .getBytes(StandardCharsets.US_ASCII)
                                );
                                out.flush();
                                releaseSockets.await(5, TimeUnit.SECONDS);
                            } catch (Exception ignored) {
                                // closed by test
                            }
                        }, "vespa-midbody-stall-conn");
                        worker.setDaemon(true);
                        worker.start();
                    } catch (Exception ignored) {
                        break;
                    }
                }
            }, "vespa-midbody-stall-accept");
            acceptThread.setDaemon(true);
            acceptThread.start();

            try (
                AsyncVespaClient client = new AsyncVespaClient(
                    tinyPool,
                    null,
                    scheduler,
                    List.of("http://127.0.0.1:" + port),
                    VespaHttpVersion.HTTP_1_1,
                    TimeValue.timeValueMillis(250),
                    TimeValue.timeValueSeconds(2),
                    16,
                    null,
                    "q",
                    null,
                    true,
                    ScoreNormalization.CLAMP_ZERO,
                    VespaVectorEncoding.ARRAY,
                    VespaTargetHitsMode.TARGET_HITS,
                    "Authorization",
                    "Bearer",
                    null,
                    null
                )
            ) {
                List<CompletableFuture<KnnHitList>> futures = new ArrayList<>(concurrentRequests);
                for (int i = 0; i < concurrentRequests; i++) {
                    CompletableFuture<KnnHitList> f = new CompletableFuture<>();
                    client.searchGlobal("products", "embedding", new float[] { 1f }, "ext_id", 5, null, VespaQueryOptions.EMPTY, futureListener(f));
                    futures.add(f);
                }
                for (CompletableFuture<KnnHitList> f : futures) {
                    ExecutionException ex = expectThrows(ExecutionException.class, () -> f.get(5, TimeUnit.SECONDS));
                    assertThat(ex.getCause(), instanceOf(TimeoutException.class));
                }
                assertThat("inFlight permit must not leak on mid-body timeout", client.inFlightRequests(), equalTo(0));
            } finally {
                releaseSockets.countDown();
                rawServer.close();
                for (Socket s : acceptedSockets) {
                    try {
                        s.close();
                    } catch (Exception ignored) {}
                }
                acceptThread.join(2000);
            }
        } finally {
            tinyPool.shutdownNow();
            tinyPool.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    public void testHttp2ConfigAvoidsH2cUpgradeOnPlaintextHttp() throws Exception {
        try (
            MockVespaServer vespa = MockVespaServer.http(
                req -> MockVespaServer.MockResponse.okJson(
                    MockVespaServer.searchResponseJson(new long[] { 77L }, new double[] { 0.91d }, "ext_id")
                )
            );
            AsyncVespaClient client = new AsyncVespaClient(
                executor,
                null,
                scheduler,
                List.of(vespa.baseUrl()),
                VespaHttpVersion.HTTP_2,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                "es_cosine",
                "q",
                "id_only",
                false,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.HEX,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            KnnHitList hits = searchGlobalSync(client, "products", "embedding", new float[] { 1f, 0f }, 5, null, VespaQueryOptions.EMPTY);
            assertThat(hits.size(), equalTo(1));
            assertThat(hits.ids()[0], equalTo(77L));
            assertNull("Plaintext http:// POST must not send Upgrade: h2c", vespa.lastRequest().header("Upgrade"));
            assertNull("Plaintext http:// POST must not send HTTP2-Settings", vespa.lastRequest().header("HTTP2-Settings"));
        }
    }

    public void testIdFromMatchFeaturesOmitsDefaultSummaryAndParsesPhase1Hits() throws Exception {
        String mfResponse = """
            {
              "root": {
                "coverage": { "coverage": 100, "full": true, "results": 1, "resultsFull": 1 },
                "children": [
                  {
                    "id": "index:shard_0/0/deadbeef",
                    "relevance": 0.93,
                    "fields": { "matchfeatures": { "attribute(ext_id)": 12345.0 } }
                  }
                ]
              }
            }
            """;
        try (
            MockVespaServer vespa = MockVespaServer.http(req -> MockVespaServer.MockResponse.okJson(mfResponse));
            AsyncVespaClient client = new AsyncVespaClient(
                executor,
                null,
                scheduler,
                List.of(vespa.baseUrl()),
                VespaHttpVersion.HTTP_2,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                "es_cosine",
                "q_embedding",
                "id_only", // provider default summary must be omitted when id_from_match_features=true
                false,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.HEX,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            VespaQueryOptions opts = new VespaQueryOptions(null, null, null, null, null, null, true, null, null, null, null);
            KnnHitList hits = searchGlobalSync(client, "products", "embedding", new float[] { 1f, 0f }, 5, null, opts);
            assertThat(hits.size(), equalTo(1));
            assertThat(hits.ids()[0], equalTo(12345L));
            assertThat(vespa.lastRequest().body(), containsString("select matchfeatures from products"));
            assertFalse("presentation.summary must be omitted to skip Phase-2 fill", vespa.lastRequest().body().contains("presentation.summary"));
        }
    }

    public void testLargeErrorAndOversizedResponseFailNonRetryablyWithoutFailover() throws Exception {
        // H1: >4 KiB 400 error and >16 MiB 200 response must throw non-retryable VespaProtocolException without hitting node1
        String bigErrorJson = "{\"error\":\"" + "x".repeat(8192) + "\"}";
        byte[] huge2xx = ("{\"root\":{\"pad\":\"" + "a".repeat(VespaCodec.MAX_RESPONSE_BYTES + 1024) + "\"}}")
            .getBytes(StandardCharsets.UTF_8);

        try (
            MockVespaServer bad400 = MockVespaServer.http(req -> MockVespaServer.MockResponse.statusJson(400, bigErrorJson));
            MockVespaServer backup = MockVespaServer.http(
                req -> MockVespaServer.MockResponse.okJson(
                    MockVespaServer.searchResponseJson(new long[] { 1L }, new double[] { 0.9d }, "ext_id")
                )
            );
            AsyncVespaClient client = new AsyncVespaClient(
                executor,
                null,
                scheduler,
                List.of(bad400.baseUrl(), backup.baseUrl()),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                null,
                "q",
                null,
                false,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.ARRAY,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            ExecutionException ex = expectThrows(
                ExecutionException.class,
                () -> searchGlobalSync(client, "products", "embedding", new float[] { 1f }, 5, null, VespaQueryOptions.EMPTY)
            );
            assertThat(ex.getCause(), instanceOf(VespaProtocolException.class));
            assertThat(ex.getCause().getMessage(), containsString("status [400]"));
            assertThat(bad400.requestCount(), equalTo(1));
            assertThat("Non-retryable 400 must not fail over", backup.requestCount(), equalTo(0));
            assertThat(client.inFlightRequests(), equalTo(0));
        }

        try (
            MockVespaServer oversized = MockVespaServer.http(
                req -> new MockVespaServer.MockResponse(200, huge2xx, "application/json")
            );
            MockVespaServer backup = MockVespaServer.http(
                req -> MockVespaServer.MockResponse.okJson(
                    MockVespaServer.searchResponseJson(new long[] { 2L }, new double[] { 0.9d }, "ext_id")
                )
            );
            AsyncVespaClient client = new AsyncVespaClient(
                executor,
                null,
                scheduler,
                List.of(oversized.baseUrl(), backup.baseUrl()),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(5),
                TimeValue.timeValueSeconds(2),
                16,
                null,
                "q",
                null,
                false,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.ARRAY,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            ExecutionException ex = expectThrows(
                ExecutionException.class,
                () -> searchGlobalSync(client, "products", "embedding", new float[] { 1f }, 5, null, VespaQueryOptions.EMPTY)
            );
            assertThat(ex.getCause(), instanceOf(VespaProtocolException.class));
            assertThat(ex.getCause().getMessage(), containsString("exceeded maximum allowed size"));
            assertThat(oversized.requestCount(), equalTo(1));
            assertThat("Oversized 2xx must not fail over", backup.requestCount(), equalTo(0));
            assertThat(client.inFlightRequests(), equalTo(0));
        }
    }

    public void testSoftTimeoutIsolationAndRejectedSchedulerAndLiveTransportReload() throws Exception {
        // L8: soft_timeout=true permits timeout-only degradation when allow_partial_coverage=false,
        // but still rejects non-timeout degradation (adaptive-timeout).
        String softTimeoutJson = MockVespaServer.searchResponseJson(new long[] { 11L }, new double[] { 0.8d }, "ext_id", 70, true, null);
        String nonTimeoutJson = """
            {
              "root": {
                "coverage": { "coverage": 70, "full": false, "degraded": { "non-ideal-state": true } },
                "children": [
                  { "id": "id:ns:doc::12", "relevance": 0.8, "fields": { "ext_id": 12 } }
                ]
              }
            }
            """;
        VespaQueryOptions softTimeoutOpts = new VespaQueryOptions(null, null, null, null, null, null, null, null, null, null, true);

        try (
            MockVespaServer server = MockVespaServer.http(
                req -> req.body().contains("soft_ok")
                    ? MockVespaServer.MockResponse.okJson(softTimeoutJson)
                    : MockVespaServer.MockResponse.okJson(nonTimeoutJson)
            );
            AsyncVespaClient client = new AsyncVespaClient(
                executor,
                null,
                scheduler,
                List.of(server.baseUrl()),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                null,
                "q",
                null,
                false, // allow_partial_coverage=false
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.ARRAY,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            KnnHitList ok = searchGlobalSync(client, "soft_ok", "embedding", new float[] { 1f }, 5, null, softTimeoutOpts);
            assertThat(ok.size(), equalTo(1));
            assertThat(ok.partialFailureMessage(), notNullValue());

            ExecutionException err = expectThrows(
                ExecutionException.class,
                () -> searchGlobalSync(client, "other_schema", "embedding", new float[] { 1f }, 5, null, softTimeoutOpts)
            );
            assertThat(err.getCause(), instanceOf(VespaProtocolException.class));
        }

        // M11: rejected deadline scheduler fails fast instead of hanging indefinitely
        ScheduledExecutorService shutdownScheduler = Executors.newSingleThreadScheduledExecutor();
        shutdownScheduler.shutdownNow();
        assertTrue(shutdownScheduler.awaitTermination(5, TimeUnit.SECONDS));
        try (
            MockVespaServer server = MockVespaServer.http(
                req -> MockVespaServer.MockResponse.okJson(
                    MockVespaServer.searchResponseJson(new long[] { 1L }, new double[] { 0.9d }, "ext_id")
                )
            );
            AsyncVespaClient client = new AsyncVespaClient(
                executor,
                null,
                shutdownScheduler,
                List.of(server.baseUrl()),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                16,
                null,
                "q",
                null,
                true,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.ARRAY,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            ExecutionException ex = expectThrows(
                ExecutionException.class,
                () -> searchGlobalSync(client, "products", "embedding", new float[] { 1f }, 5, null, VespaQueryOptions.EMPTY)
            );
            assertThat(ex.getCause(), instanceOf(RejectedExecutionException.class));
            assertThat(client.inFlightRequests(), equalTo(0));
        }

        // H2: live updateSettings transport rebuild while a request is in flight must not fail the active request
        CountDownLatch inFlightStarted = new CountDownLatch(1);
        CountDownLatch releaseInFlight = new CountDownLatch(1);
        try (
            MockVespaServer server = MockVespaServer.http(req -> {
                inFlightStarted.countDown();
                try {
                    releaseInFlight.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                return MockVespaServer.MockResponse.okJson(
                    MockVespaServer.searchResponseJson(new long[] { 55L }, new double[] { 0.9d }, "ext_id")
                );
            });
            AsyncVespaClient client = new AsyncVespaClient(
                executor,
                null,
                scheduler,
                List.of(server.baseUrl()),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(5),
                TimeValue.timeValueSeconds(2),
                16,
                null,
                "q",
                null,
                true,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.ARRAY,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            CompletableFuture<KnnHitList> inflight = new CompletableFuture<>();
            client.searchGlobal("products", "embedding", new float[] { 1f }, "ext_id", 5, null, VespaQueryOptions.EMPTY, futureListener(inflight));
            assertTrue(inFlightStarted.await(3, TimeUnit.SECONDS));

            client.updateSettings(
                List.of(server.baseUrl()),
                VespaHttpVersion.HTTP_2,
                TimeValue.timeValueSeconds(5),
                TimeValue.timeValueSeconds(3),
                16,
                null,
                "q",
                null,
                true,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.ARRAY,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer"
            );
            releaseInFlight.countDown();
            KnnHitList first = inflight.get(5, TimeUnit.SECONDS);
            assertThat(first.size(), equalTo(1));
            assertThat(first.ids()[0], equalTo(55L));

            KnnHitList after = searchGlobalSync(client, "products", "embedding", new float[] { 1f }, 5, null, VespaQueryOptions.EMPTY);
            assertThat(after.size(), equalTo(1));
            assertThat(after.ids()[0], equalTo(55L));
        }

        // M1: non-ASCII corrupted PEM in tls.ca_cert must fail validation instead of silently falling back to JVM truststore
        try (SecureString corruptedPem = new SecureString("\u00e9\u00e9\u00e9".toCharArray())) {
            expectThrows(IllegalArgumentException.class, () -> AsyncVespaClient.validateCredentials(null, corruptedPem));
        }
    }

    public void testCloseDuringInFlightNullSchedulerStallAndHttpsCaRotation() throws Exception {
        // 1. H2/H10: close() while request is in flight + post-close ClientClosedException
        CountDownLatch slowEntered = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        try (
            MockVespaServer slow = MockVespaServer.http(req -> {
                slowEntered.countDown();
                try {
                    releaseSlow.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                return MockVespaServer.MockResponse.okJson(MockVespaServer.searchResponseJson(new long[] { 1L }, new double[] { 0.9d }, "ext_id"));
            })
        ) {
            AsyncVespaClient client = new AsyncVespaClient(
                executor,
                null,
                scheduler,
                List.of(slow.baseUrl()),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(5),
                TimeValue.timeValueSeconds(2),
                8,
                null,
                "q",
                null,
                true,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.ARRAY,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer",
                null,
                null
            );
            CompletableFuture<KnnHitList> inflight = new CompletableFuture<>();
            client.searchGlobal("products", "embedding", new float[] { 1f }, "ext_id", 5, null, VespaQueryOptions.EMPTY, futureListener(inflight));
            assertTrue(slowEntered.await(3, TimeUnit.SECONDS));

            client.close();
            releaseSlow.countDown();
            expectThrows(ExecutionException.class, () -> inflight.get(5, TimeUnit.SECONDS));
            assertThat(client.inFlightRequests(), equalTo(0));

            ExecutionException afterClose = expectThrows(
                ExecutionException.class,
                () -> searchGlobalSync(client, "products", "embedding", new float[] { 1f }, 5, null, VespaQueryOptions.EMPTY)
            );
            assertThat(afterClose.getCause(), instanceOf(ClientClosedException.class));
            assertThat(client.inFlightRequests(), equalTo(0));
        } finally {
            releaseSlow.countDown();
        }

        // 2. M11: null scheduler still times out mid-body stalls cleanly via delayedExecutor fallback
        CountDownLatch releaseNullSchedStall = new CountDownLatch(1);
        try (ServerSocket rawServer = new ServerSocket()) {
            rawServer.bind(new InetSocketAddress("127.0.0.1", 0));
            Thread stallThread = new Thread(() -> {
                try (Socket sock = rawServer.accept()) {
                    sock.getInputStream().read(new byte[1024]);
                    OutputStream out = sock.getOutputStream();
                    out.write(
                        ("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 5000\r\n\r\n{\"root\":{")
                            .getBytes(StandardCharsets.US_ASCII)
                    );
                    out.flush();
                    releaseNullSchedStall.await(5, TimeUnit.SECONDS);
                } catch (Exception ignored) {}
            }, "vespa-null-sched-stall");
            stallThread.setDaemon(true);
            stallThread.start();
            try (
                AsyncVespaClient nullSchedClient = new AsyncVespaClient(
                    executor,
                    null,
                    null,
                    List.of("http://127.0.0.1:" + rawServer.getLocalPort()),
                    VespaHttpVersion.HTTP_1_1,
                    TimeValue.timeValueMillis(250),
                    TimeValue.timeValueSeconds(2),
                    8,
                    null,
                    "q",
                    null,
                    true,
                    ScoreNormalization.CLAMP_ZERO,
                    VespaVectorEncoding.ARRAY,
                    VespaTargetHitsMode.TARGET_HITS,
                    "Authorization",
                    "Bearer",
                    null,
                    null
                )
            ) {
                ExecutionException ex = expectThrows(
                    ExecutionException.class,
                    () -> searchGlobalSync(nullSchedClient, "products", "embedding", new float[] { 1f }, 5, null, VespaQueryOptions.EMPTY)
                );
                assertThat(ex.getCause(), instanceOf(TimeoutException.class));
                assertThat(nullSchedClient.inFlightRequests(), equalTo(0));
            } finally {
                releaseNullSchedStall.countDown();
                stallThread.join(2000);
            }
        }

        // 3. H10: live HTTPS CA1 -> CA2 certificate rotation
        MockVespaServer.TlsMaterial tls1 = MockVespaServer.generateSelfSignedTls(createTempDir("vespa-ca1"));
        MockVespaServer.TlsMaterial tls2 = MockVespaServer.generateSelfSignedTls(createTempDir("vespa-ca2"));
        try (
            MockVespaServer srv1 = MockVespaServer.https(
                tls1.serverSslContext(),
                req -> MockVespaServer.MockResponse.okJson(MockVespaServer.searchResponseJson(new long[] { 301L }, new double[] { 0.8d }, "ext_id"))
            );
            MockVespaServer srv2 = MockVespaServer.https(
                tls2.serverSslContext(),
                req -> MockVespaServer.MockResponse.okJson(MockVespaServer.searchResponseJson(new long[] { 402L }, new double[] { 0.9d }, "ext_id"))
            );
            SecureString ca1 = new SecureString(tls1.caCertPem().toCharArray());
            SecureString ca2 = new SecureString(tls2.caCertPem().toCharArray());
            AsyncVespaClient tlsClient = new AsyncVespaClient(
                executor,
                null,
                scheduler,
                List.of(srv1.baseUrl()),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                8,
                null,
                "q",
                null,
                true,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.ARRAY,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer",
                null,
                ca1
            )
        ) {
            assertThat(searchGlobalSync(tlsClient, "products", "embedding", new float[] { 1f }, 5, null, VespaQueryOptions.EMPTY).ids()[0], equalTo(301L));

            tlsClient.updateSettings(
                List.of(srv2.baseUrl()),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(3),
                TimeValue.timeValueSeconds(2),
                8,
                null,
                "q",
                null,
                true,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.ARRAY,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer"
            );
            expectThrows(
                ExecutionException.class,
                () -> searchGlobalSync(tlsClient, "products", "embedding", new float[] { 1f }, 5, null, VespaQueryOptions.EMPTY)
            );

            tlsClient.reloadCredentials(null, ca2);
            assertThat(searchGlobalSync(tlsClient, "products", "embedding", new float[] { 1f }, 5, null, VespaQueryOptions.EMPTY).ids()[0], equalTo(402L));
            assertThat(tlsClient.inFlightRequests(), equalTo(0));
        }
    }

    private static KnnHitList searchGlobalSync(
        AsyncVespaClient client,
        String schema,
        String field,
        float[] vec,
        int k,
        String filter,
        VespaQueryOptions opts
    ) throws Exception {
        CompletableFuture<KnnHitList> future = new CompletableFuture<>();
        client.searchGlobal(schema, field, vec, "ext_id", k, filter, opts, futureListener(future));
        return future.get(5, TimeUnit.SECONDS);
    }

    private static KnnHitList searchShardSync(
        AsyncVespaClient client,
        int shardId,
        String schema,
        String field,
        float[] vec,
        int k,
        String filter,
        VespaQueryOptions opts
    ) throws Exception {
        CompletableFuture<KnnHitList> future = new CompletableFuture<>();
        client.searchShard(shardId, schema, field, vec, "ext_id", k, filter, opts, futureListener(future));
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
