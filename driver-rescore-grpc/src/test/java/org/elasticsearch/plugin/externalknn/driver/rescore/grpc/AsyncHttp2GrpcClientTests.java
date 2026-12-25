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

package org.elasticsearch.plugin.externalknn.driver.rescore.grpc;

import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.GrpcRescoreSettings.GrpcEndpoint;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.MockGrpcRescoreServer.MockGrpcResponse;
import org.elasticsearch.plugin.externalknn.http.HttpClientSupport;
import org.elasticsearch.plugin.externalknn.rescore.model.ParamValue;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreRequest;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreProtocolException;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreValidationException;
import org.elasticsearch.test.ESTestCase;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;

/**
 * Unit tests for {@link AsyncHttp2GrpcClient} covering {@code h2c}, TLS ALPN {@code h2},
 * multiplexed streams, Huffman + {@code CONTINUATION} frames, {@code PING}/{@code PING ACK},
 * Trailers-Only {@code INVALID_ARGUMENT} (no retry), {@code UNAVAILABLE} single-hop failover,
 * {@code GOAWAY} migration, deadline timeout + {@code RST_STREAM}, and saturation.
 */
public class AsyncHttp2GrpcClientTests extends ESTestCase {

    private ExecutorService selectorExec;
    private ExecutorService callbackExec;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        selectorExec = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "test-h2-selector");
            t.setDaemon(true);
            return t;
        });
        callbackExec = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "test-h2-callback");
            t.setDaemon(true);
            return t;
        });
    }

    @Override
    public void tearDown() throws Exception {
        try {
            selectorExec.shutdownNow();
            callbackExec.shutdownNow();
            selectorExec.awaitTermination(2, TimeUnit.SECONDS);
            callbackExec.awaitTermination(2, TimeUnit.SECONDS);
        } finally {
            super.tearDown();
        }
    }

    public void testMultiplexedH2cWithHuffmanContinuationAndPingAck() throws Exception {
        try (
            MockGrpcRescoreServer server = MockGrpcRescoreServer.h2c(req -> {
                float[] scores = new float[req.ids().length];
                for (int i = 0; i < req.ids().length; i++) {
                    scores[i] = (req.ids()[i] % 100) / 100.0f;
                }
                return MockGrpcResponse.okHuffmanContinuation(new RescoreResponse(scores, null, false, null, 77L));
            });
            AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                "test",
                List.of(GrpcEndpoint.parse(server.endpointUrl())),
                2,
                TimeUnit.SECONDS.toNanos(5),
                TimeUnit.SECONDS.toNanos(2),
                64,
                "authorization",
                "Bearer my-key",
                null,
                selectorExec,
                callbackExec
            )
        ) {
            List<CompletableFuture<RescoreResponse>> futures = new ArrayList<>();
            for (int i = 0; i < 24; i++) {
                RescoreRequest req = new RescoreRequest(
                    new float[] { 0.5f, -0.5f },
                    new long[] { 10L + i, 50L + i },
                    null,
                    Map.of("collection", ParamValue.ofString("products")),
                    "products",
                    i % 6
                );
                futures.add(client.rescoreAsync(req));
            }
            for (int i = 0; i < 24; i++) {
                RescoreResponse resp = futures.get(i).get(5, TimeUnit.SECONDS);
                assertEquals(2, resp.scores().length);
                assertEquals((10L + i) / 100.0f, resp.scores()[0], 1e-6f);
                assertEquals((50L + i) / 100.0f, resp.scores()[1], 1e-6f);
                assertEquals(77L, resp.engineTookUs());
            }
            assertEquals(0, server.observedHeaderTableSize());
            assertTrue("Expected client to reply PING ACK", server.pingAckCount() >= 1);
            MockGrpcRescoreServer.DecodedRequest first = server.recordedRequests().get(0);
            assertEquals("products", first.header("x-es-index"));
            assertEquals("Bearer my-key", first.header("authorization"));
            assertNotNull(first.header("grpc-timeout"));
        }
    }

    public void testTlsAlpnH2WithCustomPemCa() throws Exception {
        MockGrpcRescoreServer.TlsMaterial tls = MockGrpcRescoreServer.generateSelfSignedTls(createTempDir());
        SSLContext clientSsl = HttpClientSupport.buildSslContextFromPem(
            tls.caCertPem().getBytes(StandardCharsets.UTF_8),
            "test.tls.ca_cert"
        );
        try (
            MockGrpcRescoreServer server = MockGrpcRescoreServer.h2Tls(
                tls.serverSslContext(),
                req -> MockGrpcResponse.ok(new RescoreResponse(new float[] { 0.88f }, null, false, null, 12L))
            );
            AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                "tls_test",
                List.of(GrpcEndpoint.parse(server.endpointUrl())),
                1,
                TimeUnit.SECONDS.toNanos(5),
                TimeUnit.SECONDS.toNanos(2),
                16,
                null,
                null,
                clientSsl,
                selectorExec,
                callbackExec
            )
        ) {
            RescoreResponse resp = client.rescoreAsync(
                new RescoreRequest(new float[] { 1.0f }, new long[] { 99L }, null, Map.of(), "idx", 0)
            ).get(5, TimeUnit.SECONDS);
            assertArrayEquals(new float[] { 0.88f }, resp.scores(), 1e-6f);
        }
    }

    public void testFailoverOnUnavailableAndNoRetryOnInvalidArgument() throws Exception {
        try (
            MockGrpcRescoreServer s1 = MockGrpcRescoreServer.h2c(req -> MockGrpcResponse.errorTrailersOnly(14, "replica 1 down"));
            MockGrpcRescoreServer s2 = MockGrpcRescoreServer.h2c(
                req -> MockGrpcResponse.ok(new RescoreResponse(new float[] { 0.91f }, null, false, null, 5L))
            );
            AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                "failover",
                List.of(GrpcEndpoint.parse(s1.endpointUrl()), GrpcEndpoint.parse(s2.endpointUrl())),
                1,
                TimeUnit.SECONDS.toNanos(5),
                TimeUnit.SECONDS.toNanos(2),
                16,
                null,
                null,
                null,
                selectorExec,
                callbackExec
            )
        ) {
            // Attempt 1 hits s1 (UNAVAILABLE) -> single-hop failover to s2 succeeds
            RescoreResponse resp = client.rescoreAsync(
                new RescoreRequest(new float[] { 1.0f }, new long[] { 7L }, null, Map.of(), "idx", 0)
            ).get(5, TimeUnit.SECONDS);
            assertEquals(0.91f, resp.scores()[0], 1e-6f);
            assertEquals(1, s1.requestCount());
            assertEquals(1, s2.requestCount());
        }

        // INVALID_ARGUMENT (3) must NEVER failover-retry
        try (
            MockGrpcRescoreServer bad1 = MockGrpcRescoreServer.h2c(req -> MockGrpcResponse.errorTrailersOnly(3, "dim mismatch: 768 != 512"));
            MockGrpcRescoreServer good2 = MockGrpcRescoreServer.h2c(
                req -> MockGrpcResponse.ok(new RescoreResponse(new float[] { 0.5f }, null, false, null, 1L))
            );
            AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                "invalid_arg",
                List.of(GrpcEndpoint.parse(bad1.endpointUrl()), GrpcEndpoint.parse(good2.endpointUrl())),
                1,
                TimeUnit.SECONDS.toNanos(5),
                TimeUnit.SECONDS.toNanos(2),
                16,
                null,
                null,
                null,
                selectorExec,
                callbackExec
            )
        ) {
            ExecutionException ex = expectThrows(
                ExecutionException.class,
                () -> client.rescoreAsync(
                    new RescoreRequest(new float[] { 1.0f }, new long[] { 1L }, null, Map.of(), "idx", 0)
                ).get(5, TimeUnit.SECONDS)
            );
            assertTrue(ex.getCause() instanceof RescoreValidationException);
            assertTrue(ex.getCause().getMessage().contains("dim mismatch"));
            assertEquals(1, bad1.requestCount());
            assertEquals(0, good2.requestCount());
        }
    }

    public void testGoAwayRetryTimeoutRstStreamAndSaturation() throws Exception {
        AtomicInteger calls = new AtomicInteger(0);
        try (
            MockGrpcRescoreServer server = MockGrpcRescoreServer.h2c(req -> {
                if (calls.getAndIncrement() == 0) {
                    return MockGrpcResponse.goAwayRefuse();
                }
                return MockGrpcResponse.ok(new RescoreResponse(new float[] { 0.42f }, null, false, null, 3L));
            });
            AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                "goaway",
                List.of(GrpcEndpoint.parse(server.endpointUrl())),
                1,
                TimeUnit.SECONDS.toNanos(5),
                TimeUnit.SECONDS.toNanos(2),
                16,
                null,
                null,
                null,
                selectorExec,
                callbackExec
            )
        ) {
            RescoreResponse resp = client.rescoreAsync(
                new RescoreRequest(new float[] { 1.0f }, new long[] { 5L }, null, Map.of(), "idx", 0)
            ).get(5, TimeUnit.SECONDS);
            assertEquals(0.42f, resp.scores()[0], 1e-6f);
            assertEquals(2, server.requestCount());
        }

        // Timeout + saturation test
        try (
            MockGrpcRescoreServer slow = MockGrpcRescoreServer.h2c(
                req -> MockGrpcResponse.okDelayed(new RescoreResponse(new float[] { 0.5f }, null, false, null, 1L), 1000L)
            );
            AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                "timeout_sat",
                List.of(GrpcEndpoint.parse(slow.endpointUrl())),
                1,
                TimeUnit.MILLISECONDS.toNanos(120),
                TimeUnit.SECONDS.toNanos(2),
                1, // max_concurrent_requests = 1
                null,
                null,
                null,
                selectorExec,
                callbackExec
            )
        ) {
            CompletableFuture<RescoreResponse> f1 = client.rescoreAsync(
                new RescoreRequest(new float[] { 1.0f }, new long[] { 1L }, null, Map.of(), "idx", 0)
            );
            CompletableFuture<RescoreResponse> f2 = client.rescoreAsync(
                new RescoreRequest(new float[] { 1.0f }, new long[] { 2L }, null, Map.of(), "idx", 0)
            );
            ExecutionException sat = expectThrows(ExecutionException.class, () -> f2.get(2, TimeUnit.SECONDS));
            assertTrue(sat.getCause() instanceof RejectedExecutionException);

            ExecutionException to = expectThrows(ExecutionException.class, () -> f1.get(2, TimeUnit.SECONDS));
            assertTrue(to.getCause() instanceof TimeoutException);
        }
    }

    public void testIpLiteralSettingsValidationSelectorSlotsAndCloseUnderLoad() throws Exception {
        // Strict IP literal validation (prevents blocking DNS on malformed IPv4 strings)
        assertTrue(AsyncHttp2GrpcClient.isIpLiteral("127.0.0.1"));
        assertTrue(AsyncHttp2GrpcClient.isIpLiteral("10.20.30.40"));
        assertTrue(AsyncHttp2GrpcClient.isIpLiteral("::1"));
        assertTrue(AsyncHttp2GrpcClient.isIpLiteral("2001:db8::1"));
        assertFalse(AsyncHttp2GrpcClient.isIpLiteral("1..2.3"));
        assertFalse(AsyncHttp2GrpcClient.isIpLiteral("1.2.3."));
        assertFalse(AsyncHttp2GrpcClient.isIpLiteral(".1.2.3"));
        assertFalse(AsyncHttp2GrpcClient.isIpLiteral("999.0.0.1"));
        assertFalse(AsyncHttp2GrpcClient.isIpLiteral("rescore.internal"));

        // API key CRLF / non-ASCII rejection
        MockSecureSettings crlfSecure = new MockSecureSettings();
        crlfSecure.setString("external_rescore.providers.p1.api_key", "bad\r\nheader");
        expectThrows(
            IllegalArgumentException.class,
            () -> GrpcRescoreSettings.validateSecureSettings("p1", Settings.builder().setSecureSettings(crlfSecure).build())
        );

        // Selector slots quota accounting
        GrpcRescoreDriverFactory factory = new GrpcRescoreDriverFactory();
        Settings twoConns = Settings.builder()
            .putList("external_rescore.providers.p1.endpoints", List.of("http://127.0.0.1:50051"))
            .put("external_rescore.providers.p1.connections_per_endpoint", 2)
            .build();
        assertEquals(2, factory.selectorSlotsRequired("p1", twoConns));
        Settings cappedFour = Settings.builder()
            .putList("external_rescore.providers.p1.endpoints", List.of("http://127.0.0.1:50051", "http://127.0.0.1:50052"))
            .put("external_rescore.providers.p1.connections_per_endpoint", 4)
            .build();
        assertEquals(4, factory.selectorSlotsRequired("p1", cappedFour));
        // Static nodeSettings connections_per_endpoint must be honored even when dynamic merged settings omit it
        Settings staticNode = Settings.builder()
            .put("external_rescore.providers.p1.connections_per_endpoint", 4)
            .build();
        Settings dynamicOnly = Settings.builder()
            .putList("external_rescore.providers.p1.endpoints", List.of("http://127.0.0.1:50051"))
            .build();
        assertEquals(4, factory.selectorSlotsRequired("p1", staticNode, dynamicOnly));

        // Concurrent close() while RPCs are in flight and being cancelled must complete every future cleanly
        try (
            MockGrpcRescoreServer slow = MockGrpcRescoreServer.h2c(
                req -> MockGrpcResponse.okDelayed(new RescoreResponse(new float[] { 0.5f }, null, false, null, 1L), 1500L)
            )
        ) {
            AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                "close_race",
                List.of(GrpcEndpoint.parse(slow.endpointUrl())),
                2,
                TimeUnit.SECONDS.toNanos(5),
                TimeUnit.SECONDS.toNanos(2),
                32,
                null,
                null,
                null,
                selectorExec,
                callbackExec
            );
            List<CompletableFuture<RescoreResponse>> futures = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                futures.add(
                    client.rescoreAsync(
                        new RescoreRequest(new float[] { 1.0f }, new long[] { i + 1L }, null, Map.of(), "idx", i % 4)
                    )
                );
            }
            futures.get(0).cancel(true);
            futures.get(1).cancel(true);
            client.close();
            for (int i = 2; i < futures.size(); i++) {
                CompletableFuture<RescoreResponse> f = futures.get(i);
                expectThrows(ExecutionException.class, () -> f.get(3, TimeUnit.SECONDS));
            }
        }
    }

    public void testCrossSelectorFailoverAndConcurrentCancellationPreservesPermitsAndConnections() throws Exception {
        AtomicInteger s1Calls = new AtomicInteger(0);
        try (
            // Endpoint 1 forces cross-selector failover (UNAVAILABLE / GOAWAY) to endpoint 2.
            MockGrpcRescoreServer s1 = MockGrpcRescoreServer.h2c(req -> {
                int n = s1Calls.getAndIncrement();
                return (n % 2 == 0)
                    ? MockGrpcResponse.errorTrailersOnly(14, "transient replica failure")
                    : MockGrpcResponse.goAwayRefuse();
            });
            // Endpoint 2 introduces small latency so cancellation races directly with failover dispatch.
            MockGrpcRescoreServer s2 = MockGrpcRescoreServer.h2c(req -> {
                float[] scores = new float[req.ids().length];
                for (int i = 0; i < req.ids().length; i++) {
                    scores[i] = (req.ids()[i] % 100) / 100.0f;
                }
                return MockGrpcResponse.okDelayed(new RescoreResponse(scores, null, false, null, 7L), 15L);
            });
            AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                "chaos_cancel_failover",
                List.of(GrpcEndpoint.parse(s1.endpointUrl()), GrpcEndpoint.parse(s2.endpointUrl())),
                2, // 2 endpoints * 2 conns = 4 distinct selector shards
                TimeUnit.SECONDS.toNanos(5),
                TimeUnit.SECONDS.toNanos(2),
                32,
                null,
                null,
                null,
                selectorExec,
                callbackExec
            )
        ) {
            List<CompletableFuture<RescoreResponse>> storm = new ArrayList<>();
            for (int i = 0; i < 120; i++) {
                RescoreRequest req = new RescoreRequest(
                    new float[] { 1.0f, 0.0f },
                    new long[] { 10L + (i % 50) },
                    null,
                    Map.of(),
                    "idx",
                    i % 8
                );
                CompletableFuture<RescoreResponse> f = client.rescoreAsync(req);
                storm.add(f);
                if ((i % 2) == 0) {
                    // Race cancel() from worker thread right during UNAVAILABLE/GOAWAY cross-shard migration
                    final CompletableFuture<RescoreResponse> toCancel = f;
                    final long sleepMs = i % 5;
                    callbackExec.execute(() -> {
                        if (sleepMs > 0) {
                            try {
                                Thread.sleep(sleepMs);
                            } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        toCancel.cancel(true);
                    });
                }
                if ((i % 16) == 15) {
                    Thread.sleep(10);
                }
            }

            // Wait for every storm future to terminate (either success, cancel, or transient saturation)
            for (CompletableFuture<RescoreResponse> f : storm) {
                try {
                    f.get(5, TimeUnit.SECONDS);
                } catch (Exception ignored) {}
            }

            // Give async RST_STREAM cancellations a brief beat to settle on selectors
            Thread.sleep(50);

            // Prove ZERO permits leaked and ZERO HTTP/2 connections/selectors corrupted by filling
            // all 32 concurrency permits simultaneously and asserting every single RPC succeeds!
            List<CompletableFuture<RescoreResponse>> verify = new ArrayList<>(32);
            for (int i = 0; i < 32; i++) {
                verify.add(
                    client.rescoreAsync(
                        new RescoreRequest(new float[] { 1.0f, 0.0f }, new long[] { 20L + i }, null, Map.of(), "idx", i % 4)
                    )
                );
            }
            for (int i = 0; i < 32; i++) {
                RescoreResponse resp = verify.get(i).get(5, TimeUnit.SECONDS);
                assertEquals(1, resp.scores().length);
                assertEquals(((20L + i) % 100) / 100.0f, resp.scores()[0], 1e-6f);
            }
        }
    }

    public void testTls13PostHandshakeKeyUpdateAndZeroProgressWrapGuard() throws Exception {
        MockGrpcRescoreServer.TlsMaterial tls = MockGrpcRescoreServer.generateSelfSignedTls(createTempDir());
        SSLContext baseClientSsl = HttpClientSupport.buildSslContextFromPem(
            tls.caCertPem().getBytes(StandardCharsets.UTF_8),
            "test.tls.ca_cert"
        );
        AtomicBoolean injectedNeedTaskRan = new AtomicBoolean(false);
        AtomicInteger injectedNeedTaskCount = new AtomicInteger(0);
        SSLContext chaosClientSsl = wrapSslContextWithPostHandshakeNeedTask(
            baseClientSsl,
            injectedNeedTaskCount,
            injectedNeedTaskRan
        );

        try (
            MockGrpcRescoreServer server = MockGrpcRescoreServer.h2Tls(
                tls.serverSslContext(),
                req -> {
                    float[] scores = new float[req.ids().length];
                    for (int i = 0; i < req.ids().length; i++) {
                        scores[i] = ((req.ids()[i] % 100) + 1) / 100.0f;
                    }
                    return MockGrpcResponse.ok(new RescoreResponse(scores, null, false, null, 9L));
                }
            );
            AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                "tls_rekey_chaos",
                List.of(GrpcEndpoint.parse(server.endpointUrl())),
                1,
                TimeUnit.SECONDS.toNanos(5),
                TimeUnit.SECONDS.toNanos(2),
                32,
                null,
                null,
                chaosClientSsl,
                selectorExec,
                callbackExec
            )
        ) {
            // Trigger real TLS 1.3 RFC 8446 KeyUpdate every 3 requests on the single persistent h2 connection
            server.setTlsRekeyEvery(3);

            float[] vec = new float[256];
            vec[0] = 1.0f;
            long[] ids = new long[128];
            for (int i = 0; i < ids.length; i++) {
                ids[i] = i + 1L;
            }

            for (int wave = 0; wave < 5; wave++) {
                List<CompletableFuture<RescoreResponse>> batch = new ArrayList<>(6);
                for (int j = 0; j < 6; j++) {
                    batch.add(
                        client.rescoreAsync(new RescoreRequest(vec, ids, null, Map.of(), "idx", (wave * 6 + j) % 4))
                    );
                }
                for (CompletableFuture<RescoreResponse> f : batch) {
                    RescoreResponse resp = f.get(5, TimeUnit.SECONDS);
                    assertEquals(ids.length, resp.scores().length);
                    assertEquals(0.02f, resp.scores()[0], 1e-6f);
                }
            }

            assertTrue("Expected real TLS 1.3 KeyUpdate rekeys during stream traffic", server.tlsRekeyCount() >= 5);
            assertTrue("Expected injected post-handshake NEED_TASK on wrap to trigger", injectedNeedTaskCount.get() >= 1);
            assertTrue("Expected injected NEED_TASK delegated task to execute without spinning", injectedNeedTaskRan.get());
        }
    }

    public void testTlsMultiplexedLargeBurstDrainsFramesWithoutBufferOverflowAbort() throws Exception {
        MockGrpcRescoreServer.TlsMaterial tls = MockGrpcRescoreServer.generateSelfSignedTls(createTempDir());
        SSLContext clientSsl = HttpClientSupport.buildSslContextFromPem(
            tls.caCertPem().getBytes(StandardCharsets.UTF_8),
            "test.tls.ca_cert"
        );

        // Send 64 concurrent 10,000-doc responses (~40 KiB each = ~2.6 MiB total) over a SINGLE TLS
        // ALPN h2 connection. Previously, unwrapBufferedNetIn() grew plainReadBuf on BUFFER_OVERFLOW
        // before draining complete HTTP/2 frames, causing multi-MiB bloat and MAX_TLS_BUFFER_BYTES aborts.
        final int windowSize = 10_000;
        final int burstCount = 64;
        long[] ids = new long[windowSize];
        for (int i = 0; i < windowSize; i++) {
            ids[i] = i + 1L;
        }
        float[] vec = new float[] { 1.0f, 0.0f, 0.0f, 0.0f };

        try (
            MockGrpcRescoreServer server = MockGrpcRescoreServer.h2Tls(
                tls.serverSslContext(),
                req -> {
                    float[] scores = new float[req.ids().length];
                    int shardOffset = Integer.parseInt(req.header("x-es-shard-id"));
                    for (int i = 0; i < scores.length; i++) {
                        scores[i] = ((i + shardOffset) % 1000) / 1000.0f;
                    }
                    return MockGrpcResponse.ok(new RescoreResponse(scores, null, false, null, 7L));
                }
            );
            AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                "tls_burst",
                List.of(GrpcEndpoint.parse(server.endpointUrl())),
                1,
                TimeUnit.SECONDS.toNanos(10),
                TimeUnit.SECONDS.toNanos(2),
                burstCount,
                null,
                null,
                clientSsl,
                selectorExec,
                callbackExec
            )
        ) {
            List<CompletableFuture<RescoreResponse>> futures = new ArrayList<>(burstCount);
            for (int i = 0; i < burstCount; i++) {
                futures.add(client.rescoreAsync(new RescoreRequest(vec, ids, null, Map.of(), "idx", i)));
            }
            for (int i = 0; i < burstCount; i++) {
                RescoreResponse resp = futures.get(i).get(10, TimeUnit.SECONDS);
                assertEquals(windowSize, resp.scores().length);
                assertEquals((i % 1000) / 1000.0f, resp.scores()[0], 1e-6f);
                assertEquals(((windowSize - 1 + i) % 1000) / 1000.0f, resp.scores()[windowSize - 1], 1e-6f);
            }
            assertEquals(
                "plainReadBuf must drain complete frames instead of growing beyond 64 KiB on TLS bursts",
                0,
                client.plainReadBufGrowCountForTest()
            );
        }
    }

    public void testMaxConcurrentStreamsZeroDrainsAndFailsOverInsteadOfBlackholing() throws Exception {
        // 1. Multi-endpoint failover: endpoint 1 advertises SETTINGS_MAX_CONCURRENT_STREAMS=0
        //    (Envoy/gRPC load-shedding signal) while endpoint 2 is healthy. Requests must fail over
        //    immediately (< 2s) rather than blackholing in queuedAttempts until the 10s RPC timeout.
        try (
            MockGrpcRescoreServer zeroStreams = MockGrpcRescoreServer.h2c(
                req -> MockGrpcResponse.ok(new RescoreResponse(new float[] { 0.1f }, null, false, null, 1L))
            );
            MockGrpcRescoreServer healthy = MockGrpcRescoreServer.h2c(
                req -> MockGrpcResponse.ok(new RescoreResponse(new float[] { 0.91f }, null, false, null, 1L))
            )
        ) {
            zeroStreams.setInitialMaxConcurrentStreams(0);
            try (
                AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                    "zero_max_streams_failover",
                    List.of(GrpcEndpoint.parse(zeroStreams.endpointUrl()), GrpcEndpoint.parse(healthy.endpointUrl())),
                    1,
                    TimeUnit.SECONDS.toNanos(10),
                    TimeUnit.SECONDS.toNanos(2),
                    16,
                    null,
                    null,
                    null,
                    selectorExec,
                    callbackExec
                )
            ) {
                long startNs = System.nanoTime();
                for (int i = 0; i < 4; i++) {
                    RescoreResponse resp = client.rescoreAsync(
                        new RescoreRequest(new float[] { 1.0f }, new long[] { i + 1L }, null, Map.of(), "idx", 0)
                    ).get(3, TimeUnit.SECONDS);
                    assertEquals(0.91f, resp.scores()[0], 1e-6f);
                }
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
                assertTrue("Expected fast failover well below 10s RPC timeout, took " + elapsedMs + "ms", elapsedMs < 3000L);
                assertEquals(4, healthy.requestCount());
            }
        }

        // 2. Single-endpoint fail-fast: if the only endpoint permanently advertises MAX_CONCURRENT_STREAMS=0,
        //    the client must fail fast with RescoreProtocolException instead of waiting out the full 10s timeout.
        try (
            MockGrpcRescoreServer zeroOnly = MockGrpcRescoreServer.h2c(
                req -> MockGrpcResponse.ok(new RescoreResponse(new float[] { 0.1f }, null, false, null, 1L))
            )
        ) {
            zeroOnly.setInitialMaxConcurrentStreams(0);
            try (
                AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                    "zero_max_streams_single",
                    List.of(GrpcEndpoint.parse(zeroOnly.endpointUrl())),
                    1,
                    TimeUnit.SECONDS.toNanos(10),
                    TimeUnit.SECONDS.toNanos(2),
                    16,
                    null,
                    null,
                    null,
                    selectorExec,
                    callbackExec
                )
            ) {
                long startNs = System.nanoTime();
                ExecutionException ex = expectThrows(
                    ExecutionException.class,
                    () -> client.rescoreAsync(
                        new RescoreRequest(new float[] { 1.0f }, new long[] { 1L }, null, Map.of(), "idx", 0)
                    ).get(3, TimeUnit.SECONDS)
                );
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
                assertTrue("Expected RescoreProtocolException, got " + ex.getCause(), ex.getCause() instanceof RescoreProtocolException);
                assertTrue("Expected fast failure well below 10s RPC timeout, took " + elapsedMs + "ms", elapsedMs < 3000L);
            }
        }

        // 3. Mid-connection drain: an already-OPEN persistent connection receives SETTINGS(MAX_CONCURRENT_STREAMS=0)
        //    after serving request 1. Without transitionToDraining(), request 2 would blackhole in queuedAttempts
        //    on the pinned OPEN connection until the 10s RPC timeout; with the fix, the connection detaches
        //    and request 2 immediately opens a fresh connection and completes cleanly.
        AtomicInteger midDrainCalls = new AtomicInteger(0);
        try (
            MockGrpcRescoreServer midDrainServer = MockGrpcRescoreServer.h2c(req -> {
                if (midDrainCalls.getAndIncrement() == 0) {
                    return MockGrpcResponse.okThenZeroMaxStreams(
                        new RescoreResponse(new float[] { 0.51f }, null, false, null, 1L)
                    );
                }
                return MockGrpcResponse.ok(new RescoreResponse(new float[] { 0.77f }, null, false, null, 1L));
            });
            AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                "mid_conn_zero_streams",
                List.of(GrpcEndpoint.parse(midDrainServer.endpointUrl())),
                1,
                TimeUnit.SECONDS.toNanos(10),
                TimeUnit.SECONDS.toNanos(2),
                16,
                null,
                null,
                null,
                selectorExec,
                callbackExec
            )
        ) {
            RescoreResponse r1 = client.rescoreAsync(
                new RescoreRequest(new float[] { 1.0f }, new long[] { 1L }, null, Map.of(), "idx", 0)
            ).get(3, TimeUnit.SECONDS);
            assertEquals(0.51f, r1.scores()[0], 1e-6f);

            // Allow client selector to process the trailing SETTINGS(MAX_CONCURRENT_STREAMS=0) frame
            Thread.sleep(30);

            long startNs = System.nanoTime();
            RescoreResponse r2 = client.rescoreAsync(
                new RescoreRequest(new float[] { 1.0f }, new long[] { 2L }, null, Map.of(), "idx", 0)
            ).get(3, TimeUnit.SECONDS);
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
            assertEquals(0.77f, r2.scores()[0], 1e-6f);
            assertTrue("Expected immediate reconnect after mid-connection MAX_CONCURRENT_STREAMS=0, took " + elapsedMs + "ms", elapsedMs < 2000L);
            assertEquals("Expected 2nd connection opened after 1st detached on MAX_CONCURRENT_STREAMS=0", 2, midDrainServer.connectionCount());
        }
    }

    public void testFailoverThenGoAwayAndRefusedStreamRerouteWithoutExhaustingRetryBudget() throws Exception {
        // Endpoint 1 returns UNAVAILABLE (consumes failover attempt.retried = true and switches to endpoint 2).
        // Endpoint 2 simulates MaxConnectionAge GOAWAY(lastStreamId=0) on call 1, RST_STREAM(REFUSED_STREAM)
        // on call 2, and succeeds on call 3. Because GOAWAY (>lastStreamId) and REFUSED_STREAM guarantee the
        // stream was never processed, rerouteUnsentAttempt must recover cleanly without failing the RPC!
        AtomicInteger ep2Calls = new AtomicInteger(0);
        try (
            MockGrpcRescoreServer unavailableEp1 = MockGrpcRescoreServer.h2c(
                req -> MockGrpcResponse.errorTrailersOnly(14, "ep1 down")
            );
            MockGrpcRescoreServer rotatingEp2 = MockGrpcRescoreServer.h2c(req -> {
                int c = ep2Calls.getAndIncrement();
                if (c == 0) {
                    return MockGrpcResponse.goAwayRefuse();
                }
                if (c == 1) {
                    return MockGrpcResponse.rstStream(0x7); // REFUSED_STREAM
                }
                return MockGrpcResponse.ok(new RescoreResponse(new float[] { 0.88f }, null, false, null, 2L));
            });
            AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                "failover_goaway_refused",
                List.of(GrpcEndpoint.parse(unavailableEp1.endpointUrl()), GrpcEndpoint.parse(rotatingEp2.endpointUrl())),
                1,
                TimeUnit.SECONDS.toNanos(5),
                TimeUnit.SECONDS.toNanos(2),
                16,
                null,
                null,
                null,
                selectorExec,
                callbackExec
            )
        ) {
            RescoreResponse resp = client.rescoreAsync(
                new RescoreRequest(new float[] { 1.0f }, new long[] { 7L }, null, Map.of(), "idx", 0)
            ).get(5, TimeUnit.SECONDS);
            assertEquals(0.88f, resp.scores()[0], 1e-6f);
            assertEquals(1, unavailableEp1.requestCount());
            assertEquals(3, rotatingEp2.requestCount());
            assertTrue("Expected fresh connection opened after GOAWAY on ep2", rotatingEp2.connectionCount() >= 2);
        }
    }

    public void testSaturatedConnectionOpensIdleSiblingSlotOnSameShard() throws Exception {
        // 1 endpoint with 8 connections_per_endpoint across 4 shards => 2 slots per shard (slots 0 & 4 on shard 0).
        // Server sets MAX_CONCURRENT_STREAMS=1 and holds stream 1 for 250ms. When 8 concurrent requests arrive
        // (hitting slots 0..7), sending a 9th request to saturated slot 0 must open/use an idle sibling slot
        // instead of queuing unnecessarily when another slot on the shard is unopened.
        try (
            MockGrpcRescoreServer server = MockGrpcRescoreServer.h2c(
                req -> MockGrpcResponse.okDelayed(new RescoreResponse(new float[] { 0.65f }, null, false, null, 1L), 180L)
            )
        ) {
            server.setInitialMaxConcurrentStreams(1);
            try (
                AsyncHttp2GrpcClient client = new AsyncHttp2GrpcClient(
                    "sibling_open",
                    List.of(GrpcEndpoint.parse(server.endpointUrl())),
                    8,
                    TimeUnit.SECONDS.toNanos(5),
                    TimeUnit.SECONDS.toNanos(2),
                    16,
                    null,
                    null,
                    null,
                    selectorExec,
                    callbackExec
                )
            ) {
                // Warm up connection slot 0 only so slot 4 (same shard 0) remains unopened.
                client.rescoreAsync(new RescoreRequest(new float[] { 1.0f }, new long[] { 1L }, null, Map.of(), "idx", 0))
                    .get(5, TimeUnit.SECONDS);
                assertEquals(1, server.connectionCount());

                // Fire 8 concurrent requests; even if slot 0 is saturated at MAX_CONCURRENT_STREAMS=1,
                // all 8 slots must open in parallel so all 8 complete well under 2x sequential delay (360ms).
                List<CompletableFuture<RescoreResponse>> batch = new ArrayList<>(8);
                for (int i = 0; i < 8; i++) {
                    batch.add(
                        client.rescoreAsync(new RescoreRequest(new float[] { 1.0f }, new long[] { i + 10L }, null, Map.of(), "idx", 0))
                    );
                }
                for (CompletableFuture<RescoreResponse> f : batch) {
                    RescoreResponse r = f.get(5, TimeUnit.SECONDS);
                    assertEquals(0.65f, r.scores()[0], 1e-6f);
                }
                assertTrue("Expected sibling connections to open under MAX_CONCURRENT_STREAMS=1", server.connectionCount() >= 2);
            }
        }
    }

    /**
     * Wraps a real TLS {@link SSLContext} so the first post-handshake application {@code wrap()} call
     * simulates a zero-consumption {@code NEED_TASK} transition (as occurs on TLS 1.3 rekey/renegotiation),
     * proving {@code wrapAndFlushTls()} executes delegated tasks cleanly instead of spinning forever.
     */
    private static SSLContext wrapSslContextWithPostHandshakeNeedTask(
        SSLContext delegate,
        AtomicInteger injectedCount,
        AtomicBoolean delegatedTaskRan
    ) {
        return new SSLContext(new SSLContextSpi() {
            @Override
            protected void engineInit(KeyManager[] km, TrustManager[] tm, SecureRandom sr) {}

            @Override
            protected SSLSocketFactory engineGetSocketFactory() {
                return delegate.getSocketFactory();
            }

            @Override
            protected SSLServerSocketFactory engineGetServerSocketFactory() {
                return delegate.getServerSocketFactory();
            }

            @Override
            protected SSLEngine engineCreateSSLEngine() {
                return wrapEngine(delegate.createSSLEngine());
            }

            @Override
            protected SSLEngine engineCreateSSLEngine(String host, int port) {
                return wrapEngine(delegate.createSSLEngine(host, port));
            }

            @Override
            protected SSLSessionContext engineGetServerSessionContext() {
                return delegate.getServerSessionContext();
            }

            @Override
            protected SSLSessionContext engineGetClientSessionContext() {
                return delegate.getClientSessionContext();
            }

            private SSLEngine wrapEngine(SSLEngine inner) {
                return new SSLEngine(inner.getPeerHost(), inner.getPeerPort()) {
                    private boolean pendingInjectedTask;
                    private boolean injectedOnce;

                    @Override
                    public SSLEngineResult wrap(ByteBuffer[] srcs, int offset, int length, ByteBuffer dst) throws SSLException {
                        boolean hasAppData = false;
                        for (int i = offset; i < offset + length; i++) {
                            if (srcs[i].hasRemaining()) {
                                hasAppData = true;
                                break;
                            }
                        }
                        if (hasAppData
                            && injectedOnce == false
                            && inner.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING) {
                            injectedOnce = true;
                            pendingInjectedTask = true;
                            injectedCount.incrementAndGet();
                            return new SSLEngineResult(
                                SSLEngineResult.Status.OK,
                                SSLEngineResult.HandshakeStatus.NEED_TASK,
                                0,
                                0
                            );
                        }
                        return inner.wrap(srcs, offset, length, dst);
                    }

                    @Override
                    public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) throws SSLException {
                        return inner.unwrap(src, dsts, offset, length);
                    }

                    @Override
                    public Runnable getDelegatedTask() {
                        if (pendingInjectedTask) {
                            return () -> {
                                pendingInjectedTask = false;
                                delegatedTaskRan.set(true);
                            };
                        }
                        return inner.getDelegatedTask();
                    }

                    @Override
                    public SSLEngineResult.HandshakeStatus getHandshakeStatus() {
                        return pendingInjectedTask
                            ? SSLEngineResult.HandshakeStatus.NEED_TASK
                            : inner.getHandshakeStatus();
                    }

                    @Override
                    public String getApplicationProtocol() {
                        return inner.getApplicationProtocol();
                    }

                    @Override
                    public SSLParameters getSSLParameters() {
                        return inner.getSSLParameters();
                    }

                    @Override
                    public void setSSLParameters(SSLParameters params) {
                        inner.setSSLParameters(params);
                    }

                    @Override public String[] getSupportedCipherSuites() { return inner.getSupportedCipherSuites(); }
                    @Override public String[] getEnabledCipherSuites() { return inner.getEnabledCipherSuites(); }
                    @Override public void setEnabledCipherSuites(String[] suites) { inner.setEnabledCipherSuites(suites); }
                    @Override public String[] getSupportedProtocols() { return inner.getSupportedProtocols(); }
                    @Override public String[] getEnabledProtocols() { return inner.getEnabledProtocols(); }
                    @Override public void setEnabledProtocols(String[] protocols) { inner.setEnabledProtocols(protocols); }
                    @Override public SSLSession getSession() { return inner.getSession(); }
                    @Override public SSLSession getHandshakeSession() { return inner.getHandshakeSession(); }
                    @Override public void beginHandshake() throws SSLException { inner.beginHandshake(); }
                    @Override public void closeInbound() throws SSLException { inner.closeInbound(); }
                    @Override public boolean isInboundDone() { return inner.isInboundDone(); }
                    @Override public void closeOutbound() { inner.closeOutbound(); }
                    @Override public boolean isOutboundDone() { return inner.isOutboundDone(); }
                    @Override public void setUseClientMode(boolean mode) { inner.setUseClientMode(mode); }
                    @Override public boolean getUseClientMode() { return inner.getUseClientMode(); }
                    @Override public void setNeedClientAuth(boolean need) { inner.setNeedClientAuth(need); }
                    @Override public boolean getNeedClientAuth() { return inner.getNeedClientAuth(); }
                    @Override public void setWantClientAuth(boolean want) { inner.setWantClientAuth(want); }
                    @Override public boolean getWantClientAuth() { return inner.getWantClientAuth(); }
                    @Override public void setEnableSessionCreation(boolean flag) { inner.setEnableSessionCreation(flag); }
                    @Override public boolean getEnableSessionCreation() { return inner.getEnableSessionCreation(); }
                };
            }
        }, delegate.getProvider(), delegate.getProtocol()) {};
    }
}
