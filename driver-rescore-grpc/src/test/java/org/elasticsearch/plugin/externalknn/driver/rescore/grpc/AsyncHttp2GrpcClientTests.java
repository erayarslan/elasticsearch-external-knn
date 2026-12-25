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
