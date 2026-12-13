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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

/**
 * Lightweight in-process HTTP mock server for Milvus v2 REST tests (zero third-party dependencies).
 */
public final class MockMilvusServer implements AutoCloseable {

    public record CapturedRequest(String method, String path, Map<String, String> headers, String body) {
        public String header(String name) {
            return headers.get(name.toLowerCase(Locale.ROOT));
        }
    }

    public record MockResponse(int status, String body, long delayMs) {
        public static MockResponse okJson(String json) {
            return new MockResponse(200, json, 0L);
        }

        public static MockResponse delayedOkJson(String json, long delayMs) {
            return new MockResponse(200, json, delayMs);
        }

        public static MockResponse statusJson(int status, String json) {
            return new MockResponse(status, json, 0L);
        }
    }

    public record TlsMaterial(SSLContext serverSslContext, String caCertPem) {}

    private final HttpServer server;
    private final String scheme;
    private final ExecutorService executor;
    private final AtomicInteger requests = new AtomicInteger(0);
    private final CopyOnWriteArrayList<CapturedRequest> recorded = new CopyOnWriteArrayList<>();

    private MockMilvusServer(HttpServer server, String scheme, Function<CapturedRequest, MockResponse> handler) {
        this.server = server;
        this.scheme = scheme;
        this.executor = Executors.newCachedThreadPool();
        this.server.setExecutor(executor);
        this.server.createContext("/", exchange -> handle(exchange, handler));
        this.server.start();
    }

    public static MockMilvusServer http(Function<CapturedRequest, MockResponse> handler) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        return new MockMilvusServer(server, "http", handler);
    }

    public static MockMilvusServer https(SSLContext sslContext, Function<CapturedRequest, MockResponse> handler) throws IOException {
        HttpsServer server = HttpsServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(sslContext));
        return new MockMilvusServer(server, "https", handler);
    }

    public static TlsMaterial generateSelfSignedTls(Path tempDir) throws Exception {
        Path ksFile = tempDir.resolve("milvus-test.p12");
        Path certFile = tempDir.resolve("milvus-test.pem");
        String password = "changeit";
        String keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();

        Process gen = new ProcessBuilder(
            keytool,
            "-genkeypair",
            "-alias",
            "milvus",
            "-keyalg",
            "RSA",
            "-keysize",
            "2048",
            "-validity",
            "2",
            "-dname",
            "CN=127.0.0.1",
            "-ext",
            "SAN=IP:127.0.0.1,DNS:localhost",
            "-keystore",
            ksFile.toString(),
            "-storetype",
            "PKCS12",
            "-storepass",
            password,
            "-keypass",
            password
        ).redirectErrorStream(true).start();
        String genOut = new String(gen.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (gen.waitFor() != 0) {
            throw new IOException("keytool -genkeypair failed: " + genOut);
        }

        Process exp = new ProcessBuilder(
            keytool,
            "-exportcert",
            "-rfc",
            "-alias",
            "milvus",
            "-keystore",
            ksFile.toString(),
            "-storetype",
            "PKCS12",
            "-storepass",
            password,
            "-file",
            certFile.toString()
        ).redirectErrorStream(true).start();
        String expOut = new String(exp.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (exp.waitFor() != 0) {
            throw new IOException("keytool -exportcert failed: " + expOut);
        }

        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(ksFile)) {
            ks.load(in, password.toCharArray());
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, password.toCharArray());
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(kmf.getKeyManagers(), null, null);
        return new TlsMaterial(sslContext, Files.readString(certFile, StandardCharsets.UTF_8));
    }

    private void handle(HttpExchange exchange, Function<CapturedRequest, MockResponse> handler) throws IOException {
        try {
            byte[] reqBytes = exchange.getRequestBody().readAllBytes();
            String body = new String(reqBytes, StandardCharsets.UTF_8);
            Map<String, String> headers = new ConcurrentHashMap<>();
            exchange.getRequestHeaders().forEach((k, v) -> {
                if (v != null && v.isEmpty() == false) {
                    headers.put(k.toLowerCase(Locale.ROOT), v.get(0));
                }
            });
            CapturedRequest captured = new CapturedRequest(
                exchange.getRequestMethod(),
                exchange.getRequestURI().toString(),
                headers,
                body
            );
            requests.incrementAndGet();
            recorded.add(captured);

            MockResponse resp = handler.apply(captured);
            if (resp.delayMs() > 0L) {
                try {
                    Thread.sleep(resp.delayMs());
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }
            byte[] out = resp.body().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(resp.status(), out.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(out);
            }
        } finally {
            exchange.close();
        }
    }

    public String baseUrl() {
        return scheme + "://127.0.0.1:" + server.getAddress().getPort();
    }

    public int requestCount() {
        return requests.get();
    }

    public CapturedRequest lastRequest() {
        return recorded.isEmpty() ? null : recorded.get(recorded.size() - 1);
    }

    public void resetRecorded() {
        requests.set(0);
        recorded.clear();
    }

    public static String searchResponseJson(long[] ids, double[] distances) {
        StringBuilder sb = new StringBuilder("{\"code\":0,\"cost\":0,\"data\":[");
        for (int i = 0; i < ids.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append("{\"id\":").append(ids[i]).append(",\"distance\":").append(distances[i]).append('}');
        }
        sb.append("],\"topks\":[").append(ids.length).append("]}");
        return sb.toString();
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
        try {
            executor.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }
}
