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

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

/**
 * Lightweight local HTTP mock Qdrant server backed by JDK's {@link HttpServer}.
 */
public final class MockQdrantServer implements AutoCloseable {

    public record RecordedRequest(String method, String path, String query, Headers headers, String body) {
        public String header(String name) {
            return headers.getFirst(name);
        }
    }

    public record MockResponse(int statusCode, byte[] body, Map<String, String> headers) {
        public static MockResponse okJson(String json) {
            return new MockResponse(200, json.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/json"));
        }

        public static MockResponse statusJson(int statusCode, String json) {
            return new MockResponse(statusCode, json.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/json"));
        }
    }

    public record TlsMaterial(SSLContext serverSslContext, String caCertPem) {}

    private final HttpServer server;
    private final ExecutorService executor;
    private final String scheme;
    private final int port;
    private final CopyOnWriteArrayList<RecordedRequest> requests = new CopyOnWriteArrayList<>();
    private final AtomicInteger requestCount = new AtomicInteger();

    private MockQdrantServer(
        HttpServer server,
        String scheme,
        ExecutorService executor,
        Function<RecordedRequest, MockResponse> handler
    ) {
        this.server = server;
        this.scheme = scheme;
        this.executor = executor;
        this.port = server.getAddress().getPort();
        server.createContext("/", exchange -> handle(exchange, handler));
        server.setExecutor(executor);
        server.start();
    }

    public static MockQdrantServer http(Function<RecordedRequest, MockResponse> handler) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        ExecutorService exec = Executors.newCachedThreadPool();
        return new MockQdrantServer(server, "http", exec, handler);
    }

    public static MockQdrantServer https(SSLContext sslContext, Function<RecordedRequest, MockResponse> handler) throws IOException {
        HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(sslContext));
        ExecutorService exec = Executors.newCachedThreadPool();
        return new MockQdrantServer(server, "https", exec, handler);
    }

    public static TlsMaterial generateSelfSignedTls(Path tempDir) throws Exception {
        Path ksFile = tempDir.resolve("qdrant-test.p12");
        Path certFile = tempDir.resolve("qdrant-test.pem");
        String password = "changeit";
        String keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();

        Process gen = new ProcessBuilder(
            keytool,
            "-genkeypair",
            "-alias",
            "qdrant",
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
            "qdrant",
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

    private void handle(HttpExchange exchange, Function<RecordedRequest, MockResponse> handler) throws IOException {
        try (exchange) {
            byte[] reqBytes = exchange.getRequestBody().readAllBytes();
            String body = new String(reqBytes, StandardCharsets.UTF_8);
            RecordedRequest recorded = new RecordedRequest(
                exchange.getRequestMethod(),
                exchange.getRequestURI().getPath(),
                exchange.getRequestURI().getRawQuery(),
                exchange.getRequestHeaders(),
                body
            );
            requests.add(recorded);
            requestCount.incrementAndGet();

            MockResponse resp = handler.apply(recorded);
            for (Map.Entry<String, String> e : resp.headers().entrySet()) {
                exchange.getResponseHeaders().add(e.getKey(), e.getValue());
            }
            exchange.sendResponseHeaders(resp.statusCode(), resp.body().length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(resp.body());
            }
        }
    }

    public String baseUrl() {
        return scheme + "://127.0.0.1:" + port;
    }

    public int requestCount() {
        return requestCount.get();
    }

    public RecordedRequest lastRequest() {
        return requests.isEmpty() ? null : requests.get(requests.size() - 1);
    }

    public void resetRecorded() {
        requests.clear();
        requestCount.set(0);
    }

    public static String queryResponseJson(long[] ids, double[] rawScores) {
        return queryResponseJson(ids, rawScores, null);
    }

    public static String queryResponseJson(long[] ids, double[] rawScores, String payloadIdField) {
        StringBuilder sb = new StringBuilder(256);
        sb.append("{\"result\":{\"points\":[");
        for (int i = 0; i < ids.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append("{\"id\":");
            if (payloadIdField != null) {
                sb.append("\"uuid-").append(ids[i]).append("\",\"version\":0,\"score\":")
                    .append(String.format(Locale.ROOT, "%.8f", rawScores[i]))
                    .append(",\"payload\":{\"").append(payloadIdField).append("\":").append(ids[i]).append("}}");
            } else {
                sb.append(ids[i]).append(",\"version\":0,\"score\":")
                    .append(String.format(Locale.ROOT, "%.8f", rawScores[i]))
                    .append('}');
            }
        }
        sb.append("]},\"status\":\"ok\",\"time\":0.001}");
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
