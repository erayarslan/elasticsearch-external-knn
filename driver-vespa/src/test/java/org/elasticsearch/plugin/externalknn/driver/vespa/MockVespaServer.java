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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

/**
 * Lightweight embedded HTTP/HTTPS mock Vespa stateless container server for unit and integration tests.
 */
public final class MockVespaServer implements Closeable {

    public record CapturedRequest(String method, String path, Map<String, List<String>> headers, String body) {
        public String header(String name) {
            for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
                if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(name)) {
                    return entry.getValue().isEmpty() ? null : entry.getValue().get(0);
                }
            }
            return null;
        }
    }

    public record MockResponse(int status, byte[] body, String contentType) {
        public static MockResponse okJson(String json) {
            return new MockResponse(200, json.getBytes(StandardCharsets.UTF_8), "application/json");
        }

        public static MockResponse statusJson(int status, String json) {
            return new MockResponse(status, json.getBytes(StandardCharsets.UTF_8), "application/json");
        }
    }

    public record TlsMaterial(SSLContext serverSslContext, String caCertPem) {}

    private final HttpServer server;
    private final ExecutorService executor;
    private final String scheme;
    private final int port;
    private final AtomicInteger requestCount = new AtomicInteger(0);
    private final CopyOnWriteArrayList<CapturedRequest> capturedRequests = new CopyOnWriteArrayList<>();

    private MockVespaServer(HttpServer server, String scheme, Function<CapturedRequest, MockResponse> handler) {
        this.server = server;
        this.scheme = scheme;
        this.port = server.getAddress().getPort();
        this.executor = Executors.newCachedThreadPool();
        this.server.setExecutor(executor);
        this.server.createContext("/search/", exchange -> handleExchange(exchange, handler));
        this.server.start();
    }

    public static MockVespaServer http(Function<CapturedRequest, MockResponse> handler) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        return new MockVespaServer(server, "http", handler);
    }

    public static MockVespaServer https(SSLContext sslContext, Function<CapturedRequest, MockResponse> handler) throws IOException {
        HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(sslContext));
        return new MockVespaServer(server, "https", handler);
    }

    private void handleExchange(HttpExchange exchange, Function<CapturedRequest, MockResponse> handler) throws IOException {
        try {
            requestCount.incrementAndGet();
            byte[] reqBytes;
            try (InputStream in = exchange.getRequestBody()) {
                reqBytes = in.readAllBytes();
            }
            Map<String, List<String>> headersCopy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            exchange.getRequestHeaders().forEach((k, v) -> headersCopy.put(k, List.copyOf(v)));
            CapturedRequest captured = new CapturedRequest(
                exchange.getRequestMethod(),
                exchange.getRequestURI().toString(),
                headersCopy,
                new String(reqBytes, StandardCharsets.UTF_8)
            );
            capturedRequests.add(captured);

            MockResponse resp = handler.apply(captured);
            byte[] respBytes = resp.body() != null ? resp.body() : new byte[0];
            exchange.getResponseHeaders().set("Content-Type", resp.contentType());
            exchange.sendResponseHeaders(resp.status(), respBytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(respBytes);
            }
        } finally {
            exchange.close();
        }
    }

    public String baseUrl() {
        return scheme + "://127.0.0.1:" + port;
    }

    public int port() {
        return port;
    }

    public int requestCount() {
        return requestCount.get();
    }

    public void resetCounts() {
        requestCount.set(0);
        capturedRequests.clear();
    }

    public List<CapturedRequest> capturedRequests() {
        return List.copyOf(capturedRequests);
    }

    public CapturedRequest lastRequest() {
        int size = capturedRequests.size();
        return size > 0 ? capturedRequests.get(size - 1) : null;
    }

    /**
     * Helper to build a realistic Vespa Search API JSON response with hits.
     */
    public static String searchResponseJson(long[] ids, double[] relevances, String idField) {
        return searchResponseJson(ids, relevances, idField, 100, false, null);
    }

    public static String searchResponseJson(
        long[] ids,
        double[] relevances,
        String idField,
        int coveragePct,
        boolean degradedTimeout,
        String errorSummary
    ) {
        StringBuilder sb = new StringBuilder(256);
        sb.append("{\"root\":{\"id\":\"toplevel\",\"relevance\":1.0,\"fields\":{\"totalCount\":")
            .append(ids.length)
            .append("},\"coverage\":{\"coverage\":")
            .append(coveragePct)
            .append(",\"documents\":1000");
        if (degradedTimeout) {
            sb.append(",\"degraded\":{\"timeout\":true,\"adaptive-timeout\":false,\"match-phase\":false,\"non-ideal-state\":false}");
        }
        sb.append("}");
        if (errorSummary != null) {
            sb.append(",\"errors\":[{\"code\":12,\"summary\":\"").append(errorSummary).append("\"}]");
        }
        sb.append(",\"children\":[");
        for (int i = 0; i < ids.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append("{\"id\":\"id:catalog:products::")
                .append(ids[i])
                .append("\",\"relevance\":")
                .append(relevances[i])
                .append(",\"fields\":{\"")
                .append(idField)
                .append("\":")
                .append(ids[i])
                .append("}}");
        }
        sb.append("]}}");
        return sb.toString();
    }

    /**
     * Generates a self-signed localhost/127.0.0.1 TLS certificate and PEM CA string using JDK's {@code keytool}.
     */
    public static TlsMaterial generateSelfSignedTls(Path tempDir) throws Exception {
        Path ksFile = tempDir.resolve("vespa-test.p12");
        Path certFile = tempDir.resolve("vespa-test.pem");
        String password = "changeit";
        String keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();

        Process gen = new ProcessBuilder(
            keytool,
            "-genkeypair",
            "-alias",
            "vespa",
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
            "vespa",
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
        String pem = Files.readString(certFile, StandardCharsets.UTF_8);
        return new TlsMaterial(sslContext, pem);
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
