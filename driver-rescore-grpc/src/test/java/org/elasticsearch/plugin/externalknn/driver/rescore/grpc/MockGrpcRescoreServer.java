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

import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugin.externalknn.rescore.model.ParamValue;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;

/**
 * Lightweight zero-dependency RFC 9113 HTTP/2 gRPC mock server for unit &amp; ES integration tests.
 * Supports plaintext {@code h2c} and TLS ALPN {@code h2}, Huffman-encoded response headers,
 * {@code CONTINUATION} frames, Trailers-Only errors, {@code PING}, {@code GOAWAY}, and {@code RST_STREAM}.
 */
public final class MockGrpcRescoreServer implements AutoCloseable {

    private static final byte[] CLIENT_PREFACE = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII);

    public record DecodedRequest(
        float[] queryVector,
        long[] ids,
        float[] docScores,
        Map<String, ParamValue> params,
        Map<String, String> headers
    ) {
        @Nullable
        public String header(String name) {
            return headers.get(name.toLowerCase(Locale.ROOT));
        }
    }

    public record MockGrpcResponse(
        int grpcStatus,
        @Nullable String grpcMessage,
        @Nullable RescoreResponse body,
        long delayMs,
        boolean trailersOnly,
        boolean useHuffmanHeaders,
        boolean splitContinuation,
        boolean sendGoAwayBefore,
        boolean sendPingBefore,
        int rstStreamErrorCode,
        boolean sendZeroMaxStreamsAfter
    ) {
        public static MockGrpcResponse ok(RescoreResponse body) {
            return new MockGrpcResponse(0, null, body, 0L, false, false, false, false, false, -1, false);
        }

        public static MockGrpcResponse okDelayed(RescoreResponse body, long delayMs) {
            return new MockGrpcResponse(0, null, body, delayMs, false, false, false, false, false, -1, false);
        }

        public static MockGrpcResponse okThenZeroMaxStreams(RescoreResponse body) {
            return new MockGrpcResponse(0, null, body, 0L, false, false, false, false, false, -1, true);
        }

        public static MockGrpcResponse okHuffmanContinuation(RescoreResponse body) {
            return new MockGrpcResponse(0, null, body, 0L, false, true, true, false, true, -1, false);
        }

        public static MockGrpcResponse errorTrailersOnly(int grpcStatus, String message) {
            return new MockGrpcResponse(grpcStatus, message, null, 0L, true, true, false, false, false, -1, false);
        }

        public static MockGrpcResponse errorWithHeaders(int grpcStatus, String message) {
            return new MockGrpcResponse(grpcStatus, message, null, 0L, false, false, false, false, false, -1, false);
        }

        public static MockGrpcResponse goAwayRefuse() {
            return new MockGrpcResponse(14, "going away", null, 0L, true, false, false, true, false, -1, false);
        }

        public static MockGrpcResponse rstStream(int h2ErrorCode) {
            return new MockGrpcResponse(14, null, null, 0L, false, false, false, false, false, h2ErrorCode, false);
        }
    }

    public record TlsMaterial(SSLContext serverSslContext, String caCertPem) {}

    private final ServerSocket serverSocket;
    private final String scheme;
    private final Function<DecodedRequest, MockGrpcResponse> handler;
    private final ExecutorService executor;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicInteger requestCount = new AtomicInteger(0);
    private final AtomicInteger pingAckCount = new AtomicInteger(0);
    private final AtomicInteger rstStreamReceivedCount = new AtomicInteger(0);
    private final AtomicInteger observedHeaderTableSize = new AtomicInteger(-1);
    private final AtomicInteger initialMaxConcurrentStreams = new AtomicInteger(128);
    private final AtomicInteger connectionCount = new AtomicInteger(0);
    private final AtomicInteger tlsRekeyEvery = new AtomicInteger(0);
    private final AtomicInteger tlsRekeyCount = new AtomicInteger(0);
    private final CopyOnWriteArrayList<DecodedRequest> recorded = new CopyOnWriteArrayList<>();

    private MockGrpcRescoreServer(ServerSocket serverSocket, String scheme, Function<DecodedRequest, MockGrpcResponse> handler) {
        this.serverSocket = serverSocket;
        this.scheme = scheme;
        this.handler = handler;
        this.executor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "mock-grpc-rescore-server");
            t.setDaemon(true);
            return t;
        });
        this.executor.execute(this::acceptLoop);
    }

    public static MockGrpcRescoreServer h2c(Function<DecodedRequest, MockGrpcResponse> handler) throws IOException {
        ServerSocket ss = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        return new MockGrpcRescoreServer(ss, "http", handler);
    }

    public static MockGrpcRescoreServer h2Tls(SSLContext sslContext, Function<DecodedRequest, MockGrpcResponse> handler)
        throws IOException {
        SSLServerSocket ss = (SSLServerSocket) sslContext.getServerSocketFactory().createServerSocket(0, 50, InetAddress.getLoopbackAddress());
        SSLParameters params = ss.getSSLParameters();
        params.setApplicationProtocols(new String[] { "h2" });
        ss.setSSLParameters(params);
        return new MockGrpcRescoreServer(ss, "https", handler);
    }

    public static TlsMaterial generateSelfSignedTls(Path tempDir) throws Exception {
        Path ksFile = tempDir.resolve("rescore-grpc-test.p12");
        Path certFile = tempDir.resolve("rescore-grpc-test.pem");
        String password = "changeit";
        String keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();

        Process gen = new ProcessBuilder(
            keytool, "-genkeypair", "-alias", "rescore", "-keyalg", "RSA", "-keysize", "2048",
            "-validity", "2", "-dname", "CN=127.0.0.1", "-ext", "SAN=IP:127.0.0.1,DNS:localhost",
            "-keystore", ksFile.toString(), "-storetype", "PKCS12", "-storepass", password, "-keypass", password
        ).redirectErrorStream(true).start();
        String genOut = new String(gen.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (gen.waitFor() != 0) {
            throw new IOException("keytool -genkeypair failed: " + genOut);
        }
        Process exp = new ProcessBuilder(
            keytool, "-exportcert", "-rfc", "-alias", "rescore",
            "-keystore", ksFile.toString(), "-storetype", "PKCS12", "-storepass", password, "-file", certFile.toString()
        ).redirectErrorStream(true).start();
        String expOut = new String(exp.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (exp.waitFor() != 0) {
            throw new IOException("keytool -exportcert failed: " + expOut);
        }
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream is = Files.newInputStream(ksFile)) {
            ks.load(is, password.toCharArray());
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, password.toCharArray());
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kmf.getKeyManagers(), null, null);
        String caPem = Files.readString(certFile, StandardCharsets.UTF_8);
        return new TlsMaterial(ctx, caPem);
    }

    public String endpointUrl() {
        return scheme + "://127.0.0.1:" + serverSocket.getLocalPort();
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    public int requestCount() {
        return requestCount.get();
    }

    public int pingAckCount() {
        return pingAckCount.get();
    }

    public int rstStreamReceivedCount() {
        return rstStreamReceivedCount.get();
    }

    public int observedHeaderTableSize() {
        return observedHeaderTableSize.get();
    }

    public void setInitialMaxConcurrentStreams(int maxStreams) {
        initialMaxConcurrentStreams.set(Math.max(0, maxStreams));
    }

    public int connectionCount() {
        return connectionCount.get();
    }

    public void setTlsRekeyEvery(int n) {
        tlsRekeyEvery.set(Math.max(0, n));
    }

    public int tlsRekeyCount() {
        return tlsRekeyCount.get();
    }

    public List<DecodedRequest> recordedRequests() {
        return List.copyOf(recorded);
    }

    public void resetCounts() {
        requestCount.set(0);
        pingAckCount.set(0);
        rstStreamReceivedCount.set(0);
        recorded.clear();
    }

    private void acceptLoop() {
        while (closed.get() == false) {
            try {
                Socket sock = serverSocket.accept();
                sock.setTcpNoDelay(true);
                executor.execute(() -> handleConnection(sock));
            } catch (IOException ex) {
                if (closed.get()) {
                    return;
                }
            }
        }
    }

    private void handleConnection(Socket sock) {
        connectionCount.incrementAndGet();
        try (Socket s = sock) {
            if (s instanceof SSLSocket ssl) {
                ssl.startHandshake();
            }
            DataInputStream in = new DataInputStream(s.getInputStream());
            OutputStream out = s.getOutputStream();
            Object writeLock = new Object();

            byte[] preface = new byte[CLIENT_PREFACE.length];
            in.readFully(preface);
            if (Arrays.equals(preface, CLIENT_PREFACE) == false) {
                return;
            }
            // Send server initial SETTINGS (MAX_CONCURRENT_STREAMS, INITIAL_WINDOW_SIZE=4MiB)
            // plus connection WINDOW_UPDATE so large multiplexed request bursts obey RFC 9113 flow control.
            synchronized (writeLock) {
                int maxStreams = initialMaxConcurrentStreams.get();
                byte[] settings = new byte[12];
                // SETTINGS_MAX_CONCURRENT_STREAMS (0x3)
                settings[1] = 0x3;
                settings[2] = (byte) (maxStreams >>> 24);
                settings[3] = (byte) (maxStreams >>> 16);
                settings[4] = (byte) (maxStreams >>> 8);
                settings[5] = (byte) maxStreams;
                // SETTINGS_INITIAL_WINDOW_SIZE (0x4) = 4 MiB
                int initWin = 4 * 1024 * 1024;
                settings[7] = 0x4;
                settings[8] = (byte) (initWin >>> 24);
                settings[9] = (byte) (initWin >>> 16);
                settings[10] = (byte) (initWin >>> 8);
                settings[11] = (byte) initWin;
                writeFrame(out, 0x4, 0, 0, settings);
                int connInc = (16 * 1024 * 1024) - 65_535;
                byte[] wu = new byte[] {
                    (byte) (connInc >>> 24),
                    (byte) (connInc >>> 16),
                    (byte) (connInc >>> 8),
                    (byte) connInc
                };
                writeFrame(out, 0x8, 0, 0, wu);
                out.flush();
            }

            Map<Integer, Map<String, String>> streamHeaders = new LinkedHashMap<>();
            Map<Integer, ByteArrayOutputStream> streamData = new LinkedHashMap<>();
            int contStream = -1;
            boolean contEndStream = false;
            ByteArrayOutputStream contBuf = new ByteArrayOutputStream();

            while (closed.get() == false) {
                int b0 = in.read();
                if (b0 < 0) {
                    return;
                }
                int b1 = in.readUnsignedByte();
                int b2 = in.readUnsignedByte();
                int len = (b0 << 16) | (b1 << 8) | b2;
                int type = in.readUnsignedByte();
                int flags = in.readUnsignedByte();
                int streamId = in.readInt() & 0x7FFF_FFFF;
                byte[] payload = new byte[len];
                if (len > 0) {
                    in.readFully(payload);
                }

                if (contStream != -1) {
                    contBuf.write(payload);
                    if ((flags & 0x4) != 0) {
                        int sid = contStream;
                        boolean endS = contEndStream;
                        byte[] hb = contBuf.toByteArray();
                        contStream = -1;
                        contBuf.reset();
                        onHeaders(sid, endS, hb, streamHeaders, streamData, s, out, writeLock);
                    }
                    continue;
                }

                switch (type) {
                    case 0x4 -> { // SETTINGS
                        if ((flags & 0x1) == 0) {
                            for (int i = 0; i + 5 < payload.length; i += 6) {
                                int id = ((payload[i] & 0xFF) << 8) | (payload[i + 1] & 0xFF);
                                int val = ((payload[i + 2] & 0xFF) << 24)
                                    | ((payload[i + 3] & 0xFF) << 16)
                                    | ((payload[i + 4] & 0xFF) << 8)
                                    | (payload[i + 5] & 0xFF);
                                if (id == 0x1) {
                                    observedHeaderTableSize.set(val);
                                }
                            }
                            synchronized (writeLock) {
                                writeFrame(out, 0x4, 0x1, 0, new byte[0]);
                                out.flush();
                            }
                        }
                    }
                    case 0x6 -> { // PING
                        if ((flags & 0x1) != 0) {
                            pingAckCount.incrementAndGet();
                        } else {
                            synchronized (writeLock) {
                                writeFrame(out, 0x6, 0x1, 0, payload);
                                out.flush();
                            }
                        }
                    }
                    case 0x3 -> { // RST_STREAM
                        rstStreamReceivedCount.incrementAndGet();
                        streamHeaders.remove(streamId);
                        streamData.remove(streamId);
                    }
                    case 0x1 -> { // HEADERS
                        boolean endStream = (flags & 0x1) != 0;
                        boolean endHeaders = (flags & 0x4) != 0;
                        if (endHeaders) {
                            onHeaders(streamId, endStream, payload, streamHeaders, streamData, s, out, writeLock);
                        } else {
                            contStream = streamId;
                            contEndStream = endStream;
                            contBuf.reset();
                            contBuf.write(payload);
                        }
                    }
                    case 0x0 -> { // DATA
                        if (len > 0) {
                            byte[] wu = new byte[] {
                                (byte) (len >>> 24),
                                (byte) (len >>> 16),
                                (byte) (len >>> 8),
                                (byte) len
                            };
                            synchronized (writeLock) {
                                writeFrame(out, 0x8, 0, 0, wu);
                                if ((flags & 0x1) == 0) {
                                    writeFrame(out, 0x8, 0, streamId, wu);
                                }
                                out.flush();
                            }
                        }
                        ByteArrayOutputStream buf = streamData.computeIfAbsent(streamId, k -> new ByteArrayOutputStream());
                        buf.write(payload);
                        if ((flags & 0x1) != 0) {
                            Map<String, String> hdrs = streamHeaders.remove(streamId);
                            byte[] rawData = streamData.remove(streamId).toByteArray();
                            dispatchStream(streamId, hdrs != null ? hdrs : Map.of(), rawData, s, out, writeLock);
                        }
                    }
                    default -> { /* WINDOW_UPDATE, PRIORITY, etc. */ }
                }
            }
        } catch (EOFException ignored) {
            // Normal close
        } catch (IOException ignored) {
            // Connection closed
        }
    }

    private void onHeaders(
        int streamId,
        boolean endStream,
        byte[] headerBlock,
        Map<Integer, Map<String, String>> streamHeaders,
        Map<Integer, ByteArrayOutputStream> streamData,
        Socket socket,
        OutputStream out,
        Object writeLock
    ) {
        List<HpackCodec.Header> decoded = HpackCodec.decodeHeaderBlock(headerBlock, 0, headerBlock.length);
        Map<String, String> map = new LinkedHashMap<>();
        for (HpackCodec.Header h : decoded) {
            map.put(h.name().toLowerCase(Locale.ROOT), h.value());
        }
        streamHeaders.put(streamId, map);
        if (endStream) {
            streamHeaders.remove(streamId);
            ByteArrayOutputStream data = streamData.remove(streamId);
            dispatchStream(streamId, map, data != null ? data.toByteArray() : new byte[0], socket, out, writeLock);
        }
    }

    private void dispatchStream(
        int streamId,
        Map<String, String> headers,
        byte[] lpmFrame,
        Socket socket,
        OutputStream out,
        Object writeLock
    ) {
        DecodedRequest decoded = decodeGrpcRequestFrame(lpmFrame, headers);
        int reqNum = requestCount.incrementAndGet();
        recorded.add(decoded);

        Runnable task = () -> {
            if (initialMaxConcurrentStreams.get() == 0) {
                try {
                    synchronized (writeLock) {
                        // RFC 9113 §5.1.2: reject streams exceeding advertised SETTINGS_MAX_CONCURRENT_STREAMS=0
                        byte[] rst = new byte[] { 0, 0, 0, 0x7 }; // REFUSED_STREAM
                        writeFrame(out, 0x3, 0, streamId, rst);
                        out.flush();
                    }
                } catch (IOException ignored) {}
                return;
            }
            MockGrpcResponse resp = handler.apply(decoded);
            if (resp.delayMs() > 0L) {
                try {
                    Thread.sleep(resp.delayMs());
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            try {
                synchronized (writeLock) {
                    int rekeyInterval = tlsRekeyEvery.get();
                    if (rekeyInterval > 0 && (reqNum % rekeyInterval) == 0 && socket instanceof SSLSocket sslSock) {
                        sslSock.startHandshake();
                        tlsRekeyCount.incrementAndGet();
                    }
                    if (resp.sendPingBefore()) {
                        writeFrame(out, 0x6, 0, 0, new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });
                        out.flush();
                    }
                    if (resp.sendGoAwayBefore()) {
                        byte[] goaway = new byte[8]; // lastStreamId = 0, error = NO_ERROR
                        writeFrame(out, 0x7, 0, 0, goaway);
                        out.flush();
                        return;
                    }
                    if (resp.rstStreamErrorCode() >= 0) {
                        int err = resp.rstStreamErrorCode();
                        byte[] rst = new byte[] { (byte) (err >>> 24), (byte) (err >>> 16), (byte) (err >>> 8), (byte) err };
                        writeFrame(out, 0x3, 0, streamId, rst);
                        out.flush();
                        return;
                    }
                    if (resp.trailersOnly()) {
                        byte[] hb = encodeServerHeaders(
                            List.of(
                                new HpackCodec.Header(":status", "200"),
                                new HpackCodec.Header("content-type", "application/grpc"),
                                new HpackCodec.Header("grpc-status", Integer.toString(resp.grpcStatus())),
                                new HpackCodec.Header("grpc-message", percentEncode(resp.grpcMessage() != null ? resp.grpcMessage() : ""))
                            ),
                            resp.useHuffmanHeaders()
                        );
                        writeHeadersOrContinuation(out, streamId, hb, true, resp.splitContinuation());
                        out.flush();
                        return;
                    }

                    byte[] respHdrs = encodeServerHeaders(
                        List.of(
                            new HpackCodec.Header(":status", "200"),
                            new HpackCodec.Header("content-type", "application/grpc")
                        ),
                        resp.useHuffmanHeaders()
                    );
                    writeHeadersOrContinuation(out, streamId, respHdrs, false, resp.splitContinuation());

                    if (resp.body() != null) {
                        byte[] data = encodeGrpcResponseFrame(resp.body());
                        int offset = 0;
                        while (offset < data.length || offset == 0) {
                            int chunk = Math.min(16_384, data.length - offset);
                            writeFrame(out, 0x0, 0, streamId, Arrays.copyOfRange(data, offset, offset + chunk));
                            offset += chunk;
                            if (data.length == 0) {
                                break;
                            }
                        }
                    }

                    List<HpackCodec.Header> trailers = resp.grpcMessage() != null
                        ? List.of(
                            new HpackCodec.Header("grpc-status", Integer.toString(resp.grpcStatus())),
                            new HpackCodec.Header("grpc-message", percentEncode(resp.grpcMessage()))
                        )
                        : List.of(new HpackCodec.Header("grpc-status", Integer.toString(resp.grpcStatus())));
                    byte[] trailerBlock = encodeServerHeaders(trailers, resp.useHuffmanHeaders());
                    writeHeadersOrContinuation(out, streamId, trailerBlock, true, resp.splitContinuation());
                    if (resp.sendZeroMaxStreamsAfter()) {
                        byte[] zeroSettings = new byte[6];
                        zeroSettings[1] = 0x3; // SETTINGS_MAX_CONCURRENT_STREAMS = 0
                        writeFrame(out, 0x4, 0, 0, zeroSettings);
                    }
                    out.flush();
                }
            } catch (IOException ignored) {
                // Client disconnected or cancelled
            }
        };
        try {
            executor.execute(task);
        } catch (RejectedExecutionException ignored) {
            // Mock server is shutting down concurrently with in-flight frames
        }
    }

    private static void writeHeadersOrContinuation(
        OutputStream out,
        int streamId,
        byte[] block,
        boolean endStream,
        boolean split
    ) throws IOException {
        int baseFlags = endStream ? 0x1 : 0x0;
        if (split && block.length >= 6) {
            int mid = block.length / 2;
            writeFrame(out, 0x1, baseFlags, streamId, Arrays.copyOfRange(block, 0, mid));
            writeFrame(out, 0x9, 0x4, streamId, Arrays.copyOfRange(block, mid, block.length));
        } else {
            writeFrame(out, 0x1, baseFlags | 0x4, streamId, block);
        }
    }

    private static byte[] encodeServerHeaders(List<HpackCodec.Header> headers, boolean huffman) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(128);
        for (HpackCodec.Header h : headers) {
            if (":status".equals(h.name()) && "200".equals(h.value())) {
                out.write(0x88); // indexed static 8
                continue;
            }
            out.write(0x00); // literal without indexing, new name
            writeHpackString(out, h.name(), huffman);
            writeHpackString(out, h.value(), huffman);
        }
        return out.toByteArray();
    }

    private static void writeHpackString(ByteArrayOutputStream out, String s, boolean huffman) {
        byte[] raw = s.getBytes(StandardCharsets.ISO_8859_1);
        byte[] encoded = huffman ? HpackCodec.encodeHuffman(raw) : raw;
        int flag = huffman ? 0x80 : 0x00;
        int len = encoded.length;
        if (len < 127) {
            out.write(flag | len);
        } else {
            out.write(flag | 127);
            int rem = len - 127;
            while (rem >= 128) {
                out.write((rem & 0x7F) | 0x80);
                rem >>>= 7;
            }
            out.write(rem);
        }
        out.writeBytes(encoded);
    }

    private static void writeFrame(OutputStream out, int type, int flags, int streamId, byte[] payload) throws IOException {
        int len = payload.length;
        byte[] hdr = new byte[9];
        hdr[0] = (byte) (len >>> 16);
        hdr[1] = (byte) (len >>> 8);
        hdr[2] = (byte) len;
        hdr[3] = (byte) type;
        hdr[4] = (byte) flags;
        hdr[5] = (byte) ((streamId >>> 24) & 0x7F);
        hdr[6] = (byte) (streamId >>> 16);
        hdr[7] = (byte) (streamId >>> 8);
        hdr[8] = (byte) streamId;
        out.write(hdr);
        if (len > 0) {
            out.write(payload);
        }
    }

    public static byte[] encodeGrpcResponseFrame(RescoreResponse response) {
        ByteArrayOutputStream proto = new ByteArrayOutputStream(256);
        float[] scores = response.scores();
        if (scores.length > 0) {
            writeVarint(proto, (1 << 3) | 2);
            writeVarint(proto, scores.length * 4L);
            for (float s : scores) {
                int bits = Float.floatToRawIntBits(s);
                proto.write(bits & 0xFF);
                proto.write((bits >>> 8) & 0xFF);
                proto.write((bits >>> 16) & 0xFF);
                proto.write((bits >>> 24) & 0xFF);
            }
        }
        int[] missing = response.missingIndices();
        if (missing.length > 0) {
            ByteArrayOutputStream packed = new ByteArrayOutputStream(missing.length * 2);
            for (int m : missing) {
                writeVarint(packed, m);
            }
            byte[] pb = packed.toByteArray();
            writeVarint(proto, (2 << 3) | 2);
            writeVarint(proto, pb.length);
            proto.writeBytes(pb);
        }
        if (response.partial()) {
            writeVarint(proto, (3 << 3));
            proto.write(1);
        }
        if (response.warning() != null && response.warning().isEmpty() == false) {
            byte[] wb = response.warning().getBytes(StandardCharsets.UTF_8);
            writeVarint(proto, (4 << 3) | 2);
            writeVarint(proto, wb.length);
            proto.writeBytes(wb);
        }
        if (response.engineTookUs() > 0L) {
            writeVarint(proto, (5 << 3));
            writeVarint(proto, response.engineTookUs());
        }
        byte[] body = proto.toByteArray();
        byte[] frame = new byte[5 + body.length];
        frame[0] = 0;
        frame[1] = (byte) (body.length >>> 24);
        frame[2] = (byte) (body.length >>> 16);
        frame[3] = (byte) (body.length >>> 8);
        frame[4] = (byte) body.length;
        System.arraycopy(body, 0, frame, 5, body.length);
        return frame;
    }

    public static DecodedRequest decodeGrpcRequestFrame(byte[] frame, Map<String, String> headers) {
        if (frame.length < 5) {
            return new DecodedRequest(new float[0], new long[0], new float[0], Map.of(), headers);
        }
        int msgLen = ((frame[1] & 0xFF) << 24) | ((frame[2] & 0xFF) << 16) | ((frame[3] & 0xFF) << 8) | (frame[4] & 0xFF);
        int pos = 5;
        int end = Math.min(frame.length, 5 + msgLen);

        float[] vec = new float[0];
        long[] ids = new long[0];
        float[] docScores = new float[0];
        Map<String, ParamValue> params = new LinkedHashMap<>();

        while (pos < end) {
            long[] tv = readVarint(frame, pos);
            int field = (int) (tv[0] >>> 3);
            int wt = (int) (tv[0] & 7L);
            pos = (int) tv[1];
            if (wt == 2) {
                long[] lv = readVarint(frame, pos);
                int subLen = (int) lv[0];
                pos = (int) lv[1];
                int subEnd = pos + subLen;
                switch (field) {
                    case 1 -> {
                        vec = new float[subLen / 4];
                        for (int i = 0; i < vec.length; i++) {
                            vec[i] = Float.intBitsToFloat(readFixed32(frame, pos + i * 4));
                        }
                    }
                    case 2 -> {
                        long[] buf = new long[32];
                        int n = 0;
                        int p = pos;
                        while (p < subEnd) {
                            long[] iv = readVarint(frame, p);
                            if (n == buf.length) buf = Arrays.copyOf(buf, buf.length * 2);
                            buf[n++] = iv[0];
                            p = (int) iv[1];
                        }
                        ids = Arrays.copyOf(buf, n);
                    }
                    case 3 -> {
                        docScores = new float[subLen / 4];
                        for (int i = 0; i < docScores.length; i++) {
                            docScores[i] = Float.intBitsToFloat(readFixed32(frame, pos + i * 4));
                        }
                    }
                    case 4 -> parseParamMapEntry(frame, pos, subEnd, params);
                    default -> {}
                }
                pos = subEnd;
            }
        }
        return new DecodedRequest(vec, ids, docScores, Map.copyOf(params), Map.copyOf(headers));
    }

    private static void parseParamMapEntry(byte[] buf, int pos, int end, Map<String, ParamValue> out) {
        String key = "";
        ParamValue val = null;
        while (pos < end) {
            long[] tv = readVarint(buf, pos);
            int field = (int) (tv[0] >>> 3);
            pos = (int) tv[1];
            long[] lv = readVarint(buf, pos);
            int len = (int) lv[0];
            pos = (int) lv[1];
            if (field == 1) {
                key = new String(buf, pos, len, StandardCharsets.UTF_8);
            } else if (field == 2) {
                val = parseParamValue(buf, pos, pos + len);
            }
            pos += len;
        }
        if (val != null) {
            out.put(key, val);
        }
    }

    private static ParamValue parseParamValue(byte[] buf, int pos, int end) {
        while (pos < end) {
            long[] tv = readVarint(buf, pos);
            int field = (int) (tv[0] >>> 3);
            int wt = (int) (tv[0] & 7L);
            pos = (int) tv[1];
            if (field == 1 && wt == 2) {
                long[] lv = readVarint(buf, pos);
                return ParamValue.ofString(new String(buf, (int) lv[1], (int) lv[0], StandardCharsets.UTF_8));
            } else if (field == 2 && wt == 0) {
                return ParamValue.ofInt64(readVarint(buf, pos)[0]);
            } else if (field == 3 && wt == 1) {
                long bits = (buf[pos] & 0xFFL)
                    | ((buf[pos + 1] & 0xFFL) << 8)
                    | ((buf[pos + 2] & 0xFFL) << 16)
                    | ((buf[pos + 3] & 0xFFL) << 24)
                    | ((buf[pos + 4] & 0xFFL) << 32)
                    | ((buf[pos + 5] & 0xFFL) << 40)
                    | ((buf[pos + 6] & 0xFFL) << 48)
                    | ((buf[pos + 7] & 0xFFL) << 56);
                return ParamValue.ofDouble(Double.longBitsToDouble(bits));
            } else if (field == 4 && wt == 0) {
                return ParamValue.ofBool(readVarint(buf, pos)[0] != 0L);
            }
        }
        return ParamValue.ofString("");
    }

    private static void writeVarint(ByteArrayOutputStream out, long v) {
        while ((v & ~0x7FL) != 0L) {
            out.write((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        out.write((int) v);
    }

    private static long[] readVarint(byte[] buf, int pos) {
        long res = 0L;
        int shift = 0;
        while (shift < 64) {
            int b = buf[pos++] & 0xFF;
            res |= ((long) (b & 0x7F)) << shift;
            if ((b & 0x80) == 0) {
                return new long[] { res, pos };
            }
            shift += 7;
        }
        return new long[] { res, pos };
    }

    private static int readFixed32(byte[] buf, int pos) {
        return (buf[pos] & 0xFF)
            | ((buf[pos + 1] & 0xFF) << 8)
            | ((buf[pos + 2] & 0xFF) << 16)
            | ((buf[pos + 3] & 0xFF) << 24);
    }

    private static String percentEncode(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        StringBuilder sb = new StringBuilder(bytes.length);
        for (byte b : bytes) {
            int ub = b & 0xFF;
            if (ub >= 0x20 && ub <= 0x7E && ub != '%') {
                sb.append((char) ub);
            } else {
                sb.append(String.format(Locale.ROOT, "%%%02X", ub));
            }
        }
        return sb.toString();
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            try {
                serverSocket.close();
            } catch (IOException ignored) {}
            executor.shutdownNow();
            try {
                executor.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
