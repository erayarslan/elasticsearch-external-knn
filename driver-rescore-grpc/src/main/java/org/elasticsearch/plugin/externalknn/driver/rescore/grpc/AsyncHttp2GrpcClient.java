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
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.GrpcRescoreSettings.GrpcEndpoint;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreRequest;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreProtocolException;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreValidationException;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;
import org.elasticsearch.tasks.TaskCancelledException;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLParameters;

/**
 * Pure-Java zero-dependency non-blocking HTTP/2 gRPC client (RFC 9113 + RFC 7541 stateless HPACK)
 * supporting plaintext {@code h2c} prior-knowledge and TLS ALPN {@code h2}, multi-selector I/O
 * sharding, async off-selector DNS resolution, zero-copy frame parsing, coalesced {@code HEADERS+DATA}
 * writes, off-selector Protobuf response decoding, persistent multiplexed connections per replica,
 * round-robin load balancing with 1 failover retry on transient/UNAVAILABLE failures,
 * {@code grpc-timeout} propagation, and immediate HTTP/2 {@code RST_STREAM} cancellation.
 */
public final class AsyncHttp2GrpcClient implements AutoCloseable {

    private static final Logger logger = LogManager.getLogger(AsyncHttp2GrpcClient.class);

    public static final String RESCORE_GRPC_PATH = "/externalknn.rescore.v1.RescoreEngine/Rescore";

    // HTTP/2 constants (RFC 9113)
    private static final byte[] CLIENT_PREFACE = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final ByteBuffer EMPTY_BYTE_BUFFER = ByteBuffer.allocate(0);
    private static final int FRAME_HEADER_LEN = 9;
    private static final int LOCAL_INITIAL_WINDOW_SIZE = 4 * 1024 * 1024;
    private static final int DEFAULT_WINDOW_SIZE = 65_535;
    private static final int WINDOW_UPDATE_THRESHOLD = LOCAL_INITIAL_WINDOW_SIZE / 2;
    private static final int LOCAL_MAX_FRAME_SIZE = 16_384;
    private static final int MAX_STREAM_ID = Integer.MAX_VALUE - 4;
    private static final int MAX_SELECTOR_SHARDS = 4;
    private static final int MAX_INITIAL_RESPONSE_PREALLOC = 64 * 1024;
    private static final int MAX_HEADER_BLOCK_BYTES = 128 * 1024;
    private static final int MAX_PENDING_WRITE_BUFFERS = 2048;
    private static final int MAX_TLS_BUFFER_BYTES = 2 * 1024 * 1024;
    private static final int MAX_TLS_READ_ITERATIONS_PER_TICK = 32;
    private static final int MAX_TLS_READ_BYTES_PER_TICK = 1024 * 1024;
    private static final int MAX_LOCAL_REROUTES = 2;
    private static final long MIN_RETRY_REMAINING_NANOS = TimeUnit.MILLISECONDS.toNanos(2);

    // Frame types
    private static final int TYPE_DATA = 0x0;
    private static final int TYPE_HEADERS = 0x1;
    private static final int TYPE_PRIORITY = 0x2;
    private static final int TYPE_RST_STREAM = 0x3;
    private static final int TYPE_SETTINGS = 0x4;
    private static final int TYPE_PUSH_PROMISE = 0x5;
    private static final int TYPE_PING = 0x6;
    private static final int TYPE_GOAWAY = 0x7;
    private static final int TYPE_WINDOW_UPDATE = 0x8;
    private static final int TYPE_CONTINUATION = 0x9;

    // Frame flags
    private static final int FLAG_END_STREAM = 0x1;
    private static final int FLAG_ACK = 0x1;
    private static final int FLAG_END_HEADERS = 0x4;
    private static final int FLAG_PADDED = 0x8;
    private static final int FLAG_PRIORITY = 0x20;

    // HTTP/2 error codes
    private static final int H2_ERR_FLOW_CONTROL = 0x3;
    private static final int H2_ERR_REFUSED_STREAM = 0x7;
    private static final int H2_ERR_CANCEL = 0x8;

    // gRPC status codes
    private static final int GRPC_OK = 0;
    private static final int GRPC_CANCELLED = 1;
    private static final int GRPC_UNKNOWN = 2;
    private static final int GRPC_INVALID_ARGUMENT = 3;
    private static final int GRPC_UNAVAILABLE = 14;

    private final String providerName;
    private final List<GrpcEndpoint> endpoints;
    private final int connectionsPerEndpoint;
    private final long timeoutNanos;
    private final long connectTimeoutNanos;
    private final int maxConcurrentRequests;
    @Nullable
    private final SSLContext sslContext;
    private final Executor callbackExecutor;
    @Nullable
    private final Semaphore dnsPermits;

    private final byte[][] endpointHeaderPrefixes;
    private final Semaphore concurrencyPermits;
    private final AtomicInteger endpointRr = new AtomicInteger(0);
    private final AtomicInteger[] endpointConnRr;
    private final AtomicInteger activeDispatches = new AtomicInteger(0);
    private final AtomicBoolean retired = new AtomicBoolean(false);
    private final AtomicBoolean drainCallbackFired = new AtomicBoolean(false);
    @Nullable
    private volatile Runnable onDrained;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicInteger plainReadBufGrowCount = new AtomicInteger(0);
    private final SelectorShard[] shards;

    public AsyncHttp2GrpcClient(
        String providerName,
        List<GrpcEndpoint> endpoints,
        int connectionsPerEndpoint,
        long timeoutNanos,
        long connectTimeoutNanos,
        int maxConcurrentRequests,
        @Nullable String authHeaderName,
        @Nullable String authHeaderValue,
        @Nullable SSLContext sslContext,
        Executor selectorExecutor,
        Executor callbackExecutor
    ) throws IOException {
        this(
            providerName,
            endpoints,
            connectionsPerEndpoint,
            timeoutNanos,
            connectTimeoutNanos,
            maxConcurrentRequests,
            authHeaderName,
            authHeaderValue,
            sslContext,
            selectorExecutor,
            callbackExecutor,
            null
        );
    }

    public AsyncHttp2GrpcClient(
        String providerName,
        List<GrpcEndpoint> endpoints,
        int connectionsPerEndpoint,
        long timeoutNanos,
        long connectTimeoutNanos,
        int maxConcurrentRequests,
        @Nullable String authHeaderName,
        @Nullable String authHeaderValue,
        @Nullable SSLContext sslContext,
        Executor selectorExecutor,
        Executor callbackExecutor,
        @Nullable Semaphore dnsPermits
    ) throws IOException {
        this.providerName = Objects.requireNonNull(providerName, "providerName must not be null");
        if (endpoints == null || endpoints.isEmpty()) {
            throw new IllegalArgumentException("endpoints must not be empty");
        }
        this.endpoints = List.copyOf(endpoints);
        this.connectionsPerEndpoint = Math.max(1, connectionsPerEndpoint);
        this.timeoutNanos = Math.max(TimeUnit.MILLISECONDS.toNanos(1), timeoutNanos);
        this.connectTimeoutNanos = Math.max(TimeUnit.MILLISECONDS.toNanos(100), connectTimeoutNanos);
        this.maxConcurrentRequests = Math.max(1, maxConcurrentRequests);
        this.sslContext = sslContext;
        this.callbackExecutor = Objects.requireNonNull(callbackExecutor, "callbackExecutor must not be null");
        this.dnsPermits = dnsPermits;
        this.concurrencyPermits = new Semaphore(this.maxConcurrentRequests);

        String normalizedAuthHeader = authHeaderName != null && authHeaderName.isEmpty() == false
            ? authHeaderName.toLowerCase(Locale.ROOT)
            : null;
        if (normalizedAuthHeader != null) {
            HpackCodec.validateHeaderToken("auth_header", normalizedAuthHeader);
        }
        if (authHeaderValue != null && authHeaderValue.isEmpty() == false) {
            HpackCodec.validateHeaderValue("auth_value", authHeaderValue);
        }

        int epCount = this.endpoints.size();
        this.endpointHeaderPrefixes = new byte[epCount][];
        this.endpointConnRr = new AtomicInteger[epCount];
        for (int i = 0; i < epCount; i++) {
            GrpcEndpoint ep = this.endpoints.get(i);
            this.endpointHeaderPrefixes[i] = HpackCodec.encodeGrpcRequestHeaderPrefix(
                ep.tls(),
                ep.authority(),
                RESCORE_GRPC_PATH,
                normalizedAuthHeader,
                authHeaderValue
            );
            this.endpointConnRr[i] = new AtomicInteger(0);
        }

        int totalSlots = epCount * this.connectionsPerEndpoint;
        int desiredShards = Math.min(MAX_SELECTOR_SHARDS, Math.max(1, totalSlots));
        List<SelectorShard> started = new ArrayList<>(desiredShards);
        try {
            for (int s = 0; s < desiredShards; s++) {
                SelectorShard shard = new SelectorShard(totalSlots);
                try {
                    selectorExecutor.execute(shard::runLoop);
                    started.add(shard);
                } catch (RejectedExecutionException rex) {
                    shard.abortBeforeStart();
                    if (s == 0) {
                        throw rex;
                    }
                    break;
                } catch (RuntimeException | Error ex) {
                    shard.abortBeforeStart();
                    throw ex;
                }
            }
        } catch (RuntimeException | Error | IOException ex) {
            closed.set(true);
            for (SelectorShard shard : started) {
                shard.wakeupAndAwaitExit();
            }
            throw ex;
        }
        this.shards = started.toArray(new SelectorShard[0]);
    }

    public long timeoutNanos() {
        return timeoutNanos;
    }

    public int maxConcurrentRequests() {
        return maxConcurrentRequests;
    }

    int plainReadBufGrowCountForTest() {
        return plainReadBufGrowCount.get();
    }

    public int selectorShardCount() {
        return shards.length;
    }

    public boolean isRetired() {
        return retired.get();
    }

    /**
     * Marks this client as retired so no new RPCs are accepted. Returns {@code true} if zero RPCs
     * are currently in flight (caller may close immediately to release selector threads right away),
     * or {@code false} if {@code onDrained} will be invoked once the final in-flight RPC finishes.
     */
    public boolean retire(Runnable onDrained) {
        this.onDrained = Objects.requireNonNull(onDrained, "onDrained must not be null");
        retired.set(true);
        return activeDispatches.get() == 0 && drainCallbackFired.compareAndSet(false, true);
    }

    private boolean tryAcquireDispatch() {
        while (true) {
            if (closed.get() || retired.get()) {
                return false;
            }
            int cur = activeDispatches.get();
            if (activeDispatches.compareAndSet(cur, cur + 1)) {
                if (closed.get() || retired.get()) {
                    releaseDispatch();
                    return false;
                }
                return true;
            }
        }
    }

    private void releaseDispatch() {
        int remaining = activeDispatches.decrementAndGet();
        if (remaining == 0 && retired.get() && drainCallbackFired.compareAndSet(false, true)) {
            Runnable cb = this.onDrained;
            if (cb != null) {
                cb.run();
            }
        }
    }

    public CompletableFuture<RescoreResponse> rescoreAsync(RescoreRequest request) {
        if (tryAcquireDispatch() == false) {
            return CompletableFuture.failedFuture(new ClientClosedException("gRPC rescore client [" + providerName + "] is closed"));
        }
        if (concurrencyPermits.tryAcquire() == false) {
            releaseDispatch();
            return CompletableFuture.failedFuture(
                new RejectedExecutionException(
                    "external_rescore provider [" + providerName + "] max_concurrent_requests [" + maxConcurrentRequests + "] reached"
                )
            );
        }

        final byte[] grpcFrame;
        try {
            grpcFrame = RescoreProtoCodec.encodeGrpcRequestFrame(request);
        } catch (Throwable t) {
            concurrencyPermits.release();
            releaseDispatch();
            return CompletableFuture.failedFuture(t);
        }

        long deadlineNanos = System.nanoTime() + timeoutNanos;
        int startEndpointIdx = Math.floorMod(endpointRr.getAndIncrement(), endpoints.size());
        CompletableFuture<RescoreResponse> resultFuture = new CompletableFuture<>();
        AtomicBoolean permitReleased = new AtomicBoolean(false);
        Runnable releasePermitOnce = () -> {
            if (permitReleased.compareAndSet(false, true)) {
                concurrencyPermits.release();
                releaseDispatch();
            }
        };

        RpcAttempt attempt = new RpcAttempt(
            request,
            grpcFrame,
            deadlineNanos,
            startEndpointIdx,
            resultFuture,
            releasePermitOnce
        );

        resultFuture.whenComplete((resp, err) -> {
            releasePermitOnce.run();
            if (resultFuture.isCancelled()) {
                attempt.cancelAsync();
            }
        });

        routeToEndpoint(attempt);
        return resultFuture;
    }

    private void routeToEndpoint(RpcAttempt attempt) {
        if (closed.get()) {
            attempt.completeExceptionally(new ClientClosedException("gRPC rescore client [" + providerName + "] is closed"));
            return;
        }
        int epIdx = attempt.currentEndpointIdx;
        int connSlot = Math.floorMod(endpointConnRr[epIdx].getAndIncrement(), connectionsPerEndpoint);
        int flatSlot = epIdx * connectionsPerEndpoint + connSlot;
        SelectorShard target = selectLiveShard(flatSlot % shards.length);
        if (target == null) {
            attempt.completeExceptionally(new ClientClosedException("gRPC rescore client [" + providerName + "] is closed"));
            return;
        }
        attempt.activeShard = target;
        if (attempt.cancelled || attempt.resultFuture.isDone()) {
            attempt.finished.set(true);
            attempt.releasePermitOnce.run();
            return;
        }
        target.enqueueDispatch(attempt, epIdx, flatSlot);
    }

    @Nullable
    private SelectorShard selectLiveShard(int preferredIdx) {
        SelectorShard preferred = shards[preferredIdx];
        if (preferred.isExited() == false) {
            return preferred;
        }
        for (int i = 1; i < shards.length; i++) {
            SelectorShard candidate = shards[(preferredIdx + i) % shards.length];
            if (candidate.isExited() == false) {
                return candidate;
            }
        }
        return null;
    }

    @Override
    public void close() {
        retired.set(true);
        drainCallbackFired.set(true);
        if (closed.compareAndSet(false, true)) {
            for (SelectorShard shard : shards) {
                shard.wakeup();
            }
        }
        for (SelectorShard shard : shards) {
            shard.awaitExitIfNotCurrentThread();
        }
    }

    static boolean isIpLiteral(String host) {
        if (host == null || host.isEmpty()) {
            return false;
        }
        if (host.indexOf(':') >= 0) {
            // IPv6 literal: allow hex digits, ':', and '.' (for IPv4-mapped IPv6) with at least two colons.
            int colons = 0;
            for (int i = 0; i < host.length(); i++) {
                char c = host.charAt(i);
                if (c == ':') {
                    colons++;
                } else if ((c >= '0' && c <= '9')
                    || (c >= 'a' && c <= 'f')
                    || (c >= 'A' && c <= 'F')
                    || c == '.') {
                    // valid
                } else {
                    return false;
                }
            }
            return colons >= 2;
        }
        // Strict IPv4 literal: exactly 4 decimal octets in [0, 255], no empty segments.
        int octets = 0;
        int val = 0;
        int digits = 0;
        for (int i = 0; i < host.length(); i++) {
            char c = host.charAt(i);
            if (c == '.') {
                if (digits == 0 || val > 255) {
                    return false;
                }
                octets++;
                if (octets > 3) {
                    return false;
                }
                val = 0;
                digits = 0;
            } else if (c >= '0' && c <= '9') {
                digits++;
                if (digits > 3) {
                    return false;
                }
                val = val * 10 + (c - '0');
            } else {
                return false;
            }
        }
        return octets == 3 && digits > 0 && val <= 255;
    }

    private record PendingDispatch(RpcAttempt attempt, int epIdx, int flatSlot) {}

    private final class SelectorShard {
        private final Selector selector;
        private final ConcurrentLinkedQueue<Runnable> tasks = new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<PendingDispatch> pendingDispatches = new ConcurrentLinkedQueue<>();
        private final H2Connection[] connectionSlots;
        private final List<H2Connection> drainingConnections = new ArrayList<>();
        private final List<RpcAttempt> pendingAttempts = new ArrayList<>();
        private final CountDownLatch loopExitedLatch = new CountDownLatch(1);
        private volatile Thread selectorThread;
        private volatile boolean exited;

        SelectorShard(int totalSlots) throws IOException {
            this.selector = Selector.open();
            this.connectionSlots = new H2Connection[totalSlots];
        }

        boolean isExited() {
            return exited;
        }

        void abortBeforeStart() {
            exited = true;
            drainExitedDispatches();
            tasks.clear();
            loopExitedLatch.countDown();
            try {
                selector.close();
            } catch (IOException ignored) {}
        }

        void enqueue(Runnable task) {
            if (exited) {
                return;
            }
            tasks.add(task);
            if (exited) {
                tasks.clear();
                return;
            }
            selector.wakeup();
        }

        void enqueueDispatch(RpcAttempt attempt, int epIdx, int flatSlot) {
            pendingDispatches.add(new PendingDispatch(attempt, epIdx, flatSlot));
            if (exited) {
                drainExitedDispatches();
                return;
            }
            selector.wakeup();
        }

        private void drainExitedDispatches() {
            ClientClosedException closedEx = new ClientClosedException("gRPC rescore client [" + providerName + "] is closed");
            PendingDispatch pd;
            while ((pd = pendingDispatches.poll()) != null) {
                pd.attempt().completeExceptionally(closedEx);
            }
        }

        void wakeup() {
            selector.wakeup();
        }

        void awaitExitIfNotCurrentThread() {
            if (Thread.currentThread() != selectorThread) {
                try {
                    loopExitedLatch.await(2, TimeUnit.SECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        void wakeupAndAwaitExit() {
            wakeup();
            awaitExitIfNotCurrentThread();
        }

        void runLoop() {
            selectorThread = Thread.currentThread();
            try {
                while (closed.get() == false) {
                    drainTasks();
                    long waitMs = processDeadlinesAndComputeSelectTimeoutMs();
                    if (closed.get()) {
                        break;
                    }
                    if (waitMs > 0) {
                        selector.select(waitMs);
                    } else {
                        selector.selectNow();
                    }
                    drainTasks();
                    Iterator<SelectionKey> it = selector.selectedKeys().iterator();
                    while (it.hasNext()) {
                        SelectionKey key = it.next();
                        it.remove();
                        if (key.isValid() == false) {
                            continue;
                        }
                        H2Connection conn = (H2Connection) key.attachment();
                        if (conn != null) {
                            conn.handleSelection(key);
                        }
                    }
                    cleanupDrainingConnections();
                }
            } catch (Throwable t) {
                if (closed.get() == false) {
                    logger.error("Unexpected error in external_rescore HTTP/2 selector loop for [{}]", providerName, t);
                }
            } finally {
                try {
                    shutdownAllOnSelector();
                } finally {
                    exited = true;
                    drainExitedDispatches();
                    tasks.clear();
                    loopExitedLatch.countDown();
                }
            }
        }

        private void drainTasks() {
            Runnable task;
            while ((task = tasks.poll()) != null) {
                try {
                    task.run();
                } catch (Throwable t) {
                    logger.debug("Error executing selector task for [{}]", providerName, t);
                }
            }
            PendingDispatch pd;
            while ((pd = pendingDispatches.poll()) != null) {
                try {
                    dispatchAttempt(pd.attempt(), pd.epIdx(), pd.flatSlot());
                } catch (Throwable t) {
                    logger.debug("Error dispatching gRPC attempt for [{}]", providerName, t);
                    pd.attempt().completeExceptionally(t);
                }
            }
        }

        private long processDeadlinesAndComputeSelectTimeoutMs() {
            long now = System.nanoTime();
            long earliestNanos = Long.MAX_VALUE;

            for (H2Connection conn : connectionSlots) {
                if (conn != null && conn.isConnectingOrHandshaking()) {
                    long rem = conn.connectDeadlineNanos - now;
                    if (rem <= 0L) {
                        conn.failConnection(
                            new TimeoutException("Timed out connecting to gRPC endpoint [" + conn.endpoint.authority() + "]"),
                            true
                        );
                    } else if (rem < earliestNanos) {
                        earliestNanos = rem;
                    }
                }
            }

            Iterator<RpcAttempt> it = pendingAttempts.iterator();
            while (it.hasNext()) {
                RpcAttempt a = it.next();
                if (a.activeShard != this || a.finished.get()) {
                    it.remove();
                    continue;
                }
                if (a.cancelled) {
                    it.remove();
                    a.cancelOnSelector(this);
                    continue;
                }
                long rem = a.deadlineNanos - now;
                if (rem <= 0L) {
                    it.remove();
                    a.onTimeoutOnSelector();
                } else if (rem < earliestNanos) {
                    earliestNanos = rem;
                }
            }

            if (earliestNanos == Long.MAX_VALUE) {
                return 250L;
            }
            return Math.max(1L, Math.min(250L, TimeUnit.NANOSECONDS.toMillis(earliestNanos) + 1L));
        }

        private void cleanupDrainingConnections() {
            long now = System.nanoTime();
            Iterator<H2Connection> it = drainingConnections.iterator();
            while (it.hasNext()) {
                H2Connection conn = it.next();
                boolean drainExpired = conn.hasDrainDeadline && (now - conn.drainDeadlineNanos) >= 0L;
                if (conn.isClosed()
                    || drainExpired
                    || (conn.activeStreams.isEmpty() && conn.queuedAttempts.isEmpty() && conn.hasPendingWrites() == false)) {
                    if (drainExpired && conn.isClosed() == false) {
                        conn.failConnection(
                            new TimeoutException("Draining HTTP/2 connection timed out [" + conn.endpoint.authority() + "]"),
                            false
                        );
                    } else {
                        conn.closeQuietly();
                    }
                    it.remove();
                }
            }
        }

        void dispatchAttempt(RpcAttempt attempt, int epIdx, int flatSlot) {
            if (closed.get() || exited) {
                attempt.completeExceptionally(new ClientClosedException("gRPC rescore client [" + providerName + "] is closed"));
                return;
            }
            if (attempt.activeShard != this) {
                return;
            }
            if (attempt.cancelled || attempt.finished.get() || attempt.resultFuture.isDone()) {
                attempt.finished.set(true);
                attempt.releasePermitOnce.run();
                return;
            }
            long remainingNanos = attempt.deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                attempt.onTimeoutOnSelector();
                return;
            }
            if (attempt.trackedOnShard != this) {
                attempt.trackedOnShard = this;
                pendingAttempts.add(attempt);
            }
            H2Connection conn = selectOrOpenConnection(epIdx, flatSlot);
            if (conn == null) {
                handleAttemptFailure(
                    attempt,
                    new IOException("Failed to open connection to [" + endpoints.get(epIdx).authority() + "]"),
                    true
                );
                return;
            }
            conn.submitAttempt(attempt);
        }

        @Nullable
        private H2Connection selectOrOpenConnection(int epIdx, int preferredFlatSlot) {
            H2Connection existing = connectionSlots[preferredFlatSlot];
            if (existing != null && existing.canAcceptNewStream()) {
                return existing;
            }
            int baseSlot = epIdx * connectionsPerEndpoint;
            int unopenedSiblingSlot = -1;
            for (int c = 0; c < connectionsPerEndpoint; c++) {
                int slot = baseSlot + c;
                if (slot != preferredFlatSlot && shards[slot % shards.length] == this) {
                    H2Connection alt = connectionSlots[slot];
                    if (alt != null && alt.canAcceptNewStream()) {
                        return alt;
                    }
                    if (alt == null && unopenedSiblingSlot < 0) {
                        unopenedSiblingSlot = slot;
                    }
                }
            }
            boolean openingSiblingForSaturated = false;
            int targetSlot = preferredFlatSlot;
            if (existing != null && existing.isClosed() == false && existing.isDraining() == false) {
                if (existing.isConnectingOrHandshaking() || unopenedSiblingSlot < 0) {
                    return existing;
                }
                // Preferred slot is OPEN but saturated at peerMaxConcurrentStreams; open an idle sibling slot.
                targetSlot = unopenedSiblingSlot;
                openingSiblingForSaturated = true;
            }
            GrpcEndpoint ep = endpoints.get(epIdx);
            try {
                H2Connection fresh = new H2Connection(this, epIdx, targetSlot, ep);
                if (fresh.isClosed()) {
                    connectionSlots[targetSlot] = null;
                    return openingSiblingForSaturated ? existing : fresh;
                }
                connectionSlots[targetSlot] = fresh;
                return fresh;
            } catch (IOException | RuntimeException ex) {
                logger.debug("Failed to initiate TCP connection to [{}]: {}", ep.authority(), ex.getMessage());
                connectionSlots[targetSlot] = null;
                return openingSiblingForSaturated ? existing : null;
            }
        }

        void detachConnection(int flatSlot, H2Connection conn) {
            if (connectionSlots[flatSlot] == conn) {
                connectionSlots[flatSlot] = null;
            }
        }

        void rerouteUnsentAttempt(RpcAttempt attempt, Throwable fallbackError) {
            if (attempt.finished.get() || attempt.cancelled || attempt.resultFuture.isDone()) {
                return;
            }
            long remainingNanos = attempt.deadlineNanos - System.nanoTime();
            if (closed.get() == false
                && remainingNanos >= MIN_RETRY_REMAINING_NANOS
                && attempt.localReroutes < MAX_LOCAL_REROUTES) {
                attempt.localReroutes++;
                attempt.streamId = -1;
                attempt.connection = null;
                attempt.resetForRetry();
                routeToEndpoint(attempt);
                return;
            }
            handleAttemptFailure(attempt, fallbackError, true);
        }

        void handleAttemptFailure(RpcAttempt attempt, Throwable error, boolean retryable) {
            if (attempt.finished.get() || attempt.cancelled || attempt.resultFuture.isDone()) {
                return;
            }
            long remainingNanos = attempt.deadlineNanos - System.nanoTime();
            boolean canRetry = retryable
                && attempt.retried == false
                && closed.get() == false
                && remainingNanos >= MIN_RETRY_REMAINING_NANOS;
            if (canRetry) {
                attempt.retried = true;
                attempt.streamId = -1;
                attempt.connection = null;
                attempt.resetForRetry();
                if (endpoints.size() > 1) {
                    attempt.currentEndpointIdx = (attempt.currentEndpointIdx + 1) % endpoints.size();
                }
                routeToEndpoint(attempt);
                return;
            }
            attempt.completeExceptionally(error);
        }

        private void shutdownAllOnSelector() {
            ClientClosedException closedEx = new ClientClosedException("gRPC rescore client [" + providerName + "] is closed");
            for (int i = 0; i < connectionSlots.length; i++) {
                H2Connection conn = connectionSlots[i];
                if (conn != null) {
                    conn.failConnection(closedEx, false);
                    connectionSlots[i] = null;
                }
            }
            for (H2Connection conn : drainingConnections) {
                conn.failConnection(closedEx, false);
            }
            drainingConnections.clear();
            for (RpcAttempt a : pendingAttempts) {
                if (a.activeShard == this && a.finished.get() == false) {
                    a.completeExceptionally(closedEx);
                }
            }
            pendingAttempts.clear();
            drainExitedDispatches();
            tasks.clear();
            try {
                selector.close();
            } catch (IOException ignored) {}
        }
    }

    private final class RpcAttempt {
        final RescoreRequest request;
        final byte[] grpcFrame;
        final long deadlineNanos;
        final CompletableFuture<RescoreResponse> resultFuture;
        final Runnable releasePermitOnce;

        volatile boolean cancelled;
        @Nullable
        volatile SelectorShard activeShard;

        @Nullable
        SelectorShard trackedOnShard;
        int currentEndpointIdx;
        boolean retried;
        int localReroutes;
        final AtomicBoolean finished = new AtomicBoolean(false);
        @Nullable
        H2Connection connection;
        int streamId = -1;

        int sendOffset;
        int sendWindow;
        int unackedRecvBytes;
        int httpStatus = -1;
        int grpcStatus = -1;
        @Nullable
        String grpcMessage;
        @Nullable
        byte[] respBuf;
        int respLen;

        RpcAttempt(
            RescoreRequest request,
            byte[] grpcFrame,
            long deadlineNanos,
            int startEndpointIdx,
            CompletableFuture<RescoreResponse> resultFuture,
            Runnable releasePermitOnce
        ) {
            this.request = request;
            this.grpcFrame = grpcFrame;
            this.deadlineNanos = deadlineNanos;
            this.currentEndpointIdx = startEndpointIdx;
            this.resultFuture = resultFuture;
            this.releasePermitOnce = releasePermitOnce;
        }

        void resetForRetry() {
            this.sendOffset = 0;
            this.sendWindow = 0;
            this.unackedRecvBytes = 0;
            this.httpStatus = -1;
            this.grpcStatus = -1;
            this.grpcMessage = null;
            this.respBuf = null;
            this.respLen = 0;
        }

        void appendData(byte[] src, int off, int len) {
            if (len <= 0) {
                return;
            }
            int needed = respLen + len;
            if (respBuf == null) {
                int initialCap = needed;
                if (len >= 5 && src[off] == 0) {
                    int msgLen = ((src[off + 1] & 0xFF) << 24)
                        | ((src[off + 2] & 0xFF) << 16)
                        | ((src[off + 3] & 0xFF) << 8)
                        | (src[off + 4] & 0xFF);
                    if (msgLen >= 0 && msgLen <= RescoreProtoCodec.MAX_MESSAGE_BYTES) {
                        // Cap upfront pre-allocation to prevent 5-byte LPM OOM amplification attacks
                        // while still allocating exact size in 1 shot for typical <= 64 KiB responses.
                        initialCap = Math.max(needed, Math.min(5 + msgLen, MAX_INITIAL_RESPONSE_PREALLOC));
                    }
                }
                respBuf = new byte[initialCap];
            } else if (needed > respBuf.length) {
                int nextCap = Math.min(5 + RescoreProtoCodec.MAX_MESSAGE_BYTES, Math.max(needed, respBuf.length * 2));
                respBuf = Arrays.copyOf(respBuf, nextCap);
            }
            System.arraycopy(src, off, respBuf, respLen, len);
            respLen = needed;
        }

        void cancelAsync() {
            cancelled = true;
            SelectorShard shard = activeShard;
            if (shard != null) {
                shard.enqueue(() -> cancelOnSelector(shard));
            }
        }

        void cancelOnSelector(SelectorShard currentShard) {
            if (finished.get()) {
                return;
            }
            SelectorShard owner = this.activeShard;
            if (owner != currentShard) {
                if (owner != null && owner.isExited() == false) {
                    owner.enqueue(() -> cancelOnSelector(owner));
                }
                return;
            }
            if (finished.compareAndSet(false, true) == false) {
                return;
            }
            H2Connection conn = this.connection;
            if (conn != null && conn.shard == currentShard) {
                conn.cancelStream(this);
                this.connection = null;
            }
            this.respBuf = null;
            releasePermitOnce.run();
        }

        void onTimeoutOnSelector() {
            if (finished.get()) {
                return;
            }
            H2Connection conn = this.connection;
            if (conn != null) {
                conn.cancelStream(this);
                this.connection = null;
            }
            this.respBuf = null;
            completeExceptionally(
                new TimeoutException("external_rescore gRPC deadline exceeded for provider [" + providerName + "]")
            );
        }

        void completeSuccessRaw(byte[] raw, int rawLen) {
            if (finished.compareAndSet(false, true) == false) {
                return;
            }
            this.connection = null;
            releasePermitOnce.run();
            Runnable decodeAndComplete = () -> {
                try {
                    RescoreResponse response = RescoreProtoCodec.decodeGrpcResponseFrame(raw, rawLen);
                    resultFuture.complete(response);
                } catch (Throwable t) {
                    resultFuture.completeExceptionally(t);
                }
            };
            try {
                callbackExecutor.execute(decodeAndComplete);
            } catch (RejectedExecutionException ignored) {
                decodeAndComplete.run();
            }
        }

        void completeExceptionally(Throwable error) {
            if (finished.compareAndSet(false, true) == false) {
                return;
            }
            this.connection = null;
            this.respBuf = null;
            releasePermitOnce.run();
            try {
                callbackExecutor.execute(() -> resultFuture.completeExceptionally(error));
            } catch (RejectedExecutionException ignored) {
                resultFuture.completeExceptionally(error);
            }
        }
    }

    private enum ConnState {
        RESOLVING_DNS,
        CONNECTING,
        TLS_HANDSHAKING,
        OPEN,
        DRAINING,
        CLOSED
    }

    private final class H2Connection {
        final SelectorShard shard;
        final int endpointIdx;
        final int flatSlot;
        final GrpcEndpoint endpoint;
        final long connectDeadlineNanos;
        @Nullable
        SocketChannel channel;
        @Nullable
        SelectionKey key;
        ConnState state;
        boolean hasDrainDeadline;
        long drainDeadlineNanos;

        @Nullable
        SSLEngine sslEngine;
        @Nullable
        ByteBuffer netIn;
        @Nullable
        ByteBuffer netOut;

        final Queue<ByteBuffer> plainWriteQueue = new ArrayDeque<>();
        ByteBuffer plainReadBuf = ByteBuffer.allocate(64 * 1024);

        int nextStreamId = 1;
        int peerMaxFrameSize = LOCAL_MAX_FRAME_SIZE;
        int peerInitialWindowSize = DEFAULT_WINDOW_SIZE;
        long peerMaxConcurrentStreams = 100L;
        long connSendWindow = DEFAULT_WINDOW_SIZE;
        int connUnackedRecvBytes = 0;

        int continuationStreamId = -1;
        boolean continuationEndStream;
        ByteArrayOutputStream headerBlockBuf = new ByteArrayOutputStream(512);

        @Nullable
        Throwable closeCause;

        final Queue<RpcAttempt> queuedAttempts = new ArrayDeque<>();
        final Map<Integer, RpcAttempt> activeStreams = new HashMap<>();

        H2Connection(SelectorShard shard, int endpointIdx, int flatSlot, GrpcEndpoint endpoint) throws IOException {
            this.shard = shard;
            this.endpointIdx = endpointIdx;
            this.flatSlot = flatSlot;
            this.endpoint = endpoint;
            this.connectDeadlineNanos = System.nanoTime() + connectTimeoutNanos;
            if (isIpLiteral(endpoint.host())) {
                startTcpConnect(new InetSocketAddress(endpoint.host(), endpoint.port()));
            } else {
                this.state = ConnState.RESOLVING_DNS;
                startAsyncDnsResolution();
            }
        }

        private void startAsyncDnsResolution() {
            Runnable resolveTask = () -> {
                boolean acquired = false;
                if (dnsPermits != null) {
                    if (dnsPermits.tryAcquire() == false) {
                        shard.enqueue(
                            () -> failConnection(
                                new IOException("DNS resolution concurrency saturated for [" + endpoint.authority() + "]"),
                                true
                            )
                        );
                        return;
                    }
                    acquired = true;
                }
                try {
                    InetAddress addr = InetAddress.getByName(endpoint.host());
                    InetSocketAddress sockAddr = new InetSocketAddress(addr, endpoint.port());
                    shard.enqueue(() -> onDnsResolved(sockAddr));
                } catch (Throwable t) {
                    shard.enqueue(() -> failConnection(t, true));
                } finally {
                    if (acquired) {
                        dnsPermits.release();
                    }
                }
            };
            try {
                callbackExecutor.execute(resolveTask);
            } catch (RejectedExecutionException rex) {
                failConnection(rex, true);
            }
        }

        private void onDnsResolved(InetSocketAddress addr) {
            if (closed.get() || shard.isExited() || state != ConnState.RESOLVING_DNS) {
                return;
            }
            if ((System.nanoTime() - connectDeadlineNanos) >= 0L) {
                failConnection(
                    new TimeoutException("Timed out resolving gRPC endpoint [" + endpoint.authority() + "]"),
                    true
                );
                return;
            }
            try {
                startTcpConnect(addr);
            } catch (IOException | RuntimeException ex) {
                failConnection(ex, true);
            }
        }

        private void startTcpConnect(InetSocketAddress addr) throws IOException {
            SocketChannel ch = SocketChannel.open();
            try {
                ch.configureBlocking(false);
                ch.setOption(StandardSocketOptions.TCP_NODELAY, true);
                ch.setOption(StandardSocketOptions.SO_KEEPALIVE, true);
                boolean connected = ch.connect(addr);
                SelectionKey k = ch.register(shard.selector, connected ? SelectionKey.OP_READ : SelectionKey.OP_CONNECT, this);
                this.channel = ch;
                this.key = k;
                if (connected) {
                    onTcpConnected();
                } else {
                    this.state = ConnState.CONNECTING;
                }
            } catch (IOException | RuntimeException ex) {
                try {
                    ch.close();
                } catch (IOException ignored) {}
                throw ex;
            }
        }

        boolean isConnectingOrHandshaking() {
            return state == ConnState.RESOLVING_DNS || state == ConnState.CONNECTING || state == ConnState.TLS_HANDSHAKING;
        }

        boolean isDraining() {
            return state == ConnState.DRAINING;
        }

        boolean isClosed() {
            return state == ConnState.CLOSED;
        }

        boolean canAcceptNewStream() {
            return state == ConnState.OPEN
                && nextStreamId <= MAX_STREAM_ID
                && activeStreams.size() + queuedAttempts.size() < peerMaxConcurrentStreams;
        }

        boolean hasPendingWrites() {
            return plainWriteQueue.isEmpty() == false
                || (netOut != null && netOut.position() > 0)
                || (sslEngine != null && sslEngine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_WRAP);
        }

        void submitAttempt(RpcAttempt attempt) {
            attempt.connection = this;
            if (state == ConnState.OPEN && activeStreams.size() < peerMaxConcurrentStreams && nextStreamId <= MAX_STREAM_ID) {
                startStream(attempt);
            } else if (state == ConnState.RESOLVING_DNS
                || state == ConnState.CONNECTING
                || state == ConnState.TLS_HANDSHAKING
                || state == ConnState.OPEN) {
                queuedAttempts.add(attempt);
            } else {
                attempt.connection = null;
                Throwable err = closeCause != null ? closeCause : new IOException("Connection draining/closed");
                shard.handleAttemptFailure(attempt, err, true);
            }
        }

        void cancelStream(RpcAttempt attempt) {
            queuedAttempts.remove(attempt);
            if (attempt.streamId > 0) {
                RpcAttempt removed = activeStreams.remove(attempt.streamId);
                if (removed != null && (state == ConnState.OPEN || state == ConnState.DRAINING)) {
                    writeRstStream(attempt.streamId, H2_ERR_CANCEL);
                    flushWrites();
                    drainQueuedAttempts();
                }
            }
        }

        private void onTcpConnected() throws IOException {
            if (endpoint.tls()) {
                SSLContext ctx = sslContext != null ? sslContext : defaultSslContext();
                SSLEngine engine = ctx.createSSLEngine(endpoint.host(), endpoint.port());
                engine.setUseClientMode(true);
                SSLParameters params = engine.getSSLParameters();
                params.setApplicationProtocols(new String[] { "h2" });
                params.setEndpointIdentificationAlgorithm("HTTPS");
                engine.setSSLParameters(params);
                this.sslEngine = engine;
                this.netIn = ByteBuffer.allocate(Math.max(32 * 1024, engine.getSession().getPacketBufferSize() * 2));
                this.netOut = ByteBuffer.allocate(Math.max(32 * 1024, engine.getSession().getPacketBufferSize() * 2));
                this.state = ConnState.TLS_HANDSHAKING;
                engine.beginHandshake();
                advanceTlsHandshake();
            } else {
                enterOpenState();
            }
        }

        private void enterOpenState() {
            this.state = ConnState.OPEN;
            int connDelta = LOCAL_INITIAL_WINDOW_SIZE - DEFAULT_WINDOW_SIZE;
            int totalLen = CLIENT_PREFACE.length + (FRAME_HEADER_LEN + 24) + (connDelta > 0 ? (FRAME_HEADER_LEN + 4) : 0);
            ByteBuffer initBuf = ByteBuffer.allocate(totalLen);
            initBuf.put(CLIENT_PREFACE);
            putFrameHeader(initBuf, 24, TYPE_SETTINGS, 0, 0);
            putSetting(initBuf, 0x1, 0);
            putSetting(initBuf, 0x2, 0);
            putSetting(initBuf, 0x4, LOCAL_INITIAL_WINDOW_SIZE);
            putSetting(initBuf, 0x5, LOCAL_MAX_FRAME_SIZE);
            if (connDelta > 0) {
                putFrameHeader(initBuf, 4, TYPE_WINDOW_UPDATE, 0, 0);
                initBuf.putInt(connDelta & 0x7FFF_FFFF);
            }
            initBuf.flip();
            enqueuePlain(initBuf);
            drainQueuedAttempts();
            flushWrites();
        }

        private void drainQueuedAttempts() {
            while (state == ConnState.OPEN
                && queuedAttempts.isEmpty() == false
                && activeStreams.size() < peerMaxConcurrentStreams
                && nextStreamId <= MAX_STREAM_ID) {
                RpcAttempt next = queuedAttempts.poll();
                if (next == null || next.finished.get() || next.cancelled || next.resultFuture.isDone()) {
                    continue;
                }
                startStream(next);
            }
            if (state == ConnState.OPEN && nextStreamId > MAX_STREAM_ID) {
                transitionToDraining();
            }
        }

        private void startStream(RpcAttempt attempt) {
            int streamId = nextStreamId;
            nextStreamId += 2;
            attempt.streamId = streamId;
            attempt.sendWindow = peerInitialWindowSize;
            attempt.sendOffset = 0;
            activeStreams.put(streamId, attempt);

            long remainingMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(attempt.deadlineNanos - System.nanoTime()));
            byte[] headerBlock = HpackCodec.encodeGrpcRequestHeadersWithPrefix(
                endpointHeaderPrefixes[endpointIdx],
                remainingMs,
                attempt.request.indexName(),
                attempt.request.shardId()
            );

            int dataLen = attempt.grpcFrame.length;
            if (headerBlock.length <= peerMaxFrameSize
                && dataLen <= peerMaxFrameSize
                && connSendWindow >= dataLen
                && attempt.sendWindow >= dataLen) {
                ByteBuffer buf = ByteBuffer.allocate(FRAME_HEADER_LEN + headerBlock.length + FRAME_HEADER_LEN + dataLen);
                putFrameHeader(buf, headerBlock.length, TYPE_HEADERS, FLAG_END_HEADERS, streamId);
                buf.put(headerBlock);
                putFrameHeader(buf, dataLen, TYPE_DATA, FLAG_END_STREAM, streamId);
                buf.put(attempt.grpcFrame, 0, dataLen);
                buf.flip();
                attempt.sendOffset = dataLen;
                attempt.sendWindow -= dataLen;
                connSendWindow -= dataLen;
                enqueuePlain(buf);
            } else {
                writeHeadersFrames(streamId, headerBlock);
                writeStreamData(attempt);
            }
            flushWrites();

            if (nextStreamId > MAX_STREAM_ID) {
                transitionToDraining();
            }
        }

        private void writeHeadersFrames(int streamId, byte[] headerBlock) {
            int maxChunk = Math.max(16_384, peerMaxFrameSize);
            int offset = 0;
            boolean first = true;
            while (offset < headerBlock.length || first) {
                int chunk = Math.min(maxChunk, headerBlock.length - offset);
                boolean last = (offset + chunk >= headerBlock.length);
                int flags = last ? FLAG_END_HEADERS : 0;
                int type = first ? TYPE_HEADERS : TYPE_CONTINUATION;
                enqueueFrame(type, flags, streamId, headerBlock, offset, chunk);
                offset += chunk;
                first = false;
            }
        }

        private void writeStreamData(RpcAttempt attempt) {
            int total = attempt.grpcFrame.length;
            while (attempt.sendOffset < total) {
                long avail = Math.min(connSendWindow, attempt.sendWindow);
                if (avail <= 0L) {
                    return;
                }
                int chunk = (int) Math.min(Math.min(avail, peerMaxFrameSize), total - attempt.sendOffset);
                boolean endStream = (attempt.sendOffset + chunk == total);
                int flags = endStream ? FLAG_END_STREAM : 0;
                enqueueFrame(TYPE_DATA, flags, attempt.streamId, attempt.grpcFrame, attempt.sendOffset, chunk);
                attempt.sendOffset += chunk;
                attempt.sendWindow -= chunk;
                connSendWindow -= chunk;
            }
        }

        private void flushFlowControlledData() {
            if (connSendWindow <= 0L) {
                return;
            }
            for (RpcAttempt a : activeStreams.values()) {
                if (a.sendOffset < a.grpcFrame.length && a.sendWindow > 0) {
                    writeStreamData(a);
                    if (connSendWindow <= 0L) {
                        break;
                    }
                }
            }
        }

        private void writeSettingsAck() {
            checkControlWriteQueueBound();
            ByteBuffer buf = ByteBuffer.allocate(FRAME_HEADER_LEN);
            putFrameHeader(buf, 0, TYPE_SETTINGS, FLAG_ACK, 0);
            buf.flip();
            enqueuePlain(buf);
        }

        private void writePingAck(byte[] src, int off) {
            checkControlWriteQueueBound();
            ByteBuffer buf = ByteBuffer.allocate(FRAME_HEADER_LEN + 8);
            putFrameHeader(buf, 8, TYPE_PING, FLAG_ACK, 0);
            buf.put(src, off, 8);
            buf.flip();
            enqueuePlain(buf);
        }

        private void checkControlWriteQueueBound() {
            if (plainWriteQueue.size() >= MAX_PENDING_WRITE_BUFFERS) {
                throw new RescoreProtocolException(
                    "HTTP/2 outbound write queue exceeded limit [" + MAX_PENDING_WRITE_BUFFERS + "] (control-frame flood protection)"
                );
            }
        }

        private void writeWindowUpdate(int streamId, int increment) {
            ByteBuffer buf = ByteBuffer.allocate(FRAME_HEADER_LEN + 4);
            putFrameHeader(buf, 4, TYPE_WINDOW_UPDATE, 0, streamId);
            buf.putInt(increment & 0x7FFF_FFFF);
            buf.flip();
            enqueuePlain(buf);
        }

        private void writeRstStream(int streamId, int errorCode) {
            ByteBuffer buf = ByteBuffer.allocate(FRAME_HEADER_LEN + 4);
            putFrameHeader(buf, 4, TYPE_RST_STREAM, 0, streamId);
            buf.putInt(errorCode);
            buf.flip();
            enqueuePlain(buf);
        }

        private void enqueueFrame(int type, int flags, int streamId, @Nullable byte[] payload, int offset, int length) {
            ByteBuffer buf = ByteBuffer.allocate(FRAME_HEADER_LEN + length);
            putFrameHeader(buf, length, type, flags, streamId);
            if (payload != null && length > 0) {
                buf.put(payload, offset, length);
            }
            buf.flip();
            enqueuePlain(buf);
        }

        private void enqueuePlain(ByteBuffer buf) {
            plainWriteQueue.add(buf);
        }

        void handleSelection(SelectionKey selKey) {
            if (state == ConnState.CLOSED) {
                return;
            }
            try {
                if (selKey.isConnectable()) {
                    if (channel.finishConnect()) {
                        onTcpConnected();
                    }
                }
                if (state == ConnState.CLOSED) {
                    return;
                }
                if (selKey.isReadable()) {
                    onReadable();
                }
                if (state == ConnState.CLOSED) {
                    return;
                }
                if (selKey.isWritable()) {
                    onWritable();
                }
                updateInterestOps();
            } catch (Throwable t) {
                failConnection(t, true);
            }
        }

        private void onReadable() throws IOException {
            if (endpoint.tls()) {
                readAndUnwrapTls();
            } else {
                int read = channel.read(plainReadBuf);
                if (read < 0) {
                    failConnection(new IOException("Peer closed HTTP/2 connection [" + endpoint.authority() + "]"), true);
                    return;
                }
                if (read > 0) {
                    parseFramesFromPlainReadBuf();
                }
            }
        }

        private void onWritable() throws IOException {
            if (state == ConnState.TLS_HANDSHAKING) {
                advanceTlsHandshake();
            } else {
                flushWrites();
                if (endpoint.tls()
                    && state != ConnState.CLOSED
                    && netIn != null
                    && netIn.position() > 0
                    && (netOut == null || netOut.position() == 0)) {
                    unwrapBufferedNetIn();
                }
            }
        }

        private void readAndUnwrapTls() throws IOException {
            int iterations = 0;
            int totalBytesRead = 0;
            while (state != ConnState.CLOSED
                && iterations < MAX_TLS_READ_ITERATIONS_PER_TICK
                && totalBytesRead < MAX_TLS_READ_BYTES_PER_TICK) {
                if (netOut != null && netOut.position() > 0) {
                    if (drainNetOut() == false) {
                        updateInterestOps();
                        return;
                    }
                }
                if ((state == ConnState.OPEN || state == ConnState.DRAINING)
                    && sslEngine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_WRAP) {
                    wrapAndFlushTls();
                    if (netOut != null && netOut.position() > 0) {
                        updateInterestOps();
                        return;
                    }
                }
                if (netIn.hasRemaining() == false) {
                    netIn = growBuffer(netIn, netIn.capacity() * 2);
                }
                int read = channel.read(netIn);
                if (read < 0) {
                    // Process any already-buffered TLS records before failing on TCP EOF.
                    if (netIn.position() > 0 && state != ConnState.TLS_HANDSHAKING) {
                        unwrapBufferedNetIn();
                    }
                    if (state != ConnState.CLOSED) {
                        failConnection(new IOException("Peer closed TLS HTTP/2 connection [" + endpoint.authority() + "]"), true);
                    }
                    return;
                }
                if (read > 0) {
                    iterations++;
                    totalBytesRead += read;
                }
                if (state == ConnState.TLS_HANDSHAKING) {
                    advanceTlsHandshake();
                    if (read == 0 || (state == ConnState.TLS_HANDSHAKING && netOut != null && netOut.position() > 0)) {
                        return;
                    }
                    continue;
                }
                unwrapBufferedNetIn();
                if (read == 0 || (netOut != null && netOut.position() > 0)) {
                    return;
                }
            }
        }

        private void unwrapBufferedNetIn() throws IOException {
            if (netIn == null || netIn.position() == 0 || state == ConnState.CLOSED) {
                return;
            }
            netIn.flip();
            boolean unwrappedAny = false;
            try {
                while (netIn.hasRemaining() && state != ConnState.CLOSED) {
                    SSLEngineResult res = sslEngine.unwrap(netIn, plainReadBuf);
                    if (res.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                        // Drain complete HTTP/2 frames before growing plainReadBuf so bursty multiplexed
                        // TLS responses stay within the 64 KiB buffer instead of hitting MAX_TLS_BUFFER_BYTES.
                        if (plainReadBuf.position() > 0) {
                            int posBefore = plainReadBuf.position();
                            unwrappedAny = false;
                            parseFramesFromPlainReadBuf();
                            if (state == ConnState.CLOSED) {
                                return;
                            }
                            if (plainReadBuf.position() < posBefore) {
                                continue;
                            }
                        }
                        plainReadBuf = growBuffer(
                            plainReadBuf,
                            Math.max(plainReadBuf.capacity() * 2, sslEngine.getSession().getApplicationBufferSize() + plainReadBuf.position())
                        );
                        plainReadBufGrowCount.incrementAndGet();
                    } else if (res.getStatus() == SSLEngineResult.Status.BUFFER_UNDERFLOW) {
                        break;
                    } else if (res.getStatus() == SSLEngineResult.Status.CLOSED) {
                        if (unwrappedAny) {
                            parseFramesFromPlainReadBuf();
                        }
                        failConnection(new IOException("TLS peer sent close_notify [" + endpoint.authority() + "]"), true);
                        return;
                    } else {
                        if (res.bytesProduced() > 0) {
                            unwrappedAny = true;
                        }
                        boolean ranTask = runDelegatedTasks(sslEngine);
                        boolean postWrapFlushed = false;
                        if (sslEngine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_WRAP) {
                            wrapAndFlushTls();
                            if (netOut != null && netOut.position() > 0) {
                                // TCP send buffer full during post-handshake wrap; pause unwrapping until OP_WRITE drains.
                                break;
                            }
                            postWrapFlushed = (sslEngine.getHandshakeStatus() != SSLEngineResult.HandshakeStatus.NEED_WRAP);
                        }
                        if (res.bytesConsumed() == 0 && res.bytesProduced() == 0 && ranTask == false && postWrapFlushed == false) {
                            // Guard against zero-progress spin loops during post-handshake rekey/renegotiation.
                            break;
                        }
                    }
                }
            } finally {
                netIn.compact();
            }
            if (unwrappedAny && state != ConnState.CLOSED) {
                parseFramesFromPlainReadBuf();
            }
        }

        private void advanceTlsHandshake() throws IOException {
            while (state == ConnState.TLS_HANDSHAKING) {
                // Always flush buffered TLS handshake records first so partial TCP writes never spin.
                if (netOut.position() > 0 && drainNetOut() == false) {
                    updateInterestOps();
                    return;
                }
                SSLEngineResult.HandshakeStatus hs = sslEngine.getHandshakeStatus();
                switch (hs) {
                    case NEED_TASK -> {
                        if (runDelegatedTasks(sslEngine) == false) {
                            updateInterestOps();
                            return;
                        }
                    }
                    case NEED_WRAP -> {
                        SSLEngineResult res = sslEngine.wrap(EMPTY_BYTE_BUFFER, netOut);
                        if (res.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                            netOut = growBuffer(netOut, netOut.capacity() * 2);
                            continue;
                        }
                        if (res.getStatus() == SSLEngineResult.Status.CLOSED) {
                            drainNetOut();
                            failConnection(new IOException("TLS closed during handshake wrap with [" + endpoint.authority() + "]"), true);
                            return;
                        }
                        if (drainNetOut() == false) {
                            updateInterestOps();
                            return;
                        }
                        if (res.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.FINISHED) {
                            onTlsHandshakeFinished();
                            return;
                        }
                        if (res.bytesProduced() == 0 && sslEngine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_WRAP) {
                            updateInterestOps();
                            return;
                        }
                    }
                    case NEED_UNWRAP -> {
                        netIn.flip();
                        SSLEngineResult res = sslEngine.unwrap(netIn, plainReadBuf);
                        netIn.compact();
                        if (res.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                            plainReadBuf = growBuffer(plainReadBuf, plainReadBuf.capacity() * 2);
                            plainReadBufGrowCount.incrementAndGet();
                        } else if (res.getStatus() == SSLEngineResult.Status.BUFFER_UNDERFLOW) {
                            if (netIn.hasRemaining() == false) {
                                netIn = growBuffer(netIn, netIn.capacity() * 2);
                            }
                            int read = channel.read(netIn);
                            if (read < 0) {
                                failConnection(new IOException("EOF during TLS handshake with [" + endpoint.authority() + "]"), true);
                                return;
                            }
                            if (read == 0) {
                                updateInterestOps();
                                return;
                            }
                        } else if (res.getStatus() == SSLEngineResult.Status.CLOSED) {
                            failConnection(new IOException("TLS closed during handshake with [" + endpoint.authority() + "]"), true);
                            return;
                        } else if (res.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.FINISHED) {
                            onTlsHandshakeFinished();
                            return;
                        }
                    }
                    case FINISHED, NOT_HANDSHAKING -> {
                        onTlsHandshakeFinished();
                        return;
                    }
                    default -> {
                        return;
                    }
                }
            }
        }

        private void onTlsHandshakeFinished() throws IOException {
            String alpn = sslEngine.getApplicationProtocol();
            if ("h2".equals(alpn) == false) {
                throw new IOException(
                    "TLS ALPN with [" + endpoint.authority() + "] negotiated [" + alpn + "] instead of required [h2]"
                );
            }
            enterOpenState();
            if (plainReadBuf.position() > 0 && state != ConnState.CLOSED) {
                parseFramesFromPlainReadBuf();
            }
            if (netIn != null && netIn.position() > 0 && state != ConnState.CLOSED) {
                // Unwrap already-buffered post-handshake TLS records before reading socket EOF.
                unwrapBufferedNetIn();
            }
        }

        private void flushWrites() {
            if (state == ConnState.CLOSED
                || state == ConnState.RESOLVING_DNS
                || state == ConnState.CONNECTING
                || state == ConnState.TLS_HANDSHAKING) {
                updateInterestOps();
                return;
            }
            try {
                if (endpoint.tls()) {
                    wrapAndFlushTls();
                } else {
                    while (plainWriteQueue.isEmpty() == false) {
                        ByteBuffer head = plainWriteQueue.peek();
                        channel.write(head);
                        if (head.hasRemaining()) {
                            break;
                        }
                        plainWriteQueue.poll();
                    }
                }
                updateInterestOps();
            } catch (IOException ex) {
                failConnection(ex, true);
            }
        }

        private void wrapAndFlushTls() throws IOException {
            if (drainNetOut() == false) {
                return;
            }
            // Handle post-handshake TLS records (e.g. TLS 1.3 KeyUpdate / alerts) even when no app frames are queued.
            if (drainPostHandshakeTls() == false) {
                return;
            }
            while (plainWriteQueue.isEmpty() == false) {
                ByteBuffer head = plainWriteQueue.peek();
                SSLEngineResult res = sslEngine.wrap(head, netOut);
                if (res.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                    netOut = growBuffer(netOut, netOut.capacity() * 2);
                    continue;
                }
                if (res.getStatus() == SSLEngineResult.Status.CLOSED) {
                    drainNetOut();
                    throw new IOException("SSLEngine closed during wrap");
                }
                if (head.hasRemaining() == false) {
                    plainWriteQueue.poll();
                }
                if (drainNetOut() == false) {
                    return;
                }
                boolean ranTask = false;
                if (res.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_TASK
                    || sslEngine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_TASK) {
                    ranTask = runDelegatedTasks(sslEngine);
                }
                SSLEngineResult.HandshakeStatus hs = sslEngine.getHandshakeStatus();
                if (hs == SSLEngineResult.HandshakeStatus.NEED_WRAP) {
                    if (drainPostHandshakeTls() == false) {
                        return;
                    }
                    continue;
                }
                if (hs == SSLEngineResult.HandshakeStatus.NEED_UNWRAP) {
                    // Engine requires inbound TLS records (e.g. renegotiation) before wrapping more app bytes.
                    return;
                }
                if (res.bytesConsumed() == 0 && res.bytesProduced() == 0 && ranTask == false) {
                    // Prevent selector CPU spin if SSLEngine makes zero progress on an outbound buffer.
                    return;
                }
            }
        }

        private boolean drainPostHandshakeTls() throws IOException {
            while (true) {
                SSLEngineResult.HandshakeStatus hs = sslEngine.getHandshakeStatus();
                if (hs == SSLEngineResult.HandshakeStatus.NEED_TASK) {
                    if (runDelegatedTasks(sslEngine) == false) {
                        return false;
                    }
                } else if (hs == SSLEngineResult.HandshakeStatus.NEED_WRAP) {
                    SSLEngineResult res = sslEngine.wrap(EMPTY_BYTE_BUFFER, netOut);
                    if (res.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                        netOut = growBuffer(netOut, netOut.capacity() * 2);
                        continue;
                    }
                    if (res.getStatus() == SSLEngineResult.Status.CLOSED) {
                        drainNetOut();
                        throw new IOException("SSLEngine closed during post-handshake wrap");
                    }
                    if (drainNetOut() == false) {
                        return false;
                    }
                    if (res.bytesProduced() == 0 && sslEngine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_WRAP) {
                        return false;
                    }
                } else {
                    return true;
                }
            }
        }

        private boolean drainNetOut() throws IOException {
            netOut.flip();
            try {
                while (netOut.hasRemaining()) {
                    int written = channel.write(netOut);
                    if (written == 0) {
                        return false;
                    }
                }
                return true;
            } finally {
                netOut.compact();
            }
        }

        private void updateInterestOps() {
            if (state == ConnState.CLOSED || key == null || key.isValid() == false) {
                return;
            }
            if (state == ConnState.CONNECTING) {
                key.interestOps(SelectionKey.OP_CONNECT);
                return;
            }
            if (netOut != null
                && netOut.position() > 0
                && (state == ConnState.TLS_HANDSHAKING
                    || (sslEngine != null && sslEngine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_WRAP))) {
                // Pause reads until outbound TLS handshake / KeyUpdate records drain to prevent unbounded netIn growth.
                key.interestOps(SelectionKey.OP_WRITE);
                return;
            }
            int ops = SelectionKey.OP_READ;
            if (hasPendingWrites()) {
                ops |= SelectionKey.OP_WRITE;
            }
            key.interestOps(ops);
        }

        private void parseFramesFromPlainReadBuf() throws IOException {
            plainReadBuf.flip();
            try {
                byte[] arr = plainReadBuf.array();
                int baseOff = plainReadBuf.arrayOffset();
                while (plainReadBuf.remaining() >= FRAME_HEADER_LEN && state != ConnState.CLOSED) {
                    int pos = plainReadBuf.position();
                    int p = baseOff + pos;
                    int len = ((arr[p] & 0xFF) << 16)
                        | ((arr[p + 1] & 0xFF) << 8)
                        | (arr[p + 2] & 0xFF);
                    int type = arr[p + 3] & 0xFF;
                    int flags = arr[p + 4] & 0xFF;
                    int streamId = ((arr[p + 5] & 0x7F) << 24)
                        | ((arr[p + 6] & 0xFF) << 16)
                        | ((arr[p + 7] & 0xFF) << 8)
                        | (arr[p + 8] & 0xFF);

                    if (len > LOCAL_MAX_FRAME_SIZE) {
                        throw new RescoreProtocolException(
                            "Peer HTTP/2 frame length [" + len + "] exceeds local max [" + LOCAL_MAX_FRAME_SIZE + "]"
                        );
                    }
                    if (plainReadBuf.remaining() < FRAME_HEADER_LEN + len) {
                        break;
                    }
                    int payloadOff = p + FRAME_HEADER_LEN;
                    plainReadBuf.position(pos + FRAME_HEADER_LEN + len);
                    handleFrame(type, flags, streamId, arr, payloadOff, len);
                }
            } finally {
                plainReadBuf.compact();
            }
            flushWrites();
        }

        private void handleFrame(int type, int flags, int streamId, byte[] buf, int off, int len) throws IOException {
            if (continuationStreamId != -1) {
                if (type != TYPE_CONTINUATION || streamId != continuationStreamId) {
                    throw new RescoreProtocolException("Expected HTTP/2 CONTINUATION frame for stream [" + continuationStreamId + "]");
                }
                if (headerBlockBuf.size() + len > MAX_HEADER_BLOCK_BYTES) {
                    throw new RescoreProtocolException(
                        "HTTP/2 header block exceeded max size [" + MAX_HEADER_BLOCK_BYTES + "]"
                    );
                }
                headerBlockBuf.write(buf, off, len);
                if ((flags & FLAG_END_HEADERS) != 0) {
                    int sid = continuationStreamId;
                    boolean endStream = continuationEndStream;
                    byte[] block = headerBlockBuf.toByteArray();
                    continuationStreamId = -1;
                    continuationEndStream = false;
                    if (block.length > 8192) {
                        headerBlockBuf = new ByteArrayOutputStream(512);
                    } else {
                        headerBlockBuf.reset();
                    }
                    processCompleteHeaderBlock(sid, endStream, block, 0, block.length);
                }
                return;
            }

            switch (type) {
                case TYPE_DATA -> handleDataFrame(flags, streamId, buf, off, len);
                case TYPE_HEADERS -> handleHeadersFrame(flags, streamId, buf, off, len);
                case TYPE_WINDOW_UPDATE -> handleWindowUpdateFrame(streamId, buf, off, len);
                case TYPE_SETTINGS -> handleSettingsFrame(flags, streamId, buf, off, len);
                case TYPE_PING -> handlePingFrame(flags, streamId, buf, off, len);
                case TYPE_RST_STREAM -> handleRstStreamFrame(streamId, buf, off, len);
                case TYPE_GOAWAY -> handleGoAwayFrame(streamId, buf, off, len);
                case TYPE_PRIORITY -> {
                    if (streamId == 0 || len != 5) {
                        throw new RescoreProtocolException("Invalid PRIORITY frame (stream=" + streamId + ", len=" + len + ")");
                    }
                }
                case TYPE_CONTINUATION -> throw new RescoreProtocolException("Unexpected HTTP/2 CONTINUATION frame without preceding HEADERS");
                case TYPE_PUSH_PROMISE -> throw new RescoreProtocolException("Peer sent PUSH_PROMISE despite SETTINGS_ENABLE_PUSH=0");
                default -> { /* ignore unknown extension frames per RFC 9113 §4.1 */ }
            }
        }

        private void handleSettingsFrame(int flags, int streamId, byte[] buf, int off, int len) {
            if (streamId != 0) {
                throw new RescoreProtocolException("SETTINGS frame on non-zero stream [" + streamId + "]");
            }
            if ((flags & FLAG_ACK) != 0) {
                if (len != 0) {
                    throw new RescoreProtocolException("SETTINGS ACK frame with non-zero length [" + len + "]");
                }
                return;
            }
            if ((len % 6) != 0) {
                throw new RescoreProtocolException("Invalid SETTINGS payload length [" + len + "]");
            }
            boolean windowUpdated = false;
            int end = off + len;
            for (int i = off; i < end; i += 6) {
                int id = ((buf[i] & 0xFF) << 8) | (buf[i + 1] & 0xFF);
                long val = ((long) (buf[i + 2] & 0xFF) << 24)
                    | ((long) (buf[i + 3] & 0xFF) << 16)
                    | ((long) (buf[i + 4] & 0xFF) << 8)
                    | (buf[i + 5] & 0xFF);
                switch (id) {
                    case 0x3 -> peerMaxConcurrentStreams = val;
                    case 0x4 -> {
                        if (val > Integer.MAX_VALUE) {
                            throw new RescoreProtocolException("Peer SETTINGS_INITIAL_WINDOW_SIZE overflow [" + val + "]");
                        }
                        int delta = (int) val - peerInitialWindowSize;
                        peerInitialWindowSize = (int) val;
                        for (RpcAttempt a : activeStreams.values()) {
                            long updated = (long) a.sendWindow + delta;
                            if (updated > Integer.MAX_VALUE) {
                                throw new RescoreProtocolException("HTTP/2 stream send window overflow on SETTINGS update");
                            }
                            a.sendWindow = (int) updated;
                        }
                        windowUpdated = true;
                    }
                    case 0x5 -> {
                        if (val < 16_384 || val > 16_777_215) {
                            throw new RescoreProtocolException("Invalid peer SETTINGS_MAX_FRAME_SIZE [" + val + "]");
                        }
                        peerMaxFrameSize = (int) val;
                    }
                    default -> { /* ignore */ }
                }
            }
            writeSettingsAck();
            if (windowUpdated) {
                flushFlowControlledData();
            }
            if (peerMaxConcurrentStreams == 0L && state == ConnState.OPEN) {
                // RFC 9113 §6.5.2: peer refuses new streams on this connection (load shedding / graceful drain).
                // Detach immediately so new traffic fails over or reconnects while active streams finish cleanly.
                transitionToDraining(
                    true,
                    "HTTP/2 peer advertised SETTINGS_MAX_CONCURRENT_STREAMS=0 [" + endpoint.authority() + "]"
                );
                return;
            }
            drainQueuedAttempts();
        }

        private void handlePingFrame(int flags, int streamId, byte[] buf, int off, int len) {
            if (streamId != 0) {
                throw new RescoreProtocolException("PING frame on non-zero stream [" + streamId + "]");
            }
            if (len != 8) {
                throw new RescoreProtocolException("Invalid PING frame length [" + len + "]");
            }
            if ((flags & FLAG_ACK) == 0) {
                writePingAck(buf, off);
            }
        }

        private void handleWindowUpdateFrame(int streamId, byte[] buf, int off, int len) {
            if (len != 4) {
                throw new RescoreProtocolException("Invalid WINDOW_UPDATE length [" + len + "]");
            }
            int inc = ((buf[off] & 0x7F) << 24)
                | ((buf[off + 1] & 0xFF) << 16)
                | ((buf[off + 2] & 0xFF) << 8)
                | (buf[off + 3] & 0xFF);
            if (inc <= 0) {
                throw new RescoreProtocolException("Invalid WINDOW_UPDATE increment [" + inc + "]");
            }
            if (streamId == 0) {
                if (connSendWindow + inc > Integer.MAX_VALUE) {
                    throw new RescoreProtocolException("HTTP/2 connection send window overflow");
                }
                connSendWindow += inc;
                flushFlowControlledData();
            } else {
                RpcAttempt a = activeStreams.get(streamId);
                if (a != null) {
                    long updated = (long) a.sendWindow + inc;
                    if (updated > Integer.MAX_VALUE) {
                        activeStreams.remove(streamId);
                        writeRstStream(streamId, H2_ERR_FLOW_CONTROL);
                        a.completeExceptionally(new RescoreProtocolException("HTTP/2 stream send window overflow"));
                        drainQueuedAttempts();
                        return;
                    }
                    a.sendWindow = (int) updated;
                    if (a.sendOffset < a.grpcFrame.length) {
                        writeStreamData(a);
                    }
                }
            }
        }

        private void handleHeadersFrame(int flags, int streamId, byte[] buf, int off, int len) {
            if (streamId == 0) {
                throw new RescoreProtocolException("HEADERS frame on stream 0");
            }
            int start = off;
            int end = off + len;
            if ((flags & FLAG_PADDED) != 0) {
                if (end <= start) {
                    throw new RescoreProtocolException("Truncated padded HEADERS frame");
                }
                int padLen = buf[start++] & 0xFF;
                end -= padLen;
            }
            if ((flags & FLAG_PRIORITY) != 0) {
                start += 5;
            }
            if (start > end) {
                throw new RescoreProtocolException("Invalid HEADERS frame padding/priority bounds");
            }
            int fragLen = end - start;
            if (fragLen > MAX_HEADER_BLOCK_BYTES) {
                throw new RescoreProtocolException("HTTP/2 HEADERS block exceeds max size [" + MAX_HEADER_BLOCK_BYTES + "]");
            }
            boolean endStream = (flags & FLAG_END_STREAM) != 0;
            if ((flags & FLAG_END_HEADERS) != 0) {
                processCompleteHeaderBlock(streamId, endStream, buf, start, fragLen);
            } else {
                continuationStreamId = streamId;
                continuationEndStream = endStream;
                headerBlockBuf.reset();
                headerBlockBuf.write(buf, start, fragLen);
            }
        }

        private void processCompleteHeaderBlock(int streamId, boolean endStream, byte[] block, int off, int len) {
            List<HpackCodec.Header> headers = HpackCodec.decodeHeaderBlock(block, off, len);
            RpcAttempt attempt = activeStreams.get(streamId);
            if (attempt == null) {
                return;
            }
            for (int i = 0; i < headers.size(); i++) {
                HpackCodec.Header h = headers.get(i);
                String name = h.name();
                if (":status".equals(name)) {
                    attempt.httpStatus = parseIntOrDefault(h.value(), -1);
                } else if ("grpc-status".equals(name)) {
                    attempt.grpcStatus = parseIntOrDefault(h.value().trim(), GRPC_UNKNOWN);
                } else if ("grpc-message".equals(name)) {
                    attempt.grpcMessage = HpackCodec.percentDecodeGrpcMessage(h.value());
                } else {
                    String lower = name.toLowerCase(Locale.ROOT);
                    if ("grpc-status".equals(lower)) {
                        attempt.grpcStatus = parseIntOrDefault(h.value().trim(), GRPC_UNKNOWN);
                    } else if ("grpc-message".equals(lower)) {
                        attempt.grpcMessage = HpackCodec.percentDecodeGrpcMessage(h.value());
                    }
                }
            }
            if (endStream) {
                completeStreamOnEndStream(streamId, attempt);
            }
        }

        private void handleDataFrame(int flags, int streamId, byte[] buf, int off, int len) {
            if (streamId == 0) {
                throw new RescoreProtocolException("DATA frame on stream 0");
            }
            if (len > 0) {
                connUnackedRecvBytes += len;
                if (connUnackedRecvBytes >= WINDOW_UPDATE_THRESHOLD) {
                    writeWindowUpdate(0, connUnackedRecvBytes);
                    connUnackedRecvBytes = 0;
                }
            }
            RpcAttempt attempt = activeStreams.get(streamId);
            if (attempt == null) {
                return;
            }
            int start = off;
            int end = off + len;
            if ((flags & FLAG_PADDED) != 0) {
                if (end <= start) {
                    throw new RescoreProtocolException("Truncated padded DATA frame");
                }
                int padLen = buf[start++] & 0xFF;
                end -= padLen;
                if (start > end) {
                    throw new RescoreProtocolException("Invalid DATA frame padding");
                }
            }
            int dataLen = end - start;
            if (attempt.respLen + dataLen > 5 + RescoreProtoCodec.MAX_MESSAGE_BYTES) {
                activeStreams.remove(streamId);
                writeRstStream(streamId, H2_ERR_CANCEL);
                attempt.completeExceptionally(
                    new RescoreProtocolException("gRPC response DATA exceeds max message size [" + RescoreProtoCodec.MAX_MESSAGE_BYTES + "]")
                );
                drainQueuedAttempts();
                return;
            }
            if (dataLen > 0) {
                attempt.appendData(buf, start, dataLen);
            }
            boolean endStream = (flags & FLAG_END_STREAM) != 0;
            if (endStream) {
                completeStreamOnEndStream(streamId, attempt);
            } else if (len > 0) {
                attempt.unackedRecvBytes += len;
                if (attempt.unackedRecvBytes >= WINDOW_UPDATE_THRESHOLD) {
                    writeWindowUpdate(streamId, attempt.unackedRecvBytes);
                    attempt.unackedRecvBytes = 0;
                }
            }
        }

        private void completeStreamOnEndStream(int streamId, RpcAttempt attempt) {
            activeStreams.remove(streamId);
            drainQueuedAttempts();

            int status = attempt.grpcStatus;
            if (status < 0) {
                if (attempt.httpStatus == 429
                    || attempt.httpStatus == 502
                    || attempt.httpStatus == 503
                    || attempt.httpStatus == 504) {
                    status = GRPC_UNAVAILABLE;
                } else {
                    status = GRPC_UNKNOWN;
                }
            }

            if (status == GRPC_OK) {
                byte[] raw = attempt.respBuf != null ? attempt.respBuf : EMPTY_BYTES;
                int rawLen = attempt.respLen;
                attempt.respBuf = null;
                attempt.completeSuccessRaw(raw, rawLen);
                return;
            }

            String msg = attempt.grpcMessage != null && attempt.grpcMessage.isBlank() == false
                ? attempt.grpcMessage
                : ("gRPC status " + status + (attempt.httpStatus > 0 ? " (HTTP " + attempt.httpStatus + ")" : ""));

            switch (status) {
                case GRPC_INVALID_ARGUMENT -> attempt.completeExceptionally(
                    new RescoreValidationException("external_rescore backend rejected request (INVALID_ARGUMENT): " + msg)
                );
                case GRPC_CANCELLED -> attempt.completeExceptionally(
                    new TaskCancelledException("external_rescore backend cancelled RPC: " + msg)
                );
                case GRPC_UNAVAILABLE -> shard.handleAttemptFailure(
                    attempt,
                    new RescoreProtocolException("external_rescore backend UNAVAILABLE: " + msg, GRPC_UNAVAILABLE, true),
                    true
                );
                default -> attempt.completeExceptionally(
                    new RescoreProtocolException("external_rescore backend error (grpc-status=" + status + "): " + msg, status, false)
                );
            }
        }

        private void handleRstStreamFrame(int streamId, byte[] buf, int off, int len) {
            if (streamId == 0 || len != 4) {
                throw new RescoreProtocolException("Invalid RST_STREAM frame (stream=" + streamId + ", len=" + len + ")");
            }
            int errCode = ((buf[off] & 0xFF) << 24)
                | ((buf[off + 1] & 0xFF) << 16)
                | ((buf[off + 2] & 0xFF) << 8)
                | (buf[off + 3] & 0xFF);
            RpcAttempt attempt = activeStreams.remove(streamId);
            drainQueuedAttempts();
            if (attempt == null) {
                return;
            }
            if (errCode == H2_ERR_CANCEL) {
                attempt.connection = null;
                attempt.completeExceptionally(new TaskCancelledException("gRPC stream cancelled by peer"));
                return;
            }
            attempt.connection = null;
            if (errCode == H2_ERR_REFUSED_STREAM) {
                RescoreProtocolException refusedErr = new RescoreProtocolException(
                    "Peer sent HTTP/2 RST_STREAM (error=" + errCode + ")",
                    GRPC_UNAVAILABLE,
                    true
                );
                // Per RFC 9113 §8.7, REFUSED_STREAM guarantees the stream was never processed.
                // Fail over across replicas when available on first failure; otherwise reroute without
                // letting an already-used failover flag abort recovery on a healthy/rotating peer.
                if (state == ConnState.DRAINING || endpoints.size() == 1 || attempt.retried) {
                    shard.rerouteUnsentAttempt(attempt, refusedErr);
                } else {
                    shard.handleAttemptFailure(attempt, refusedErr, true);
                }
                return;
            }
            shard.handleAttemptFailure(
                attempt,
                new RescoreProtocolException("Peer sent HTTP/2 RST_STREAM (error=" + errCode + ")", GRPC_UNAVAILABLE, false),
                false
            );
        }

        private void handleGoAwayFrame(int streamId, byte[] buf, int off, int len) {
            if (streamId != 0 || len < 8) {
                throw new RescoreProtocolException("Invalid GOAWAY frame (stream=" + streamId + ", len=" + len + ")");
            }
            int lastStreamId = ((buf[off] & 0x7F) << 24)
                | ((buf[off + 1] & 0xFF) << 16)
                | ((buf[off + 2] & 0xFF) << 8)
                | (buf[off + 3] & 0xFF);
            transitionToDraining();

            List<RpcAttempt> toRetry = new ArrayList<>();
            Iterator<Map.Entry<Integer, RpcAttempt>> it = activeStreams.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<Integer, RpcAttempt> entry = it.next();
                if (entry.getKey() > lastStreamId) {
                    toRetry.add(entry.getValue());
                    it.remove();
                }
            }
            for (RpcAttempt a : toRetry) {
                a.connection = null;
                RescoreProtocolException goAwayErr = new RescoreProtocolException(
                    "Peer sent HTTP/2 GOAWAY (lastStreamId=" + lastStreamId + ")",
                    GRPC_UNAVAILABLE,
                    true
                );
                // Per RFC 9113 §6.8, streams > lastStreamId were never processed. Fail over to another
                // replica on first attempt if multi-endpoint (avoids reconnecting to a shutting-down pod),
                // and reroute onto a fresh connection via rerouteUnsentAttempt if single-endpoint or
                // already failed over (e.g. replica B rotating connections via MaxConnectionAge).
                if (endpoints.size() > 1 && a.retried == false) {
                    shard.handleAttemptFailure(a, goAwayErr, true);
                } else {
                    shard.rerouteUnsentAttempt(a, goAwayErr);
                }
            }
        }

        private void transitionToDraining() {
            transitionToDraining(false, "HTTP/2 connection draining");
        }

        private void transitionToDraining(boolean preferEndpointFailover, String reason) {
            if (state == ConnState.OPEN) {
                state = ConnState.DRAINING;
                hasDrainDeadline = true;
                drainDeadlineNanos = System.nanoTime() + Math.max(timeoutNanos, TimeUnit.SECONDS.toNanos(5));
                shard.detachConnection(flatSlot, this);
                shard.drainingConnections.add(this);
                // Re-route any queued attempts immediately so stream-ID exhaustion, GOAWAY, or
                // SETTINGS_MAX_CONCURRENT_STREAMS=0 never strands them until RPC timeout.
                List<RpcAttempt> queued = new ArrayList<>(queuedAttempts.size());
                while (queuedAttempts.isEmpty() == false) {
                    RpcAttempt q = queuedAttempts.poll();
                    if (q != null) {
                        queued.add(q);
                    }
                }
                for (RpcAttempt a : queued) {
                    a.connection = null;
                    RescoreProtocolException drainErr = new RescoreProtocolException(reason, GRPC_UNAVAILABLE, true);
                    if (preferEndpointFailover && endpoints.size() > 1 && a.retried == false) {
                        shard.handleAttemptFailure(a, drainErr, true);
                    } else {
                        shard.rerouteUnsentAttempt(a, drainErr);
                    }
                }
            }
        }

        void failConnection(Throwable cause, boolean allowRetry) {
            if (state == ConnState.CLOSED) {
                return;
            }
            this.closeCause = cause;
            state = ConnState.CLOSED;
            shard.detachConnection(flatSlot, this);
            closeQuietly();

            List<RpcAttempt> affected = new ArrayList<>(queuedAttempts.size() + activeStreams.size());
            while (queuedAttempts.isEmpty() == false) {
                RpcAttempt q = queuedAttempts.poll();
                if (q != null) {
                    affected.add(q);
                }
            }
            affected.addAll(activeStreams.values());
            activeStreams.clear();
            for (RpcAttempt a : affected) {
                a.connection = null;
                shard.handleAttemptFailure(a, cause, allowRetry);
            }
        }

        void closeQuietly() {
            state = ConnState.CLOSED;
            if (key != null) {
                try {
                    key.cancel();
                } catch (Throwable ignored) {}
            }
            if (channel != null) {
                try {
                    channel.close();
                } catch (IOException ignored) {}
            }
        }

        private static void putFrameHeader(ByteBuffer buf, int length, int type, int flags, int streamId) {
            buf.put((byte) (length >>> 16));
            buf.put((byte) (length >>> 8));
            buf.put((byte) length);
            buf.put((byte) type);
            buf.put((byte) flags);
            buf.putInt(streamId & 0x7FFF_FFFF);
        }

        private static void putSetting(ByteBuffer buf, int id, int val) {
            buf.putShort((short) id);
            buf.putInt(val);
        }

        private static int parseIntOrDefault(String s, int fallback) {
            try {
                return Integer.parseInt(s);
            } catch (NumberFormatException ignored) {
                return fallback;
            }
        }

        private static boolean runDelegatedTasks(SSLEngine engine) {
            boolean ranAny = false;
            Runnable task;
            while ((task = engine.getDelegatedTask()) != null) {
                ranAny = true;
                task.run();
            }
            return ranAny;
        }

        private static ByteBuffer growBuffer(ByteBuffer old, int newCap) {
            if (old.capacity() >= MAX_TLS_BUFFER_BYTES) {
                throw new RescoreProtocolException(
                    "HTTP/2 I/O buffer exceeded maximum size [" + MAX_TLS_BUFFER_BYTES + "]"
                );
            }
            int targetCap = (newCap <= old.capacity() || newCap > MAX_TLS_BUFFER_BYTES)
                ? MAX_TLS_BUFFER_BYTES
                : newCap;
            ByteBuffer grown = ByteBuffer.allocate(targetCap);
            old.flip();
            grown.put(old);
            return grown;
        }

        private static SSLContext defaultSslContext() throws IOException {
            try {
                return SSLContext.getDefault();
            } catch (Exception ex) {
                throw new IOException("Failed to initialize default SSLContext", ex);
            }
        }
    }
}
