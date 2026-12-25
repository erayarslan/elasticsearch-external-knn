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

package org.elasticsearch.plugin.externalknn.driver.redis;

import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;
import org.elasticsearch.plugin.externalknn.spi.DriverContext;
import org.elasticsearch.plugin.externalknn.util.HitGatherer;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.externalknn.driver.redis.RedisEventLoop.AuthCredentials;
import org.elasticsearch.plugin.externalknn.driver.redis.RedisEventLoop.ConnectionRole;
import org.elasticsearch.plugin.externalknn.driver.redis.RedisEventLoop.PipelineSaturatedException;
import org.elasticsearch.plugin.externalknn.driver.redis.RedisEventLoop.PoolKey;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Supplier;

/**
 * Fully non-blocking, zero-dependency async RESP2 client backed by {@link RedisEventLoop}
 * with striped connection multiplexing and automatic {@code writev} pipelining.
 * <p>
 * Supports four deployment topologies:
 * <ul>
 *   <li>Open-source Redis Cluster ({@code external_knn.providers.<name>.cluster.enabled=true}): singleflight
 *       {@code CLUSTER SLOTS} discovery plus {@code MODULE LIST} auto-detection of Redis 8+
 *       built-in cluster search coordination (dispatching one round-robin {@code FT.SEARCH}
 *       with automatic failover to prevent {@code N^2} amplification, while legacy RediSearch
 *       2.x Cluster runs parallel plugin-side scatter-gather), per-shard {@link RedisReadFrom}
 *       selection, one-time {@code READONLY} handshake on replica channels, and global top-k
 *       merge via {@link HitGatherer}.</li>
 *   <li>Redis Sentinel ({@code external_knn.providers.<name>.sentinel.enabled=true}): singleflight
 *       {@code SENTINEL MASTERS} full shard auto-discovery (when no master names are configured)
 *       or {@code SENTINEL GET-MASTER-ADDR-BY-NAME} / {@code SENTINEL REPLICAS} discovery with
 *       separate optional Sentinel credentials, healthy replica filtering, and failover refresh.</li>
 *   <li>Static multi-node scatter-gather ({@code external_knn.providers.<name>.nodes}).</li>
 *   <li>Single-node Redis ({@code external_knn.providers.<name>.host} / {@code port}).</li>
 * </ul>
 */
public class AsyncRedisKnnClient implements Closeable {

    private static final Logger logger = LogManager.getLogger(AsyncRedisKnnClient.class);

    private static final long MIN_ATTEMPT_TIMEOUT_NANOS = TimeUnit.MILLISECONDS.toNanos(10);
    private static final long MIN_TOPOLOGY_REFRESH_COOLDOWN_NANOS = TimeUnit.MILLISECONDS.toNanos(500);
    private static final int MAX_AUTO_CLUSTER_FAILOVER_ATTEMPTS = 3;

    enum TopologyMode {
        STATIC,
        CLUSTER,
        SENTINEL
    }

    /** Internal signal that {@link #topologyMode} changed concurrently before discovery launched. */
    private static final class TopologyModeChangedException extends IOException {
        TopologyModeChangedException() {
            super("Redis topology mode changed concurrently");
        }
    }

    private final Executor executor;
    @Nullable
    private final ThreadContext threadContext;
    @Nullable
    private final ScheduledExecutorService scheduler;
    private final RedisEventLoop eventLoop;
    private final int maxConnectionsPerNode;
    private final int channelsPerNode;
    private final int maxInFlightPerChannel;
    private final int maxDiscoveryWaiters;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicBoolean topologyRefreshRequested = new AtomicBoolean(false);
    private final AtomicLong topologyGeneration = new AtomicLong(0L);
    private final AtomicLong lastRefreshRequestNanos = new AtomicLong(0L);
    private final AtomicInteger roundRobinCounter = new AtomicInteger(0);
    private final AtomicInteger clusterNodeRoundRobinCounter = new AtomicInteger(0);
    private final AtomicInteger clusterFallbackRoundRobinCounter = new AtomicInteger(0);
    private final AtomicInteger seedRotationCounter = new AtomicInteger(0);
    private final AtomicInteger sentinelRotationCounter = new AtomicInteger(0);

    private final Object discoveryLock = new Object();
    private final Object credentialsLock = new Object();
    private boolean discoveryInFlight = false;
    private long discoveryInFlightGen = -1L;
    @Nullable
    private TopologyMode discoveryInFlightMode = null;
    private long refreshRequestSeq = 0L;
    private final List<DiscoveryWaiter> discoveryWaiters = new ArrayList<>();
    @Nullable
    private ScheduledFuture<?> discoveryWaiterSweepFuture;

    private volatile AuthCredentials dataCredentials;
    private volatile AuthCredentials sentinelCredentials;

    private volatile String singleHost;
    private volatile int singlePort;
    private volatile List<String> configuredNodeSpecs;
    private volatile List<RedisEndpoint> seedEndpoints;
    private volatile List<PoolKey> staticTargets;
    private volatile long timeoutNanos;
    private volatile TopologyMode topologyMode;
    private volatile long topologyRefreshIntervalNanos;
    private volatile boolean allowPartialResults;
    private volatile RedisReadFrom readFrom;

    private volatile String sentinelMaster;
    private volatile List<String> sentinelMasters;
    private volatile List<String> sentinelNodeSpecs;
    private volatile List<String> resolvedSentinelMasterNames;
    private volatile List<RedisEndpoint> sentinelEndpoints;

    @Nullable
    private volatile TopologySnapshot cachedTopology;

    /**
     * Single-node convenience constructor.
     */
    public AsyncRedisKnnClient(
        Executor executor,
        String host,
        int port,
        @Nullable SecureString username,
        @Nullable SecureString password,
        TimeValue timeout,
        int maxConnections
    ) {
        this(
            executor,
            null,
            host,
            port,
            List.of(),
            username,
            password,
            timeout,
            maxConnections,
            Math.min(2, maxConnections),
            128,
            false,
            TimeValue.timeValueSeconds(30),
            true,
            RedisReadFrom.MASTER,
            false,
            "",
            List.of(),
            List.of(),
            null,
            null
        );
    }

    /**
     * Cluster-capable constructor defaulting {@code readFrom} to {@link RedisReadFrom#MASTER}.
     */
    public AsyncRedisKnnClient(
        Executor executor,
        String host,
        int port,
        List<String> nodeSpecs,
        @Nullable SecureString username,
        @Nullable SecureString password,
        TimeValue timeout,
        int maxConnectionsPerNode,
        boolean clusterEnabled,
        TimeValue topologyRefreshInterval,
        boolean allowPartialResults
    ) {
        this(
            executor,
            null,
            host,
            port,
            nodeSpecs,
            username,
            password,
            timeout,
            maxConnectionsPerNode,
            Math.min(2, maxConnectionsPerNode),
            128,
            clusterEnabled,
            topologyRefreshInterval,
            allowPartialResults,
            RedisReadFrom.MASTER,
            false,
            "",
            List.of(),
            List.of(),
            null,
            null
        );
    }

    /**
     * Cluster-capable constructor with explicit {@link RedisReadFrom}.
     */
    public AsyncRedisKnnClient(
        Executor executor,
        String host,
        int port,
        List<String> nodeSpecs,
        @Nullable SecureString username,
        @Nullable SecureString password,
        TimeValue timeout,
        int maxConnectionsPerNode,
        boolean clusterEnabled,
        TimeValue topologyRefreshInterval,
        boolean allowPartialResults,
        RedisReadFrom readFrom
    ) {
        this(
            executor,
            null,
            host,
            port,
            nodeSpecs,
            username,
            password,
            timeout,
            maxConnectionsPerNode,
            Math.min(2, maxConnectionsPerNode),
            128,
            clusterEnabled,
            topologyRefreshInterval,
            allowPartialResults,
            readFrom,
            false,
            "",
            List.of(),
            List.of(),
            null,
            null
        );
    }

    /**
     * Sentinel + Cluster constructor using default multiplexing stripe parameters.
     */
    public AsyncRedisKnnClient(
        Executor executor,
        String host,
        int port,
        List<String> nodeSpecs,
        @Nullable SecureString username,
        @Nullable SecureString password,
        TimeValue timeout,
        int maxConnectionsPerNode,
        boolean clusterEnabled,
        TimeValue topologyRefreshInterval,
        boolean allowPartialResults,
        RedisReadFrom readFrom,
        boolean sentinelEnabled,
        @Nullable String sentinelMaster,
        List<String> sentinelMasters,
        List<String> sentinelNodeSpecs,
        @Nullable SecureString sentinelUsername,
        @Nullable SecureString sentinelPassword
    ) {
        this(
            executor,
            null,
            host,
            port,
            nodeSpecs,
            username,
            password,
            timeout,
            maxConnectionsPerNode,
            Math.min(2, maxConnectionsPerNode),
            128,
            clusterEnabled,
            topologyRefreshInterval,
            allowPartialResults,
            readFrom,
            sentinelEnabled,
            sentinelMaster,
            sentinelMasters,
            sentinelNodeSpecs,
            sentinelUsername,
            sentinelPassword
        );
    }

    /**
     * Full constructor without explicit {@link ThreadContext} (convenience overload for unit tests).
     */
    public AsyncRedisKnnClient(
        Executor executor,
        String host,
        int port,
        List<String> nodeSpecs,
        @Nullable SecureString username,
        @Nullable SecureString password,
        TimeValue timeout,
        int maxConnectionsPerNode,
        int channelsPerNode,
        int maxInFlightPerChannel,
        boolean clusterEnabled,
        TimeValue topologyRefreshInterval,
        boolean allowPartialResults,
        RedisReadFrom readFrom,
        boolean sentinelEnabled,
        @Nullable String sentinelMaster,
        List<String> sentinelMasters,
        List<String> sentinelNodeSpecs,
        @Nullable SecureString sentinelUsername,
        @Nullable SecureString sentinelPassword
    ) {
        this(
            executor,
            null,
            host,
            port,
            nodeSpecs,
            username,
            password,
            timeout,
            maxConnectionsPerNode,
            channelsPerNode,
            maxInFlightPerChannel,
            clusterEnabled,
            topologyRefreshInterval,
            allowPartialResults,
            readFrom,
            sentinelEnabled,
            sentinelMaster,
            sentinelMasters,
            sentinelNodeSpecs,
            sentinelUsername,
            sentinelPassword
        );
    }

    /**
     * Full constructor supporting static multi-node shards, Redis Cluster, Redis Sentinel, and
     * single-node deployments with explicit {@link ThreadContext}, multiplexing stripe, and
     * backpressure configuration.
     */
    public AsyncRedisKnnClient(
        Executor executor,
        @Nullable ThreadContext threadContext,
        String host,
        int port,
        List<String> nodeSpecs,
        @Nullable SecureString username,
        @Nullable SecureString password,
        TimeValue timeout,
        int maxConnectionsPerNode,
        int channelsPerNode,
        int maxInFlightPerChannel,
        boolean clusterEnabled,
        TimeValue topologyRefreshInterval,
        boolean allowPartialResults,
        RedisReadFrom readFrom,
        boolean sentinelEnabled,
        @Nullable String sentinelMaster,
        List<String> sentinelMasters,
        List<String> sentinelNodeSpecs,
        @Nullable SecureString sentinelUsername,
        @Nullable SecureString sentinelPassword
    ) {
        this(
            executor,
            threadContext,
            null,
            DriverContext.DEFAULT_MAX_WORKER_THREADS,
            null,
            host,
            port,
            nodeSpecs,
            username,
            password,
            timeout,
            maxConnectionsPerNode,
            channelsPerNode,
            maxInFlightPerChannel,
            clusterEnabled,
            topologyRefreshInterval,
            allowPartialResults,
            readFrom,
            sentinelEnabled,
            sentinelMaster,
            sentinelMasters,
            sentinelNodeSpecs,
            sentinelUsername,
            sentinelPassword
        );
    }

    /**
     * Full constructor supporting static multi-node shards, Redis Cluster, Redis Sentinel,
     * shared DNS concurrency permits, scheduled discovery waiter sweeping, and backpressure.
     */
    public AsyncRedisKnnClient(
        Executor executor,
        @Nullable ThreadContext threadContext,
        @Nullable ScheduledExecutorService scheduler,
        int maxWorkerThreads,
        @Nullable Semaphore sharedDnsPermits,
        String host,
        int port,
        List<String> nodeSpecs,
        @Nullable SecureString username,
        @Nullable SecureString password,
        TimeValue timeout,
        int maxConnectionsPerNode,
        int channelsPerNode,
        int maxInFlightPerChannel,
        boolean clusterEnabled,
        TimeValue topologyRefreshInterval,
        boolean allowPartialResults,
        RedisReadFrom readFrom,
        boolean sentinelEnabled,
        @Nullable String sentinelMaster,
        List<String> sentinelMasters,
        List<String> sentinelNodeSpecs,
        @Nullable SecureString sentinelUsername,
        @Nullable SecureString sentinelPassword
    ) {
        this(
            new DriverContext(executor, threadContext, scheduler, maxWorkerThreads, sharedDnsPermits),
            host,
            port,
            nodeSpecs,
            username,
            password,
            timeout,
            maxConnectionsPerNode,
            channelsPerNode,
            maxInFlightPerChannel,
            clusterEnabled,
            topologyRefreshInterval,
            allowPartialResults,
            readFrom,
            sentinelEnabled,
            sentinelMaster,
            sentinelMasters,
            sentinelNodeSpecs,
            sentinelUsername,
            sentinelPassword
        );
    }

    AsyncRedisKnnClient(
        DriverContext context,
        String host,
        int port,
        List<String> nodeSpecs,
        @Nullable SecureString username,
        @Nullable SecureString password,
        TimeValue timeout,
        int maxConnectionsPerNode,
        int channelsPerNode,
        int maxInFlightPerChannel,
        boolean clusterEnabled,
        TimeValue topologyRefreshInterval,
        boolean allowPartialResults,
        RedisReadFrom readFrom,
        boolean sentinelEnabled,
        @Nullable String sentinelMaster,
        List<String> sentinelMasters,
        List<String> sentinelNodeSpecs,
        @Nullable SecureString sentinelUsername,
        @Nullable SecureString sentinelPassword
    ) {
        if (maxConnectionsPerNode < 1) {
            throw new IllegalArgumentException("maxConnections must be >= 1, got [" + maxConnectionsPerNode + "]");
        }
        if (channelsPerNode < 1) {
            throw new IllegalArgumentException("channelsPerNode must be >= 1, got [" + channelsPerNode + "]");
        }
        if (maxInFlightPerChannel < 1) {
            throw new IllegalArgumentException("maxInFlightPerChannel must be >= 1, got [" + maxInFlightPerChannel + "]");
        }
        this.executor = context.executor();
        this.threadContext = context.threadContext();
        this.scheduler = context.scheduler();
        this.topologyMode = resolveTopologyMode(clusterEnabled, sentinelEnabled);
        this.maxConnectionsPerNode = maxConnectionsPerNode;
        this.channelsPerNode = Math.min(channelsPerNode, maxConnectionsPerNode);
        this.maxInFlightPerChannel = maxInFlightPerChannel;
        this.maxDiscoveryWaiters = Math.max(32, Math.min(2048, this.channelsPerNode * this.maxInFlightPerChannel * 4));
        this.singleHost = Objects.requireNonNull(host, "host must not be null");
        this.singlePort = port;
        this.configuredNodeSpecs = nodeSpecs == null ? List.of() : List.copyOf(nodeSpecs);
        this.seedEndpoints = RedisDriverSettings.resolveConfiguredEndpoints(this.configuredNodeSpecs, this.singleHost, this.singlePort);
        this.staticTargets = buildStaticTargets(this.seedEndpoints);
        this.timeoutNanos = Math.max(1L, Objects.requireNonNull(timeout, "timeout must not be null").nanos());
        this.topologyRefreshIntervalNanos = Math.max(
            1L,
            Objects.requireNonNull(topologyRefreshInterval, "topologyRefreshInterval must not be null").nanos()
        );
        this.allowPartialResults = allowPartialResults;
        this.readFrom = Objects.requireNonNull(readFrom, "readFrom must not be null");

        this.sentinelMaster = sentinelMaster == null ? "" : sentinelMaster;
        this.sentinelMasters = sentinelMasters == null ? List.of() : List.copyOf(sentinelMasters);
        this.sentinelNodeSpecs = sentinelNodeSpecs == null ? List.of() : List.copyOf(sentinelNodeSpecs);
        this.resolvedSentinelMasterNames = RedisDriverSettings.resolveSentinelMasterNames(this.sentinelMaster, this.sentinelMasters);
        this.sentinelEndpoints = RedisDriverSettings.resolveSentinelEndpoints(
            this.sentinelNodeSpecs,
            this.configuredNodeSpecs,
            this.singleHost,
            this.singlePort
        );

        this.dataCredentials = buildCredentials(
            username,
            password,
            RedisDriverSettings.USERNAME.getKey(),
            RedisDriverSettings.PASSWORD.getKey()
        );
        try {
            this.sentinelCredentials = buildCredentials(
                sentinelUsername,
                sentinelPassword,
                RedisDriverSettings.SENTINEL_USERNAME.getKey(),
                RedisDriverSettings.SENTINEL_PASSWORD.getKey()
            );
        } catch (RuntimeException ex) {
            this.dataCredentials.clear();
            throw ex;
        }

        // Bound DNS concurrency strictly below shared callback thread headroom so blocking
        // InetAddress.getByName() calls can never starve callbacks or HTTP/2 completions.
        int maxConcurrentDnsHosts = RedisEventLoop.computeMaxConcurrentDnsHosts(this.maxConnectionsPerNode, context.maxWorkerThreads());
        this.eventLoop = new RedisEventLoop(
            context,
            this.channelsPerNode,
            this.maxInFlightPerChannel,
            maxConcurrentDnsHosts,
            InetAddress::getByName,
            this::credentialsFor
        );
    }

    private static TopologyMode resolveTopologyMode(boolean clusterEnabled, boolean sentinelEnabled) {
        if (clusterEnabled && sentinelEnabled) {
            throw new IllegalArgumentException("cluster.enabled and sentinel.enabled cannot both be true");
        }
        if (clusterEnabled) {
            return TopologyMode.CLUSTER;
        }
        if (sentinelEnabled) {
            return TopologyMode.SENTINEL;
        }
        return TopologyMode.STATIC;
    }

    static void validateCredentials(
        @Nullable SecureString username,
        @Nullable SecureString password,
        @Nullable SecureString sentinelUsername,
        @Nullable SecureString sentinelPassword
    ) {
        AuthCredentials data = buildCredentials(
            username,
            password,
            RedisDriverSettings.USERNAME.getKey(),
            RedisDriverSettings.PASSWORD.getKey()
        );
        data.clear();
        AuthCredentials sentinel = buildCredentials(
            sentinelUsername,
            sentinelPassword,
            RedisDriverSettings.SENTINEL_USERNAME.getKey(),
            RedisDriverSettings.SENTINEL_PASSWORD.getKey()
        );
        sentinel.clear();
    }

    /**
     * Atomically validates and updates both data-node and Sentinel credentials (used during keystore reload).
     * Neither credential set is mutated if either fails validation.
     */
    public void reloadCredentials(
        @Nullable SecureString username,
        @Nullable SecureString password,
        @Nullable SecureString sentinelUsername,
        @Nullable SecureString sentinelPassword
    ) {
        AuthCredentials nextData = buildCredentials(
            username,
            password,
            RedisDriverSettings.USERNAME.getKey(),
            RedisDriverSettings.PASSWORD.getKey()
        );
        final AuthCredentials nextSentinel;
        try {
            nextSentinel = buildCredentials(
                sentinelUsername,
                sentinelPassword,
                RedisDriverSettings.SENTINEL_USERNAME.getKey(),
                RedisDriverSettings.SENTINEL_PASSWORD.getKey()
            );
        } catch (RuntimeException e) {
            nextData.clear();
            throw e;
        }
        synchronized (credentialsLock) {
            if (closed.get()) {
                nextData.clear();
                nextSentinel.clear();
                return;
            }
            boolean dataChanged = nextData.equals(this.dataCredentials) == false;
            boolean sentinelChanged = nextSentinel.equals(this.sentinelCredentials) == false;
            if (dataChanged) {
                AuthCredentials prevData = this.dataCredentials;
                this.dataCredentials = nextData;
                eventLoop.resetDataConnections("Redis credentials rotated", prevData::clear);
            } else {
                nextData.clear();
            }
            if (sentinelChanged) {
                AuthCredentials prevSentinel = this.sentinelCredentials;
                this.sentinelCredentials = nextSentinel;
                eventLoop.resetRoleConnections(ConnectionRole.SENTINEL, "Redis Sentinel credentials rotated", prevSentinel::clear);
            } else {
                nextSentinel.clear();
            }
            if (dataChanged || sentinelChanged) {
                invalidateTopology();
            }
        }
    }

    /**
     * Atomically updates Redis data-node credentials and resets pooled data-plane connections.
     */
    public void updateCredentials(@Nullable SecureString username, @Nullable SecureString password) {
        AuthCredentials next = buildCredentials(
            username,
            password,
            RedisDriverSettings.USERNAME.getKey(),
            RedisDriverSettings.PASSWORD.getKey()
        );
        synchronized (credentialsLock) {
            if (closed.get()) {
                next.clear();
                return;
            }
            if (next.equals(this.dataCredentials) == false) {
                AuthCredentials prev = this.dataCredentials;
                this.dataCredentials = next;
                eventLoop.resetDataConnections("Redis credentials rotated", prev::clear);
                invalidateTopology();
            } else {
                next.clear();
            }
        }
    }

    /**
     * Atomically updates Redis Sentinel credentials and resets pooled Sentinel connections.
     */
    public void updateSentinelCredentials(@Nullable SecureString sentinelUsername, @Nullable SecureString sentinelPassword) {
        AuthCredentials next = buildCredentials(
            sentinelUsername,
            sentinelPassword,
            RedisDriverSettings.SENTINEL_USERNAME.getKey(),
            RedisDriverSettings.SENTINEL_PASSWORD.getKey()
        );
        synchronized (credentialsLock) {
            if (closed.get()) {
                next.clear();
                return;
            }
            if (next.equals(this.sentinelCredentials) == false) {
                AuthCredentials prev = this.sentinelCredentials;
                this.sentinelCredentials = next;
                eventLoop.resetRoleConnections(ConnectionRole.SENTINEL, "Redis Sentinel credentials rotated", prev::clear);
                invalidateTopology();
            } else {
                next.clear();
            }
        }
    }

    /**
     * Atomically validates and applies all dynamic endpoint and topology settings in a single
     * update so multi-setting {@code _cluster/settings} changes never expose torn host/port,
     * mode, or Sentinel states.
     */
    public void updateTopologySettings(
        String host,
        int port,
        List<String> nodes,
        boolean clusterEnabled,
        TimeValue topologyRefreshInterval,
        boolean allowPartialResults,
        RedisReadFrom readFrom,
        boolean sentinelEnabled,
        @Nullable String sentinelMaster,
        List<String> sentinelMasters,
        List<String> sentinelNodes
    ) {
        Objects.requireNonNull(host, "host must not be null");
        Objects.requireNonNull(topologyRefreshInterval, "topologyRefreshInterval must not be null");
        Objects.requireNonNull(readFrom, "readFrom must not be null");
        TopologyMode nextMode = resolveTopologyMode(clusterEnabled, sentinelEnabled);
        List<String> nextNodes = nodes == null ? List.of() : List.copyOf(nodes);
        String nextSentinelMaster = sentinelMaster == null ? "" : sentinelMaster;
        List<String> nextSentinelMasters = sentinelMasters == null ? List.of() : List.copyOf(sentinelMasters);
        List<String> nextSentinelNodeSpecs = sentinelNodes == null ? List.of() : List.copyOf(sentinelNodes);

        List<RedisEndpoint> nextSeedEndpoints = RedisDriverSettings.resolveConfiguredEndpoints(nextNodes, host, port);
        List<PoolKey> nextStaticTargets = buildStaticTargets(nextSeedEndpoints);
        List<String> nextResolvedMasterNames = RedisDriverSettings.resolveSentinelMasterNames(nextSentinelMaster, nextSentinelMasters);
        List<RedisEndpoint> nextSentinelEndpoints = RedisDriverSettings.resolveSentinelEndpoints(
            nextSentinelNodeSpecs,
            nextNodes,
            host,
            port
        );
        long nextRefreshNanos = Math.max(1L, topologyRefreshInterval.nanos());

        boolean leftSentinel;
        boolean leftCluster;
        boolean switchedToMasterOnly;
        boolean shouldResetSentinelConnections;
        boolean shouldEvictStatic;
        long evictGen;
        synchronized (discoveryLock) {
            boolean modeChanged = (this.topologyMode != nextMode);
            leftSentinel = modeChanged && this.topologyMode == TopologyMode.SENTINEL;
            leftCluster = modeChanged && this.topologyMode == TopologyMode.CLUSTER;
            switchedToMasterOnly = (modeChanged == false && this.readFrom != RedisReadFrom.MASTER && readFrom == RedisReadFrom.MASTER);
            boolean seedEndpointsChanged = nextSeedEndpoints.equals(this.seedEndpoints) == false;
            boolean sentinelMastersChanged = nextResolvedMasterNames.equals(this.resolvedSentinelMasterNames) == false;
            boolean sentinelEndpointsChanged = nextSentinelEndpoints.equals(this.sentinelEndpoints) == false;
            boolean sentinelReplicaDiscoveryNeeded = (nextMode == TopologyMode.SENTINEL
                && this.readFrom == RedisReadFrom.MASTER
                && readFrom != RedisReadFrom.MASTER);

            if (modeChanged || seedEndpointsChanged || sentinelMastersChanged || sentinelEndpointsChanged || sentinelReplicaDiscoveryNeeded) {
                invalidateTopologyLocked();
            }

            this.singleHost = host;
            this.singlePort = port;
            this.configuredNodeSpecs = nextNodes;
            this.seedEndpoints = nextSeedEndpoints;
            this.staticTargets = nextStaticTargets;
            this.topologyMode = nextMode;
            this.topologyRefreshIntervalNanos = nextRefreshNanos;
            this.allowPartialResults = allowPartialResults;
            this.readFrom = readFrom;
            this.sentinelMaster = nextSentinelMaster;
            this.sentinelMasters = nextSentinelMasters;
            this.resolvedSentinelMasterNames = nextResolvedMasterNames;
            this.sentinelNodeSpecs = nextSentinelNodeSpecs;
            this.sentinelEndpoints = nextSentinelEndpoints;

            shouldResetSentinelConnections = sentinelEndpointsChanged && nextMode == TopologyMode.SENTINEL;
            shouldEvictStatic = (nextMode == TopologyMode.STATIC) && (modeChanged || seedEndpointsChanged);
            evictGen = this.topologyGeneration.get();
        }
        if (leftSentinel) {
            eventLoop.resetRoleConnections(ConnectionRole.SENTINEL, "Redis Sentinel mode disabled");
            eventLoop.resetRoleConnections(ConnectionRole.SENTINEL_REPLICA, "Redis Sentinel mode disabled");
        } else if (shouldResetSentinelConnections) {
            eventLoop.resetRoleConnections(ConnectionRole.SENTINEL, "Redis Sentinel endpoints updated");
        }
        if (leftCluster) {
            eventLoop.resetRoleConnections(ConnectionRole.DATA_REPLICA, "Redis Cluster mode disabled");
        }
        if (switchedToMasterOnly) {
            if (nextMode == TopologyMode.CLUSTER) {
                eventLoop.resetRoleConnections(ConnectionRole.DATA_REPLICA, "Redis read_from switched to master");
            } else if (nextMode == TopologyMode.SENTINEL) {
                eventLoop.resetRoleConnections(ConnectionRole.SENTINEL_REPLICA, "Redis read_from switched to master");
            }
        }
        if (shouldEvictStatic) {
            evictUnusedConnections(evictGen, TopologyMode.STATIC, Set.of());
        }
    }

    public void updateHost(String newHost) {
        Objects.requireNonNull(newHost, "host must not be null");
        EndpointRefreshOutcome outcome = EndpointRefreshOutcome.NONE;
        synchronized (discoveryLock) {
            if (newHost.equals(this.singleHost) == false) {
                this.singleHost = newHost;
                outcome = refreshSeedEndpointsLocked();
            }
        }
        applyEndpointRefreshOutcome(outcome);
    }

    public void updatePort(int newPort) {
        EndpointRefreshOutcome outcome = EndpointRefreshOutcome.NONE;
        synchronized (discoveryLock) {
            if (newPort != this.singlePort) {
                this.singlePort = newPort;
                outcome = refreshSeedEndpointsLocked();
            }
        }
        applyEndpointRefreshOutcome(outcome);
    }

    public void updateNodes(List<String> newNodes) {
        List<String> copy = newNodes == null ? List.of() : List.copyOf(newNodes);
        EndpointRefreshOutcome outcome = EndpointRefreshOutcome.NONE;
        synchronized (discoveryLock) {
            if (copy.equals(this.configuredNodeSpecs) == false) {
                this.configuredNodeSpecs = copy;
                outcome = refreshSeedEndpointsLocked();
            }
        }
        applyEndpointRefreshOutcome(outcome);
    }

    public void updateTimeout(TimeValue newTimeout) {
        this.timeoutNanos = Math.max(1L, Objects.requireNonNull(newTimeout, "timeout must not be null").nanos());
    }

    /**
     * Atomically updates cluster and Sentinel enablement together so transitions between
     * Cluster and Sentinel modes succeed in a single dynamic cluster settings update.
     */
    public void updateTopologyMode(boolean clusterEnabled, boolean sentinelEnabled) {
        TopologyMode nextMode = resolveTopologyMode(clusterEnabled, sentinelEnabled);
        boolean switchedToStatic = false;
        boolean leftSentinel = false;
        boolean leftCluster = false;
        long evictGen;
        synchronized (discoveryLock) {
            if (this.topologyMode != nextMode) {
                leftSentinel = (this.topologyMode == TopologyMode.SENTINEL);
                leftCluster = (this.topologyMode == TopologyMode.CLUSTER);
                this.topologyMode = nextMode;
                invalidateTopologyLocked();
                switchedToStatic = (nextMode == TopologyMode.STATIC);
            }
            evictGen = this.topologyGeneration.get();
        }
        if (leftSentinel) {
            eventLoop.resetRoleConnections(ConnectionRole.SENTINEL, "Redis Sentinel mode disabled");
            eventLoop.resetRoleConnections(ConnectionRole.SENTINEL_REPLICA, "Redis Sentinel mode disabled");
        }
        if (leftCluster) {
            eventLoop.resetRoleConnections(ConnectionRole.DATA_REPLICA, "Redis Cluster mode disabled");
        }
        if (switchedToStatic) {
            evictUnusedConnections(evictGen, TopologyMode.STATIC, Set.of());
        }
    }

    public void updateClusterEnabled(boolean enabled) {
        synchronized (discoveryLock) {
            updateTopologyMode(enabled, this.topologyMode == TopologyMode.SENTINEL);
        }
    }

    public void updateSentinelEnabled(boolean enabled) {
        synchronized (discoveryLock) {
            updateTopologyMode(this.topologyMode == TopologyMode.CLUSTER, enabled);
        }
    }

    public void updateSentinelMaster(String master) {
        String normalized = master == null ? "" : master;
        synchronized (discoveryLock) {
            if (normalized.equals(this.sentinelMaster) == false) {
                this.sentinelMaster = normalized;
                this.resolvedSentinelMasterNames = RedisDriverSettings.resolveSentinelMasterNames(this.sentinelMaster, this.sentinelMasters);
                invalidateTopologyLocked();
            }
        }
    }

    public void updateSentinelMasters(List<String> masters) {
        List<String> copy = masters == null ? List.of() : List.copyOf(masters);
        synchronized (discoveryLock) {
            if (copy.equals(this.sentinelMasters) == false) {
                this.sentinelMasters = copy;
                this.resolvedSentinelMasterNames = RedisDriverSettings.resolveSentinelMasterNames(this.sentinelMaster, this.sentinelMasters);
                invalidateTopologyLocked();
            }
        }
    }

    public void updateSentinelNodes(List<String> nodes) {
        List<String> copy = nodes == null ? List.of() : List.copyOf(nodes);
        boolean changed = false;
        synchronized (discoveryLock) {
            if (copy.equals(this.sentinelNodeSpecs) == false) {
                this.sentinelNodeSpecs = copy;
                this.sentinelEndpoints = RedisDriverSettings.resolveSentinelEndpoints(
                    this.sentinelNodeSpecs,
                    this.configuredNodeSpecs,
                    this.singleHost,
                    this.singlePort
                );
                invalidateTopologyLocked();
                changed = true;
            }
        }
        if (changed) {
            eventLoop.resetRoleConnections(ConnectionRole.SENTINEL, "Redis Sentinel endpoints updated");
        }
    }

    public void updateTopologyRefreshInterval(TimeValue newInterval) {
        this.topologyRefreshIntervalNanos = Math.max(1L, Objects.requireNonNull(newInterval, "interval must not be null").nanos());
    }

    public void updateAllowPartialResults(boolean allow) {
        this.allowPartialResults = allow;
    }

    public void updateReadFrom(RedisReadFrom newReadFrom) {
        Objects.requireNonNull(newReadFrom, "readFrom must not be null");
        TopologyMode modeSnapshot;
        boolean switchedToMasterOnly;
        synchronized (discoveryLock) {
            RedisReadFrom prev = this.readFrom;
            modeSnapshot = this.topologyMode;
            switchedToMasterOnly = (prev != RedisReadFrom.MASTER && newReadFrom == RedisReadFrom.MASTER);
            if (this.topologyMode == TopologyMode.SENTINEL && prev == RedisReadFrom.MASTER && newReadFrom != RedisReadFrom.MASTER) {
                invalidateTopologyLocked();
            }
            this.readFrom = newReadFrom;
        }
        if (switchedToMasterOnly) {
            if (modeSnapshot == TopologyMode.CLUSTER) {
                eventLoop.resetRoleConnections(ConnectionRole.DATA_REPLICA, "Redis read_from switched to master");
            } else if (modeSnapshot == TopologyMode.SENTINEL) {
                eventLoop.resetRoleConnections(ConnectionRole.SENTINEL_REPLICA, "Redis read_from switched to master");
            }
        }
    }

    private record EndpointRefreshOutcome(boolean shouldEvictStatic, boolean shouldResetSentinelConnections, long generation) {
        static final EndpointRefreshOutcome NONE = new EndpointRefreshOutcome(false, false, -1L);
    }

    private EndpointRefreshOutcome refreshSeedEndpointsLocked() {
        List<RedisEndpoint> resolved = RedisDriverSettings.resolveConfiguredEndpoints(this.configuredNodeSpecs, this.singleHost, this.singlePort);
        this.seedEndpoints = resolved;
        this.staticTargets = buildStaticTargets(resolved);
        List<RedisEndpoint> nextSentinelEndpoints = RedisDriverSettings.resolveSentinelEndpoints(
            this.sentinelNodeSpecs,
            this.configuredNodeSpecs,
            this.singleHost,
            this.singlePort
        );
        boolean sentinelEndpointsChanged = nextSentinelEndpoints.equals(this.sentinelEndpoints) == false;
        this.sentinelEndpoints = nextSentinelEndpoints;
        invalidateTopologyLocked();
        return new EndpointRefreshOutcome(
            this.topologyMode == TopologyMode.STATIC,
            sentinelEndpointsChanged && this.topologyMode == TopologyMode.SENTINEL,
            this.topologyGeneration.get()
        );
    }

    private void applyEndpointRefreshOutcome(EndpointRefreshOutcome outcome) {
        if (outcome.shouldResetSentinelConnections()) {
            eventLoop.resetRoleConnections(ConnectionRole.SENTINEL, "Redis Sentinel endpoints updated");
        }
        if (outcome.shouldEvictStatic()) {
            evictUnusedConnections(outcome.generation(), TopologyMode.STATIC, Set.of());
        }
    }

    private static List<PoolKey> buildStaticTargets(List<RedisEndpoint> endpoints) {
        List<PoolKey> targets = new ArrayList<>(endpoints.size());
        for (RedisEndpoint ep : endpoints) {
            targets.add(new PoolKey(ep, ConnectionRole.DATA_MASTER));
        }
        return List.copyOf(targets);
    }

    void invalidateTopology() {
        synchronized (discoveryLock) {
            invalidateTopologyLocked();
        }
    }

    private void invalidateTopologyLocked() {
        this.topologyGeneration.incrementAndGet();
        this.cachedTopology = null;
        this.refreshRequestSeq++;
        this.topologyRefreshRequested.set(true);
    }

    public String host() {
        return singleHost;
    }

    public int port() {
        return singlePort;
    }

    public int maxConnections() {
        return maxConnectionsPerNode;
    }

    public int channelsPerNode() {
        return channelsPerNode;
    }

    public int maxInFlightPerChannel() {
        return maxInFlightPerChannel;
    }

    public List<RedisEndpoint> seedEndpoints() {
        return seedEndpoints;
    }

    public RedisReadFrom readFrom() {
        return readFrom;
    }

    long timeoutNanos() {
        return timeoutNanos;
    }

    /**
     * Executes an asynchronous, auto-pipelined RediSearch KNN {@code FT.SEARCH} across the
     * configured Redis endpoint or discovered Redis Cluster / Sentinel shards, gathering
     * the global top-{@code k} results before completing {@code listener}.
     */
    public void searchKnn(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String redisFilter,
        DistanceMetric metric,
        ActionListener<KnnHitList> listener
    ) {
        searchKnn(index, vectorField, vector, idField, k, redisFilter, metric, null, null, null, listener);
    }

    /**
     * Executes an asynchronous, auto-pipelined RediSearch KNN {@code FT.SEARCH} with optional
     * {@code keyIdPrefix} ({@code RETURN 1 __vec_dist}), per-query {@code efRuntime}, and
     * {@code hybridPolicy}.
     */
    public void searchKnn(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String redisFilter,
        DistanceMetric metric,
        @Nullable String keyIdPrefix,
        @Nullable Integer efRuntime,
        @Nullable RedisHybridPolicy hybridPolicy,
        ActionListener<KnnHitList> listener
    ) {
        searchKnnInternal(index, vectorField, vector, idField, k, redisFilter, metric, keyIdPrefix, efRuntime, hybridPolicy, true, listener);
    }

    /**
     * Package-private fast path for {@link RedisKnnDriver}: skips redundant single-shard
     * deduplication/sorting when hits are immediately fed into {@link ShardPartitioner#partition},
     * which sorts and deduplicates every slice (retaining max score per {@code ext_id}).
     */
    void searchKnnForPartitioning(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String redisFilter,
        DistanceMetric metric,
        @Nullable String keyIdPrefix,
        @Nullable Integer efRuntime,
        @Nullable RedisHybridPolicy hybridPolicy,
        ActionListener<KnnHitList> listener
    ) {
        searchKnnInternal(
            index,
            vectorField,
            vector,
            idField,
            k,
            redisFilter,
            metric,
            keyIdPrefix,
            efRuntime,
            hybridPolicy,
            false,
            listener
        );
    }

    /**
     * Executes an asynchronous, single-shard targeted RediSearch KNN {@code FT.SEARCH} for
     * Elasticsearch shard {@code shardId} without cross-shard Redis scatter-gather.
     * <p>
     * Routing rules by topology mode:
     * <ul>
     *   <li>Static ({@code nodes} / {@code host:port}): targets {@code nodes[shardId % nodes.size()]}.</li>
     *   <li>Sentinel ({@code sentinel.enabled=true}): targets the deterministic shard slot
     *       {@code shardId % totalMonitoredShards} (preserving configured {@code sentinel.masters} order
     *       or natural master-name order from {@code SENTINEL MASTERS}, honoring {@code read_from} with
     *       single-shard replica-to-master fallback under {@code replica_preferred}, and never shifting
     *       onto an adjacent shard when the target slot is down).</li>
     *   <li>Redis Cluster ({@code cluster.enabled=true}): dispatches 1 round-robin query on
     *       Redis 8+ built-in cluster search, or targets deterministic start-slot-ordered shard
     *       {@code shardId % shards.size()} on legacy RediSearch 2.x clusters.</li>
     * </ul>
     */
    public void searchKnnForShard(
        int shardId,
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String redisFilter,
        DistanceMetric metric,
        @Nullable String keyIdPrefix,
        @Nullable Integer efRuntime,
        @Nullable RedisHybridPolicy hybridPolicy,
        ActionListener<KnnHitList> listener
    ) {
        searchKnnForShardInternal(
            shardId,
            index,
            vectorField,
            vector,
            idField,
            k,
            redisFilter,
            metric,
            keyIdPrefix,
            efRuntime,
            hybridPolicy,
            true,
            listener
        );
    }

    /**
     * Package-private fast path for shard-local execution in {@link RedisKnnDriver}: skips redundant
     * single-reply deduplication because the caller immediately sorts and deduplicates via
     * {@link ShardPartitioner#sortAndDeduplicate(long[], float[], int)}.
     */
    void searchKnnForShardLocal(
        int shardId,
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String redisFilter,
        DistanceMetric metric,
        @Nullable String keyIdPrefix,
        @Nullable Integer efRuntime,
        @Nullable RedisHybridPolicy hybridPolicy,
        ActionListener<KnnHitList> listener
    ) {
        searchKnnForShardInternal(
            shardId,
            index,
            vectorField,
            vector,
            idField,
            k,
            redisFilter,
            metric,
            keyIdPrefix,
            efRuntime,
            hybridPolicy,
            false,
            listener
        );
    }

    private void searchKnnForShardInternal(
        int shardId,
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String redisFilter,
        DistanceMetric metric,
        @Nullable String keyIdPrefix,
        @Nullable Integer efRuntime,
        @Nullable RedisHybridPolicy hybridPolicy,
        boolean deduplicateSingleReply,
        ActionListener<KnnHitList> listener
    ) {
        if (closed.get()) {
            listener.onFailure(new ClientClosedException("Redis KNN client is closed"));
            return;
        }
        if (shardId < 0) {
            listener.onFailure(new IllegalArgumentException("shardId must be >= 0, got [" + shardId + "]"));
            return;
        }
        final ByteBuffer commandBuffer = Resp2Codec.encodeFtSearchCommand(
            index,
            vectorField,
            vector,
            idField,
            k,
            redisFilter,
            keyIdPrefix,
            efRuntime,
            hybridPolicy
        );
        final Resp2Codec.FtSearchDecodeSpec decodeSpec = Resp2Codec.FtSearchDecodeSpec.of(idField, keyIdPrefix, metric, k);
        final long deadlineNanos = System.nanoTime() + timeoutNanos;
        dispatchSearchKnnForShard(shardId, commandBuffer, decodeSpec, keyIdPrefix, k, deduplicateSingleReply, deadlineNanos, false, listener);
    }

    private void dispatchSearchKnnForShard(
        int shardId,
        ByteBuffer commandBuffer,
        Resp2Codec.FtSearchDecodeSpec decodeSpec,
        @Nullable String keyIdPrefix,
        int k,
        boolean deduplicateSingleReply,
        long deadlineNanos,
        boolean retriedOnModeChange,
        ActionListener<KnnHitList> listener
    ) {
        final TopologyMode mode = this.topologyMode;

        if (mode == TopologyMode.STATIC) {
            List<PoolKey> targets = this.staticTargets;
            if (targets.isEmpty()) {
                listener.onFailure(new IOException("No Redis target endpoints available"));
                return;
            }
            PoolKey target = targets.get(Math.floorMod(shardId, targets.size()));
            tryShardTargetAttempt(
                List.of(target),
                0,
                false,
                mode,
                commandBuffer,
                decodeSpec,
                keyIdPrefix,
                k,
                deduplicateSingleReply,
                deadlineNanos,
                listener
            );
            return;
        }

        resolveShardsAsync(mode, deadlineNanos, false, new ActionListener<>() {
            @Override
            public void onResponse(TopologySnapshot snapshot) {
                ConnectionRole replicaRole = mode == TopologyMode.CLUSTER ? ConnectionRole.DATA_REPLICA : ConnectionRole.SENTINEL_REPLICA;
                if (mode == TopologyMode.CLUSTER && snapshot.builtInClusterSearch()) {
                    String partialCoverageMsg = null;
                    if (snapshot.failedDiscoveryCount() > 0) {
                        requestTopologyRefreshWithCooldown();
                        if (AsyncRedisKnnClient.this.allowPartialResults == false) {
                            Exception err = snapshot.discoveryError() != null
                                ? snapshot.discoveryError()
                                : new IOException(
                                    "Redis Cluster has [" + snapshot.failedDiscoveryCount() + "] uncovered slot range(s)"
                                );
                            listener.onFailure(err);
                            return;
                        }
                        partialCoverageMsg = "Redis Cluster has ["
                            + snapshot.failedDiscoveryCount()
                            + "] uncovered slot range(s); returning partial results";
                    }
                    final BuiltInClusterSelection clusterSelection;
                    try {
                        clusterSelection = snapshot.builtInClusterSelection(AsyncRedisKnnClient.this.readFrom, replicaRole);
                    } catch (Exception e) {
                        listener.onFailure(e);
                        return;
                    }
                    searchBuiltInClusterNode(
                        clusterSelection,
                        partialCoverageMsg,
                        commandBuffer,
                        decodeSpec,
                        keyIdPrefix,
                        k,
                        deduplicateSingleReply,
                        deadlineNanos,
                        listener
                    );
                    return;
                }
                if (mode == TopologyMode.CLUSTER && snapshot.failedDiscoveryCount() > 0) {
                    // In legacy CLUSTER shard mode, uncovered slot ranges shrink shards.size() and would
                    // silently shift shardId % shards.size() onto the wrong master; fail safely instead.
                    requestTopologyRefreshWithCooldown();
                    Exception err = snapshot.discoveryError() != null
                        ? snapshot.discoveryError()
                        : new IOException(
                            "Redis Cluster shard [" + shardId + "] unavailable: "
                                + snapshot.failedDiscoveryCount()
                                + " uncovered slot range(s)"
                        );
                    listener.onFailure(err);
                    return;
                }
                ClusterShard shard = snapshot.indexedShard(shardId);
                if (shard == null) {
                    requestTopologyRefreshWithCooldown();
                    Exception err = snapshot.discoveryError() != null
                        ? snapshot.discoveryError()
                        : new IOException("Redis shard [" + shardId + "] is currently unavailable");
                    listener.onFailure(err);
                    return;
                }
                final List<PoolKey> plan;
                try {
                    int ticket = Math.floorMod(roundRobinCounter.getAndIncrement(), Integer.MAX_VALUE);
                    plan = buildSingleShardTargetPlan(shard, AsyncRedisKnnClient.this.readFrom, replicaRole, ticket);
                } catch (Exception e) {
                    if (e instanceof IOException) {
                        requestTopologyRefreshWithCooldown();
                    }
                    listener.onFailure(e);
                    return;
                }
                tryShardTargetAttempt(
                    plan,
                    0,
                    false,
                    mode,
                    commandBuffer,
                    decodeSpec,
                    keyIdPrefix,
                    k,
                    deduplicateSingleReply,
                    deadlineNanos,
                    listener
                );
            }

            @Override
            public void onFailure(Exception e) {
                if (e instanceof TopologyModeChangedException
                    && retriedOnModeChange == false
                    && closed.get() == false
                    && RedisEventLoop.isExpired(System.nanoTime(), deadlineNanos) == false) {
                    dispatchSearchKnnForShard(
                        shardId,
                        commandBuffer,
                        decodeSpec,
                        keyIdPrefix,
                        k,
                        deduplicateSingleReply,
                        deadlineNanos,
                        true,
                        listener
                    );
                    return;
                }
                listener.onFailure(e);
            }
        });
    }

    private List<PoolKey> buildSingleShardTargetPlan(
        ClusterShard shard,
        RedisReadFrom policy,
        ConnectionRole replicaRole,
        int shardSeed
    ) throws IOException {
        PoolKey master = new PoolKey(shard.master(), ConnectionRole.DATA_MASTER);
        List<RedisEndpoint> replicas = shard.replicas();
        return switch (policy) {
            case MASTER -> List.of(master);
            case REPLICA_ONLY -> {
                if (replicas.isEmpty()) {
                    throw new IOException(
                        "No replica available for Redis shard mastered by [" + shard.master() + "] with read_from=replica_only"
                    );
                }
                int start = Math.floorMod(shardSeed, replicas.size());
                if (replicas.size() == 1) {
                    yield List.of(new PoolKey(replicas.get(0), replicaRole));
                }
                yield List.of(
                    new PoolKey(replicas.get(start), replicaRole),
                    new PoolKey(replicas.get((start + 1) % replicas.size()), replicaRole)
                );
            }
            case REPLICA_PREFERRED -> {
                if (replicas.isEmpty()) {
                    yield List.of(master);
                }
                int start = Math.floorMod(shardSeed, replicas.size());
                yield List.of(new PoolKey(replicas.get(start), replicaRole), master);
            }
            case ANY -> {
                int total = 1 + replicas.size();
                if (total == 1) {
                    yield List.of(master);
                }
                int firstIdx = Math.floorMod(shardSeed, total);
                int secondIdx = (firstIdx + 1) % total;
                PoolKey first = firstIdx == 0 ? master : new PoolKey(replicas.get(firstIdx - 1), replicaRole);
                PoolKey second = secondIdx == 0 ? master : new PoolKey(replicas.get(secondIdx - 1), replicaRole);
                yield List.of(first, second);
            }
        };
    }

    private void tryShardTargetAttempt(
        List<PoolKey> plan,
        int attempt,
        boolean followedRedirect,
        TopologyMode mode,
        ByteBuffer commandBuffer,
        Resp2Codec.FtSearchDecodeSpec decodeSpec,
        @Nullable String keyIdPrefix,
        int k,
        boolean deduplicateSingleReply,
        long deadlineNanos,
        ActionListener<KnnHitList> listener
    ) {
        if (closed.get()) {
            listener.onFailure(new ClientClosedException("Redis KNN client is closed"));
            return;
        }
        long now = System.nanoTime();
        long attemptDeadlineNanos = computeBuiltInClusterAttemptDeadline(now, deadlineNanos, plan.size() - attempt);
        PoolKey target = plan.get(attempt);
        eventLoop.sendFtSearch(target, commandBuffer.duplicate(), decodeSpec, attemptDeadlineNanos, new ActionListener<>() {
            @Override
            public void onResponse(Object reply) {
                final KnnHitList gathered;
                try {
                    KnnHitList parsed = reply instanceof KnnHitList hitList
                        ? hitList
                        : Resp2Codec.parseFtSearchResponse(reply, decodeSpec.idField(), keyIdPrefix, decodeSpec.metric(), k);
                    if (deduplicateSingleReply == false && parsed.size() <= k) {
                        gathered = parsed;
                    } else {
                        gathered = HitGatherer.gatherTopK(List.of(parsed), k);
                    }
                } catch (Exception e) {
                    handleFailure(e);
                    return;
                }
                listener.onResponse(gathered);
            }

            @Override
            public void onFailure(Exception e) {
                handleFailure(e);
            }

            private void handleFailure(Exception e) {
                if (isTopologyTriggeringError(e) && mode != TopologyMode.STATIC) {
                    requestTopologyRefreshWithCooldown();
                }
                boolean retryable = e != null
                    && (e instanceof ClientClosedException) == false
                    && (e instanceof PipelineSaturatedException || isTopologyTriggeringError(e));
                if (retryable
                    && closed.get() == false
                    && AsyncRedisKnnClient.this.topologyMode == mode
                    && (deadlineNanos - System.nanoTime()) >= MIN_ATTEMPT_TIMEOUT_NANOS) {
                    if (mode == TopologyMode.CLUSTER
                        && followedRedirect == false
                        && AsyncRedisKnnClient.this.readFrom != RedisReadFrom.REPLICA_ONLY) {
                        RedisEndpoint redirectEp = tryParseClusterMovedEndpoint(e, target.endpoint().host());
                        if (redirectEp != null && redirectEp.equals(target.endpoint()) == false) {
                            List<PoolKey> redirectedPlan = new ArrayList<>(1 + Math.max(0, plan.size() - attempt - 1));
                            PoolKey redirectKey = new PoolKey(redirectEp, ConnectionRole.DATA_MASTER);
                            redirectedPlan.add(redirectKey);
                            for (int pIdx = attempt + 1; pIdx < plan.size(); pIdx++) {
                                PoolKey fallback = plan.get(pIdx);
                                if (fallback.equals(redirectKey) == false) {
                                    redirectedPlan.add(fallback);
                                }
                            }
                            tryShardTargetAttempt(
                                redirectedPlan,
                                0,
                                true,
                                mode,
                                commandBuffer,
                                decodeSpec,
                                keyIdPrefix,
                                k,
                                deduplicateSingleReply,
                                deadlineNanos,
                                listener
                            );
                            return;
                        }
                    }
                    if ((attempt + 1) < plan.size()) {
                        tryShardTargetAttempt(
                            plan,
                            attempt + 1,
                            followedRedirect,
                            mode,
                            commandBuffer,
                            decodeSpec,
                            keyIdPrefix,
                            k,
                            deduplicateSingleReply,
                            deadlineNanos,
                            listener
                        );
                        return;
                    }
                }
                listener.onFailure(e);
            }
        });
    }

    private void searchKnnInternal(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String redisFilter,
        DistanceMetric metric,
        @Nullable String keyIdPrefix,
        @Nullable Integer efRuntime,
        @Nullable RedisHybridPolicy hybridPolicy,
        boolean deduplicateSingleReply,
        ActionListener<KnnHitList> listener
    ) {
        if (closed.get()) {
            listener.onFailure(new ClientClosedException("Redis KNN client is closed"));
            return;
        }
        final ByteBuffer commandBuffer = Resp2Codec.encodeFtSearchCommand(
            index,
            vectorField,
            vector,
            idField,
            k,
            redisFilter,
            keyIdPrefix,
            efRuntime,
            hybridPolicy
        );
        final Resp2Codec.FtSearchDecodeSpec decodeSpec = Resp2Codec.FtSearchDecodeSpec.of(idField, keyIdPrefix, metric, k);
        final long deadlineNanos = System.nanoTime() + timeoutNanos;
        dispatchSearchKnn(commandBuffer, decodeSpec, keyIdPrefix, k, deduplicateSingleReply, deadlineNanos, false, listener);
    }

    private void dispatchSearchKnn(
        ByteBuffer commandBuffer,
        Resp2Codec.FtSearchDecodeSpec decodeSpec,
        @Nullable String keyIdPrefix,
        int k,
        boolean deduplicateSingleReply,
        long deadlineNanos,
        boolean retriedOnModeChange,
        ActionListener<KnnHitList> listener
    ) {
        final TopologyMode mode = this.topologyMode;

        if (mode == TopologyMode.STATIC) {
            List<PoolKey> targets = this.staticTargets;
            List<List<PoolKey>> staticPlans = new ArrayList<>(targets.size());
            for (PoolKey t : targets) {
                staticPlans.add(List.of(t));
            }
            scatterAndGather(
                new TargetSelection(staticPlans, 0, null),
                mode,
                commandBuffer,
                decodeSpec,
                keyIdPrefix,
                k,
                deduplicateSingleReply,
                deadlineNanos,
                listener
            );
            return;
        }

        resolveShardsAsync(mode, deadlineNanos, false, new ActionListener<>() {
            @Override
            public void onResponse(TopologySnapshot snapshot) {
                ConnectionRole replicaRole = mode == TopologyMode.CLUSTER ? ConnectionRole.DATA_REPLICA : ConnectionRole.SENTINEL_REPLICA;
                if (mode == TopologyMode.CLUSTER && snapshot.builtInClusterSearch()) {
                    String partialCoverageMsg = null;
                    if (snapshot.failedDiscoveryCount() > 0) {
                        requestTopologyRefreshWithCooldown();
                        if (AsyncRedisKnnClient.this.allowPartialResults == false) {
                            Exception err = snapshot.discoveryError() != null
                                ? snapshot.discoveryError()
                                : new IOException(
                                    "Redis Cluster has [" + snapshot.failedDiscoveryCount() + "] uncovered slot range(s)"
                                );
                            listener.onFailure(err);
                            return;
                        }
                        partialCoverageMsg = "Redis Cluster has ["
                            + snapshot.failedDiscoveryCount()
                            + "] uncovered slot range(s); returning partial results";
                    }
                    final BuiltInClusterSelection clusterSelection;
                    try {
                        clusterSelection = snapshot.builtInClusterSelection(AsyncRedisKnnClient.this.readFrom, replicaRole);
                    } catch (Exception e) {
                        listener.onFailure(e);
                        return;
                    }
                    searchBuiltInClusterNode(
                        clusterSelection,
                        partialCoverageMsg,
                        commandBuffer,
                        decodeSpec,
                        keyIdPrefix,
                        k,
                        deduplicateSingleReply,
                        deadlineNanos,
                        listener
                    );
                    return;
                }
                final TargetSelection selection;
                try {
                    selection = selectShardTargets(
                        snapshot.shards(),
                        AsyncRedisKnnClient.this.readFrom,
                        replicaRole,
                        snapshot.failedDiscoveryCount(),
                        snapshot.discoveryError()
                    );
                } catch (Exception e) {
                    listener.onFailure(e);
                    return;
                }
                scatterAndGather(
                    selection,
                    mode,
                    commandBuffer,
                    decodeSpec,
                    keyIdPrefix,
                    k,
                    deduplicateSingleReply,
                    deadlineNanos,
                    listener
                );
            }

            @Override
            public void onFailure(Exception e) {
                if (e instanceof TopologyModeChangedException
                    && retriedOnModeChange == false
                    && closed.get() == false
                    && RedisEventLoop.isExpired(System.nanoTime(), deadlineNanos) == false) {
                    dispatchSearchKnn(commandBuffer, decodeSpec, keyIdPrefix, k, deduplicateSingleReply, deadlineNanos, true, listener);
                    return;
                }
                listener.onFailure(e);
            }
        });
    }

    /**
     * Non-blocking singleflight topology resolution: when cache is warm and matches the current
     * topology generation, completes synchronously outside the lock; when cold/dirty, coalesces
     * concurrent callers onto a single async discovery flight while preserving each waiter's
     * own {@link ThreadContext} and individual request deadline.
     */
    private void resolveShardsAsync(
        TopologyMode mode,
        long deadlineNanos,
        boolean retriedOnLeaderTimeout,
        ActionListener<TopologySnapshot> listener
    ) {
        if (closed.get()) {
            listener.onFailure(new ClientClosedException("Redis KNN client is closed"));
            return;
        }
        if (this.topologyMode != mode) {
            listener.onFailure(new TopologyModeChangedException());
            return;
        }
        long now = System.nanoTime();
        if (RedisEventLoop.isExpired(now, deadlineNanos)) {
            listener.onFailure(new TimeoutException("Timed out waiting for Redis topology discovery"));
            return;
        }
        // Read topologyRefreshRequested BEFORE cachedTopology (strictly reverse of writer order)
        // so a racing caller never observes a pre-refresh dirty snapshot paired with refresh==false.
        boolean refreshRequested = topologyRefreshRequested.get();
        long currentGen = topologyGeneration.get();
        TopologySnapshot snapshot = cachedTopology;
        if (refreshRequested == false
            && snapshot != null
            && snapshot.generation() == currentGen
            && snapshot.mode() == mode
            && RedisEventLoop.isExpired(now, snapshot.expiresAtNanos()) == false) {
            listener.onResponse(snapshot);
            return;
        }

        // Capture the caller's own ThreadContext BEFORE joining singleflight waiters so no user
        // request ever inherits another user's security headers or degradation response headers.
        final Supplier<ThreadContext.StoredContext> waiterContext = threadContext != null ? threadContext.newRestorableContext(true) : null;

        TopologySnapshot warmSnapshot = null;
        boolean clientClosed = false;
        boolean modeChanged = false;
        boolean callerExpired = false;
        boolean waiterSaturated = false;
        boolean startDiscovery = false;
        long launchGen = -1L;
        long launchRefreshSeq = -1L;
        TopologySnapshot previousSnapshot = null;
        List<DiscoveryWaiter> expiredWaiters = null;

        synchronized (discoveryLock) {
            if (closed.get()) {
                clientClosed = true;
            } else if (this.topologyMode != mode) {
                modeChanged = true;
            } else {
                now = System.nanoTime();
                if (RedisEventLoop.isExpired(now, deadlineNanos)) {
                    callerExpired = true;
                } else {
                    boolean lockedRefreshRequested = topologyRefreshRequested.get();
                    currentGen = topologyGeneration.get();
                    snapshot = cachedTopology;
                    if (lockedRefreshRequested == false
                        && snapshot != null
                        && snapshot.generation() == currentGen
                        && snapshot.mode() == mode
                        && RedisEventLoop.isExpired(now, snapshot.expiresAtNanos()) == false) {
                        warmSnapshot = snapshot;
                    } else {
                        expiredWaiters = pruneExpiredDiscoveryWaitersLocked(now);
                        if (discoveryWaiters.size() >= maxDiscoveryWaiters) {
                            waiterSaturated = true;
                        } else {
                            discoveryWaiters.add(
                                new DiscoveryWaiter(
                                    currentGen,
                                    mode,
                                    deadlineNanos,
                                    retriedOnLeaderTimeout,
                                    waiterContext,
                                    listener,
                                    new AtomicBoolean(false)
                                )
                            );
                            scheduleDiscoveryWaiterSweepLocked(now);
                            if (discoveryInFlight == false || discoveryInFlightGen != currentGen || discoveryInFlightMode != mode) {
                                discoveryInFlight = true;
                                discoveryInFlightGen = currentGen;
                                discoveryInFlightMode = mode;
                                startDiscovery = true;
                                launchGen = currentGen;
                                launchRefreshSeq = this.refreshRequestSeq;
                                previousSnapshot = (snapshot != null && snapshot.mode() == mode) ? snapshot : null;
                            }
                        }
                    }
                }
            }
        }

        if (expiredWaiters != null && expiredWaiters.isEmpty() == false) {
            TimeoutException expiredErr = new TimeoutException("Timed out waiting for Redis topology discovery");
            dispatchWaiterNotifications(expiredWaiters, null, expiredErr, true);
        }

        // Invoke outside discoveryLock to prevent lock-inversion or re-entrant deadlock.
        if (clientClosed) {
            listener.onFailure(new ClientClosedException("Redis KNN client is closed"));
            return;
        }
        if (modeChanged) {
            listener.onFailure(new TopologyModeChangedException());
            return;
        }
        if (callerExpired) {
            listener.onFailure(new TimeoutException("Timed out waiting for Redis topology discovery"));
            return;
        }
        if (waiterSaturated) {
            listener.onFailure(
                new PipelineSaturatedException(
                    "Redis topology discovery waiter queue saturated (max=" + maxDiscoveryWaiters + ")"
                )
            );
            return;
        }
        if (warmSnapshot != null) {
            listener.onResponse(warmSnapshot);
            return;
        }

        if (startDiscovery) {
            final long expectedGen = launchGen;
            final long expectedRefreshSeq = launchRefreshSeq;
            final TopologySnapshot previous = previousSnapshot;
            // Base singleflight discovery budget on provider timeoutNanos so a near-expired leader
            // never aborts discovery with 0 packets sent and pins stale topology for 500ms; each
            // individual waiter still enforces its own waiter.deadlineNanos().
            final long providerBudgetNanos = Math.max(MIN_ATTEMPT_TIMEOUT_NANOS, this.timeoutNanos);
            final long discoveryDeadlineNanos;
            if (previous != null && previous.shards().isEmpty() == false) {
                long refreshBudget = Math.max(MIN_ATTEMPT_TIMEOUT_NANOS, providerBudgetNanos / 2L);
                discoveryDeadlineNanos = now + refreshBudget;
            } else {
                long rem = deadlineNanos - now;
                discoveryDeadlineNanos = now + Math.max(rem, providerBudgetNanos);
            }
            ActionListener<DiscoveryResult> completion = new ActionListener<>() {
                @Override
                public void onResponse(DiscoveryResult discovered) {
                    boolean shortTtl = discovered.degradedReplicaDiscovery() || discovered.failedDiscoveryCount() > 0;
                    long ttlNanos = shortTtl
                        ? Math.min(topologyRefreshIntervalNanos, MIN_TOPOLOGY_REFRESH_COOLDOWN_NANOS)
                        : topologyRefreshIntervalNanos;
                    long expiresAt = System.nanoTime() + ttlNanos;
                    TopologySnapshot fresh = new TopologySnapshot(
                        discovered.shards(),
                        discovered.indexedShards(),
                        expiresAt,
                        expectedGen,
                        mode,
                        discovered.failedDiscoveryCount(),
                        discovered.firstError(),
                        discovered.builtInClusterSearch()
                    );
                    if (mode == TopologyMode.CLUSTER
                        && discovered.builtInClusterSearch()
                        && (previous == null || previous.builtInClusterSearch() == false)) {
                        logger.info(
                            "Auto-detected Redis 8+ built-in cluster search across [{}] shard(s); dispatching one round-robin "
                                + "FT.SEARCH per query to prevent N^2 amplification (use independent standalone or Sentinel-managed "
                                + "shards with cluster-enabled no for full plugin-side scatter-gather)",
                            discovered.shards().size()
                        );
                    }
                    boolean shouldEvict = false;
                    synchronized (discoveryLock) {
                        if (closed.get() == false && topologyGeneration.get() == expectedGen && AsyncRedisKnnClient.this.topologyMode == mode) {
                            cachedTopology = fresh;
                            if (refreshRequestSeq == expectedRefreshSeq) {
                                topologyRefreshRequested.set(false);
                            }
                            shouldEvict = true;
                        }
                    }
                    if (shouldEvict) {
                        ConnectionRole replicaRole = mode == TopologyMode.CLUSTER
                            ? ConnectionRole.DATA_REPLICA
                            : ConnectionRole.SENTINEL_REPLICA;
                        evictUnusedConnections(expectedGen, mode, collectActivePoolKeys(discovered.shards(), replicaRole, mode));
                    }
                    completeDiscoveryWaiters(expectedGen, mode, fresh, null);
                }

                @Override
                public void onFailure(Exception err) {
                    TopologySnapshot retained = null;
                    synchronized (discoveryLock) {
                        if (closed.get() == false
                            && topologyGeneration.get() == expectedGen
                            && AsyncRedisKnnClient.this.topologyMode == mode
                            && previous != null
                            && previous.shards().isEmpty() == false) {
                            long backoffNanos = Math.min(topologyRefreshIntervalNanos, MIN_TOPOLOGY_REFRESH_COOLDOWN_NANOS);
                            retained = new TopologySnapshot(
                                previous.shards(),
                                previous.indexedShards(),
                                System.nanoTime() + backoffNanos,
                                expectedGen,
                                mode,
                                previous.failedDiscoveryCount(),
                                previous.discoveryError(),
                                previous.builtInClusterSearch()
                            );
                            cachedTopology = retained;
                            if (refreshRequestSeq == expectedRefreshSeq) {
                                topologyRefreshRequested.set(false);
                            }
                        }
                    }
                    if (retained != null) {
                        logger.warn(
                            "Failed to refresh Redis topology ({}); retaining previous [{}] shard(s)",
                            err.getMessage(),
                            retained.shards().size()
                        );
                        completeDiscoveryWaiters(expectedGen, mode, retained, null);
                    } else {
                        completeDiscoveryWaiters(expectedGen, mode, null, err);
                    }
                }
            };

            // Stash ThreadContext so background CLUSTER SLOTS / SENTINEL discovery never captures any user's context.
            if (threadContext != null) {
                try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                    launchDiscovery(mode, previous, discoveryDeadlineNanos, completion);
                }
            } else {
                launchDiscovery(mode, previous, discoveryDeadlineNanos, completion);
            }
        }
    }

    private void launchDiscovery(
        TopologyMode mode,
        @Nullable TopologySnapshot previous,
        long discoveryDeadlineNanos,
        ActionListener<DiscoveryResult> completion
    ) {
        try {
            if (mode == TopologyMode.CLUSTER) {
                discoverClusterShardsAsync(previous, discoveryDeadlineNanos, completion);
            } else {
                discoverSentinelShardsAsync(previous, discoveryDeadlineNanos, completion);
            }
        } catch (Exception e) {
            completion.onFailure(e);
        } catch (Throwable t) {
            completion.onFailure(new IOException("Unexpected failure launching Redis topology discovery", t));
            throw t;
        }
    }

    @Nullable
    private List<DiscoveryWaiter> pruneExpiredDiscoveryWaitersLocked(long nowNanos) {
        if (discoveryWaiters.isEmpty()) {
            return null;
        }
        List<DiscoveryWaiter> expired = null;
        Iterator<DiscoveryWaiter> it = discoveryWaiters.iterator();
        while (it.hasNext()) {
            DiscoveryWaiter w = it.next();
            if (RedisEventLoop.isExpired(nowNanos, w.deadlineNanos())) {
                it.remove();
                if (w.completed().compareAndSet(false, true)) {
                    if (expired == null) {
                        expired = new ArrayList<>();
                    }
                    expired.add(w);
                }
            }
        }
        return expired;
    }

    private void scheduleDiscoveryWaiterSweepLocked(long nowNanos) {
        if (scheduler == null || closed.get() || discoveryWaiters.isEmpty()) {
            return;
        }
        if (discoveryWaiterSweepFuture != null && discoveryWaiterSweepFuture.isDone() == false) {
            return;
        }
        long minRemainingNanos = Long.MAX_VALUE;
        for (DiscoveryWaiter w : discoveryWaiters) {
            long rem = w.deadlineNanos() - nowNanos;
            if (rem < minRemainingNanos) {
                minRemainingNanos = rem;
            }
        }
        long delayMs = Math.max(5L, Math.min(250L, TimeUnit.NANOSECONDS.toMillis(Math.max(0L, minRemainingNanos))));
        try {
            discoveryWaiterSweepFuture = scheduler.schedule(this::sweepExpiredDiscoveryWaiters, delayMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ignored) {
            // Scheduler shutting down; close() or discovery completion will drain remaining waiters.
        }
    }

    private void sweepExpiredDiscoveryWaiters() {
        List<DiscoveryWaiter> expired;
        synchronized (discoveryLock) {
            discoveryWaiterSweepFuture = null;
            if (closed.get() || discoveryWaiters.isEmpty()) {
                return;
            }
            long now = System.nanoTime();
            expired = pruneExpiredDiscoveryWaitersLocked(now);
            if (discoveryWaiters.isEmpty() == false) {
                scheduleDiscoveryWaiterSweepLocked(now);
            }
        }
        if (expired != null && expired.isEmpty() == false) {
            TimeoutException expiredErr = new TimeoutException("Timed out waiting for Redis topology discovery");
            // Always dispatch off Elasticsearch's single-threaded ThreadPool.scheduler() even for 1 waiter.
            dispatchWaiterNotifications(expired, null, expiredErr, true);
        }
    }

    private void completeDiscoveryWaiters(
        long completedGen,
        @Nullable TopologyMode completedMode,
        @Nullable TopologySnapshot snapshot,
        @Nullable Exception error
    ) {
        List<DiscoveryWaiter> toComplete = new ArrayList<>();
        synchronized (discoveryLock) {
            if (completedGen < 0L) {
                discoveryInFlight = false;
                discoveryInFlightMode = null;
                for (DiscoveryWaiter w : discoveryWaiters) {
                    if (w.completed().compareAndSet(false, true)) {
                        toComplete.add(w);
                    }
                }
                discoveryWaiters.clear();
            } else {
                if (discoveryInFlightGen == completedGen && discoveryInFlightMode == completedMode) {
                    discoveryInFlight = false;
                    discoveryInFlightMode = null;
                }
                Iterator<DiscoveryWaiter> it = discoveryWaiters.iterator();
                while (it.hasNext()) {
                    DiscoveryWaiter w = it.next();
                    if (w.generation() == completedGen && w.mode() == completedMode) {
                        it.remove();
                        if (w.completed().compareAndSet(false, true)) {
                            toComplete.add(w);
                        }
                    }
                }
            }
            if (discoveryWaiters.isEmpty() && discoveryWaiterSweepFuture != null) {
                discoveryWaiterSweepFuture.cancel(false);
                discoveryWaiterSweepFuture = null;
            }
        }
        dispatchWaiterNotifications(toComplete, snapshot, error, false);
    }

    private void dispatchWaiterNotifications(
        List<DiscoveryWaiter> toComplete,
        @Nullable TopologySnapshot snapshot,
        @Nullable Exception error,
        boolean forceAsync
    ) {
        int count = toComplete.size();
        for (int i = 0; i < count; i++) {
            final DiscoveryWaiter waiter = toComplete.get(i);
            Runnable notify = () -> notifySingleWaiter(waiter, snapshot, error);
            if (forceAsync || count > 1) {
                try {
                    if (threadContext != null) {
                        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                            executor.execute(notify);
                        }
                    } else {
                        executor.execute(notify);
                    }
                    continue;
                } catch (RuntimeException rejected) {
                    // Fall through to inline notification to guarantee listener liveness.
                }
            }
            notify.run();
        }
    }

    private void notifySingleWaiter(DiscoveryWaiter waiter, @Nullable TopologySnapshot snapshot, @Nullable Exception error) {
        Runnable action = () -> {
            long now = System.nanoTime();
            if (error != null) {
                // If the leader's discovery timed out but this waiter joined later with plenty of its own
                // deadline left, give it one fresh discovery attempt instead of failing prematurely.
                if (error instanceof TimeoutException
                    && waiter.retriedOnLeaderTimeout() == false
                    && closed.get() == false
                    && (waiter.deadlineNanos() - now) >= MIN_ATTEMPT_TIMEOUT_NANOS) {
                    if (this.topologyMode != waiter.mode()) {
                        waiter.listener().onFailure(new TopologyModeChangedException());
                        return;
                    }
                    resolveShardsAsync(waiter.mode(), waiter.deadlineNanos(), true, waiter.listener());
                    return;
                }
                waiter.listener().onFailure(error);
            } else if (RedisEventLoop.isExpired(now, waiter.deadlineNanos())) {
                waiter.listener().onFailure(new TimeoutException("Timed out waiting for Redis topology discovery"));
            } else if (AsyncRedisKnnClient.this.topologyMode != waiter.mode()) {
                waiter.listener().onFailure(new TopologyModeChangedException());
            } else {
                waiter.listener().onResponse(snapshot);
            }
        };
        Supplier<ThreadContext.StoredContext> ctx = waiter.restorableContext();
        if (ctx != null) {
            try (ThreadContext.StoredContext ignored = ctx.get()) {
                action.run();
            } catch (Exception e) {
                logger.warn("Unexpected exception completing Redis topology discovery waiter", e);
            }
        } else {
            try {
                action.run();
            } catch (Exception e) {
                logger.warn("Unexpected exception completing Redis topology discovery waiter", e);
            }
        }
    }

    private void discoverClusterShardsAsync(
        @Nullable TopologySnapshot previous,
        long deadlineNanos,
        ActionListener<DiscoveryResult> listener
    ) {
        LinkedHashSet<RedisEndpoint> candidateSet = new LinkedHashSet<>(seedEndpoints);
        if (previous != null) {
            for (ClusterShard shard : previous.shards()) {
                candidateSet.add(shard.master());
                candidateSet.addAll(shard.replicas());
            }
        }
        List<RedisEndpoint> candidates = new ArrayList<>(candidateSet);
        if (candidates.isEmpty()) {
            listener.onFailure(new IOException("No Redis Cluster seed endpoints configured"));
            return;
        }
        int startOffset = Math.floorMod(seedRotationCounter.get(), candidates.size());
        boolean prevBuiltInClusterSearch = previous != null && previous.builtInClusterSearch();
        boolean isColdDiscovery = previous == null;
        tryClusterSeed(
            candidates,
            startOffset,
            0,
            Resp2Codec.encodeClusterSlotsCommand(),
            prevBuiltInClusterSearch,
            isColdDiscovery,
            deadlineNanos,
            null,
            listener
        );
    }

    private void tryClusterSeed(
        List<RedisEndpoint> candidates,
        int startOffset,
        int attemptIndex,
        ByteBuffer clusterSlotsCmd,
        boolean prevBuiltInClusterSearch,
        boolean isColdDiscovery,
        long overallDeadlineNanos,
        @Nullable Exception lastError,
        ActionListener<DiscoveryResult> listener
    ) {
        int totalCandidates = candidates.size();
        if (attemptIndex >= totalCandidates) {
            listener.onFailure(lastError != null ? lastError : new IOException("Failed to discover Redis Cluster shards"));
            return;
        }
        long now = System.nanoTime();
        if (RedisEventLoop.isExpired(now, overallDeadlineNanos)) {
            listener.onFailure(lastError != null ? lastError : new TimeoutException("Timed out discovering Redis Cluster topology"));
            return;
        }
        int remainingCandidates = totalCandidates - attemptIndex;
        long attemptDeadlineNanos = computeAttemptDeadline(now, overallDeadlineNanos, remainingCandidates);
        RedisEndpoint candidate = candidates.get((startOffset + attemptIndex) % totalCandidates);

        eventLoop.send(
            new PoolKey(candidate, ConnectionRole.DATA_MASTER),
            clusterSlotsCmd.duplicate(),
            attemptDeadlineNanos,
            new ActionListener<>() {
                @Override
                public void onResponse(Object reply) {
                    final Resp2Codec.ClusterSlotsResult slotsResult;
                    try {
                        slotsResult = Resp2Codec.parseClusterSlotsWithCoverage(reply, candidate.host());
                    } catch (Exception e) {
                        seedRotationCounter.incrementAndGet();
                        tryClusterSeed(
                            candidates,
                            startOffset,
                            attemptIndex + 1,
                            clusterSlotsCmd,
                            prevBuiltInClusterSearch,
                            isColdDiscovery,
                            overallDeadlineNanos,
                            e,
                            listener
                        );
                        return;
                    }
                    List<ClusterShard> shards = slotsResult.shards();
                    int uncoveredRanges = slotsResult.uncoveredRangeCount();
                    Exception coverageErr = uncoveredRanges > 0
                        ? new IOException("Redis Cluster has " + uncoveredRanges + " uncovered slot range(s) out of 0..16383")
                        : null;
                    logger.debug(
                        "Discovered [{}] Redis Cluster shard(s) via seed [{}] (uncoveredRanges={}): {}",
                        shards.size(),
                        candidate,
                        uncoveredRanges,
                        shards
                    );
                    if (shards.size() <= 1) {
                        listener.onResponse(new DiscoveryResult(shards, uncoveredRanges, coverageErr, false, prevBuiltInClusterSearch));
                        return;
                    }
                    long afterSlotsNow = System.nanoTime();
                    if (RedisEventLoop.isExpired(afterSlotsNow, overallDeadlineNanos)) {
                        seedRotationCounter.incrementAndGet();
                        listener.onResponse(new DiscoveryResult(shards, uncoveredRanges, coverageErr, true, prevBuiltInClusterSearch));
                        return;
                    }
                    long moduleProbeDeadlineNanos = computeAttemptDeadline(afterSlotsNow, overallDeadlineNanos, 2);
                    eventLoop.send(
                        new PoolKey(candidate, ConnectionRole.DATA_MASTER),
                        Resp2Codec.encodeModuleListCommand(),
                        moduleProbeDeadlineNanos,
                        new ActionListener<>() {
                            @Override
                            public void onResponse(Object modReply) {
                                if (modReply instanceof List<?>) {
                                    boolean builtIn = Resp2Codec.parseModuleListHasClusterSearchCoordinator(modReply);
                                    listener.onResponse(new DiscoveryResult(shards, uncoveredRanges, coverageErr, false, builtIn));
                                    return;
                                }
                                if (Resp2Codec.isModuleListPermissionDenied(modReply)) {
                                    if (isColdDiscovery) {
                                        logger.warn(
                                            "MODULE LIST probe on [{}] was denied by Redis ACL; unable to auto-detect "
                                                + "Redis 8+ built-in cluster search (grant +module|list or use independent "
                                                + "standalone/Sentinel shards with cluster-enabled no)",
                                            candidate
                                        );
                                    }
                                    listener.onResponse(
                                        new DiscoveryResult(shards, uncoveredRanges, coverageErr, false, prevBuiltInClusterSearch)
                                    );
                                    return;
                                }
                                seedRotationCounter.incrementAndGet();
                                listener.onResponse(
                                    new DiscoveryResult(shards, uncoveredRanges, coverageErr, true, prevBuiltInClusterSearch)
                                );
                            }

                            @Override
                            public void onFailure(Exception modErr) {
                                if (Resp2Codec.isModuleListPermissionDenied(modErr)) {
                                    if (isColdDiscovery) {
                                        logger.warn(
                                            "MODULE LIST probe on [{}] was denied by Redis ACL ({}); unable to auto-detect "
                                                + "Redis 8+ built-in cluster search (grant +module|list or use independent "
                                                + "standalone/Sentinel shards with cluster-enabled no)",
                                            candidate,
                                            modErr.getMessage()
                                        );
                                    }
                                    listener.onResponse(
                                        new DiscoveryResult(shards, uncoveredRanges, coverageErr, false, prevBuiltInClusterSearch)
                                    );
                                    return;
                                }
                                boolean transientFailure = (modErr instanceof Resp2Codec.RedisProtocolException) == false
                                    || isTopologyTriggeringError(modErr);
                                if (transientFailure) {
                                    seedRotationCounter.incrementAndGet();
                                }
                                logger.debug(
                                    "MODULE LIST probe on [{}] failed ({}); preserving builtInClusterSearch=[{}] (transient=[{}])",
                                    candidate,
                                    modErr.getMessage(),
                                    prevBuiltInClusterSearch,
                                    transientFailure
                                );
                                listener.onResponse(
                                    new DiscoveryResult(shards, uncoveredRanges, coverageErr, transientFailure, prevBuiltInClusterSearch)
                                );
                            }
                        }
                    );
                }

                @Override
                public void onFailure(Exception err) {
                    seedRotationCounter.incrementAndGet();
                    tryClusterSeed(
                        candidates,
                        startOffset,
                        attemptIndex + 1,
                        clusterSlotsCmd,
                        prevBuiltInClusterSearch,
                        isColdDiscovery,
                        overallDeadlineNanos,
                        err,
                        listener
                    );
                }
            }
        );
    }

    private static Map<RedisEndpoint, List<RedisEndpoint>> previousReplicasByMaster(@Nullable TopologySnapshot previous) {
        if (previous == null || previous.shards().isEmpty()) {
            return Map.of();
        }
        Map<RedisEndpoint, List<RedisEndpoint>> map = new HashMap<>(previous.shards().size() * 2);
        for (ClusterShard shard : previous.shards()) {
            if (shard.replicas().isEmpty() == false) {
                map.put(shard.master(), shard.replicas());
            }
        }
        return map;
    }

    private static List<RedisEndpoint> retainedReplicasFor(
        RedisEndpoint masterEp,
        Map<RedisEndpoint, List<RedisEndpoint>> previousReplicas
    ) {
        List<RedisEndpoint> prev = previousReplicas.get(masterEp);
        if (prev == null || prev.isEmpty()) {
            return List.of();
        }
        List<RedisEndpoint> filtered = new ArrayList<>(prev.size());
        for (RedisEndpoint ep : prev) {
            if (ep.equals(masterEp) == false) {
                filtered.add(ep);
            }
        }
        return filtered.isEmpty() ? List.of() : List.copyOf(filtered);
    }

    private void discoverSentinelShardsAsync(
        @Nullable TopologySnapshot previous,
        long deadlineNanos,
        ActionListener<DiscoveryResult> listener
    ) {
        List<RedisEndpoint> sentinels = this.sentinelEndpoints;
        if (sentinels.isEmpty()) {
            listener.onFailure(new IOException("No Redis Sentinel endpoints configured"));
            return;
        }
        boolean fetchReplicas = this.readFrom != RedisReadFrom.MASTER;
        int observedRotation = sentinelRotationCounter.get();
        int startOffset = Math.floorMod(observedRotation, sentinels.size());
        Map<RedisEndpoint, List<RedisEndpoint>> prevReplicas = previousReplicasByMaster(previous);
        List<String> masterNames = this.resolvedSentinelMasterNames;
        if (masterNames.isEmpty()) {
            discoverAllSentinelMastersAsync(sentinels, startOffset, 0, fetchReplicas, prevReplicas, deadlineNanos, null, null, listener);
            return;
        }

        int totalMasters = masterNames.size();
        ClusterShard[] resolvedSlots = new ClusterShard[totalMasters];
        AtomicReference<Exception> firstError = new AtomicReference<>();
        AtomicBoolean degradedReplicaDiscovery = new AtomicBoolean(false);
        AtomicInteger remaining = new AtomicInteger(totalMasters);
        // Advance sentinelRotationCounter at most once per discovery flight so M % sentinels.size() == 0
        // never wraps back onto a dead Sentinel on every refresh cycle.
        Runnable rotateSentinelOnce = () -> sentinelRotationCounter.compareAndSet(observedRotation, observedRotation + 1);

        for (int i = 0; i < totalMasters; i++) {
            final int slotIdx = i;
            String masterName = masterNames.get(i);
            resolveSingleSentinelMaster(
                masterName,
                sentinels,
                startOffset,
                0,
                fetchReplicas,
                prevReplicas,
                deadlineNanos,
                null,
                degradedReplicaDiscovery,
                rotateSentinelOnce,
                new ActionListener<>() {
                    @Override
                    public void onResponse(ClusterShard shard) {
                        resolvedSlots[slotIdx] = shard;
                        finishSentinelSlot(resolvedSlots, firstError, degradedReplicaDiscovery, remaining, listener);
                    }

                    @Override
                    public void onFailure(Exception err) {
                        firstError.compareAndSet(null, err);
                        finishSentinelSlot(resolvedSlots, firstError, degradedReplicaDiscovery, remaining, listener);
                    }
                }
            );
        }
    }

    private record PartialSentinelMasters(
        Resp2Codec.SentinelMastersResult result,
        RedisEndpoint sentinel,
        int sentinelIndex
    ) {}

    private static boolean isBetterSentinelMasters(
        Resp2Codec.SentinelMastersResult candidate,
        @Nullable PartialSentinelMasters currentBest
    ) {
        if (currentBest == null) {
            return true;
        }
        Resp2Codec.SentinelMastersResult best = currentBest.result();
        int candHealthy = candidate.healthyMasters().size();
        int bestHealthy = best.healthyMasters().size();
        if (candHealthy != bestHealthy) {
            return candHealthy > bestHealthy;
        }
        if (candidate.unhealthyCount() != best.unhealthyCount()) {
            return candidate.unhealthyCount() < best.unhealthyCount();
        }
        return candidate.failoverInProgress() == false && best.failoverInProgress();
    }

    /**
     * Auto-discovers all monitored Redis shard masters via {@code SENTINEL MASTERS} when neither
     * {@code sentinel.master} nor {@code sentinel.masters} is configured,
     * optionally resolving healthy replicas for each discovered shard when {@code read_from != master}.
     * If a Sentinel reports partial/unhealthy shards or an active failover, rotates across remaining
     * Sentinels to avoid pinning on a partitioned Sentinel's stale view.
     */
    private void discoverAllSentinelMastersAsync(
        List<RedisEndpoint> sentinels,
        int startOffset,
        int attemptIndex,
        boolean fetchReplicas,
        Map<RedisEndpoint, List<RedisEndpoint>> prevReplicas,
        long overallDeadlineNanos,
        @Nullable Exception lastError,
        @Nullable PartialSentinelMasters bestPartial,
        ActionListener<DiscoveryResult> listener
    ) {
        int totalSentinels = sentinels.size();
        if (attemptIndex >= totalSentinels) {
            if (bestPartial != null) {
                completeAutoDiscoveredSentinelMasters(
                    bestPartial.result(),
                    sentinels,
                    bestPartial.sentinelIndex(),
                    fetchReplicas,
                    prevReplicas,
                    overallDeadlineNanos,
                    listener
                );
                return;
            }
            listener.onFailure(lastError != null ? lastError : new IOException("Failed to auto-discover shards via SENTINEL MASTERS"));
            return;
        }
        long now = System.nanoTime();
        if (RedisEventLoop.isExpired(now, overallDeadlineNanos)) {
            if (bestPartial != null) {
                completeAutoDiscoveredSentinelMasters(
                    bestPartial.result(),
                    sentinels,
                    bestPartial.sentinelIndex(),
                    fetchReplicas,
                    prevReplicas,
                    overallDeadlineNanos,
                    listener
                );
                return;
            }
            listener.onFailure(lastError != null ? lastError : new TimeoutException("Timed out executing SENTINEL MASTERS"));
            return;
        }
        int remainingSentinels = totalSentinels - attemptIndex;
        long attemptDeadlineNanos = computeAttemptDeadline(now, overallDeadlineNanos, remainingSentinels);
        int sentinelIndex = (startOffset + attemptIndex) % totalSentinels;
        RedisEndpoint sentinel = sentinels.get(sentinelIndex);
        PoolKey sentinelKey = new PoolKey(sentinel, ConnectionRole.SENTINEL);

        eventLoop.send(sentinelKey, Resp2Codec.encodeSentinelMastersCommand(), attemptDeadlineNanos, new ActionListener<>() {
            @Override
            public void onResponse(Object reply) {
                final Resp2Codec.SentinelMastersResult parsed;
                try {
                    parsed = Resp2Codec.parseSentinelMastersResponse(reply, sentinel.host());
                } catch (Exception e) {
                    sentinelRotationCounter.incrementAndGet();
                    discoverAllSentinelMastersAsync(
                        sentinels,
                        startOffset,
                        attemptIndex + 1,
                        fetchReplicas,
                        prevReplicas,
                        overallDeadlineNanos,
                        e,
                        bestPartial,
                        listener
                    );
                    return;
                }
                if (parsed.unhealthyCount() == 0 && parsed.failoverInProgress() == false) {
                    completeAutoDiscoveredSentinelMasters(
                        parsed,
                        sentinels,
                        sentinelIndex,
                        fetchReplicas,
                        prevReplicas,
                        overallDeadlineNanos,
                        listener
                    );
                    return;
                }
                PartialSentinelMasters nextBest = isBetterSentinelMasters(parsed, bestPartial)
                    ? new PartialSentinelMasters(parsed, sentinel, sentinelIndex)
                    : bestPartial;
                if ((attemptIndex + 1) < totalSentinels && RedisEventLoop.isExpired(System.nanoTime(), overallDeadlineNanos) == false) {
                    sentinelRotationCounter.incrementAndGet();
                    discoverAllSentinelMastersAsync(
                        sentinels,
                        startOffset,
                        attemptIndex + 1,
                        fetchReplicas,
                        prevReplicas,
                        overallDeadlineNanos,
                        lastError,
                        nextBest,
                        listener
                    );
                    return;
                }
                completeAutoDiscoveredSentinelMasters(
                    nextBest.result(),
                    sentinels,
                    nextBest.sentinelIndex(),
                    fetchReplicas,
                    prevReplicas,
                    overallDeadlineNanos,
                    listener
                );
            }

            @Override
            public void onFailure(Exception err) {
                sentinelRotationCounter.incrementAndGet();
                discoverAllSentinelMastersAsync(
                    sentinels,
                    startOffset,
                    attemptIndex + 1,
                    fetchReplicas,
                    prevReplicas,
                    overallDeadlineNanos,
                    err,
                    bestPartial,
                    listener
                );
            }
        });
    }

    private void completeAutoDiscoveredSentinelMasters(
        Resp2Codec.SentinelMastersResult parsed,
        List<RedisEndpoint> sentinels,
        int sentinelStartIndex,
        boolean fetchReplicas,
        Map<RedisEndpoint, List<RedisEndpoint>> prevReplicas,
        long overallDeadlineNanos,
        ActionListener<DiscoveryResult> listener
    ) {
        RedisEndpoint sentinel = sentinels.get(sentinelStartIndex);
        int unhealthyCount = parsed.unhealthyCount();
        Exception unhealthyErr = unhealthyCount > 0
            ? new IOException(
                "Sentinel master ["
                    + parsed.firstUnhealthyName()
                    + "] is down/unreachable ("
                    + unhealthyCount
                    + " unhealthy shard(s))"
            )
            : null;
        // Always publish partial Sentinel topology with short 500ms TTL and null down slots so
        // shard-mode queries on healthy shards and failover updates stay unblocked; coordinator
        // scatterAndGather enforces allow_partial_results=false strictly.
        boolean degradedState = parsed.failoverInProgress() || unhealthyCount > 0;
        List<Resp2Codec.SentinelMasterInfo> masters = parsed.healthyMasters();
        List<Resp2Codec.SentinelMasterSlot> orderedSlots = parsed.orderedSlots();
        if (fetchReplicas == false) {
            List<ClusterShard> shards = new ArrayList<>(masters.size());
            for (Resp2Codec.SentinelMasterInfo m : masters) {
                shards.add(new ClusterShard(m.endpoint(), List.of()));
            }
            ClusterShard[] indexedShards = buildIndexedSentinelShards(orderedSlots, shards);
            logger.debug(
                "Auto-discovered [{}] Redis shard(s) via SENTINEL MASTERS on [{}] (unhealthy=[{}], failover=[{}])",
                shards.size(),
                sentinel,
                unhealthyCount,
                parsed.failoverInProgress()
            );
            listener.onResponse(new DiscoveryResult(List.copyOf(shards), indexedShards, unhealthyCount, unhealthyErr, degradedState, false));
            return;
        }
        long afterMastersNow = System.nanoTime();
        if (RedisEventLoop.isExpired(afterMastersNow, overallDeadlineNanos)) {
            List<ClusterShard> shards = new ArrayList<>(masters.size());
            for (Resp2Codec.SentinelMasterInfo m : masters) {
                shards.add(new ClusterShard(m.endpoint(), retainedReplicasFor(m.endpoint(), prevReplicas)));
            }
            ClusterShard[] indexedShards = buildIndexedSentinelShards(orderedSlots, shards);
            listener.onResponse(new DiscoveryResult(List.copyOf(shards), indexedShards, unhealthyCount, unhealthyErr, true, false));
            return;
        }
        long replicasDeadlineNanos = computeAttemptDeadline(afterMastersNow, overallDeadlineNanos, 2);
        ClusterShard[] resolvedShards = new ClusterShard[masters.size()];
        AtomicBoolean degradedReplicaDiscovery = new AtomicBoolean(degradedState);
        AtomicInteger remaining = new AtomicInteger(masters.size());
        for (int i = 0; i < masters.size(); i++) {
            final int idx = i;
            Resp2Codec.SentinelMasterInfo masterInfo = masters.get(i);
            List<RedisEndpoint> fallbackReplicas = retainedReplicasFor(masterInfo.endpoint(), prevReplicas);
            fetchSentinelReplicasWithFailover(
                masterInfo.name(),
                masterInfo.endpoint(),
                sentinels,
                sentinelStartIndex,
                0,
                replicasDeadlineNanos,
                fallbackReplicas,
                degradedReplicaDiscovery,
                new ActionListener<>() {
                    @Override
                    public void onResponse(ClusterShard shard) {
                        resolvedShards[idx] = shard;
                        if (remaining.decrementAndGet() == 0) {
                            List<ClusterShard> healthyList = List.of(resolvedShards);
                            ClusterShard[] indexedShards = buildIndexedSentinelShards(orderedSlots, healthyList);
                            listener.onResponse(
                                new DiscoveryResult(
                                    healthyList,
                                    indexedShards,
                                    unhealthyCount,
                                    unhealthyErr,
                                    degradedReplicaDiscovery.get(),
                                    false
                                )
                            );
                        }
                    }

                    @Override
                    public void onFailure(Exception err) {
                        // fetchSentinelReplicasWithFailover always resolves to a ClusterShard (retaining previous replicas).
                        resolvedShards[idx] = new ClusterShard(masterInfo.endpoint(), fallbackReplicas);
                        degradedReplicaDiscovery.set(true);
                        if (remaining.decrementAndGet() == 0) {
                            List<ClusterShard> healthyList = List.of(resolvedShards);
                            ClusterShard[] indexedShards = buildIndexedSentinelShards(orderedSlots, healthyList);
                            listener.onResponse(
                                new DiscoveryResult(
                                    healthyList,
                                    indexedShards,
                                    unhealthyCount,
                                    unhealthyErr,
                                    true,
                                    false
                                )
                            );
                        }
                    }
                }
            );
        }
    }

    private void fetchSentinelReplicasWithFailover(
        String masterName,
        RedisEndpoint masterEp,
        List<RedisEndpoint> sentinels,
        int startIndex,
        int attemptIndex,
        long replicasDeadlineNanos,
        List<RedisEndpoint> fallbackReplicas,
        AtomicBoolean degradedReplicaDiscovery,
        ActionListener<ClusterShard> listener
    ) {
        int totalSentinels = sentinels.size();
        long now = System.nanoTime();
        if (attemptIndex >= totalSentinels || RedisEventLoop.isExpired(now, replicasDeadlineNanos)) {
            degradedReplicaDiscovery.set(true);
            listener.onResponse(new ClusterShard(masterEp, fallbackReplicas));
            return;
        }
        int remainingSentinels = totalSentinels - attemptIndex;
        long attemptDeadlineNanos = computeAttemptDeadline(now, replicasDeadlineNanos, remainingSentinels);
        RedisEndpoint sentinel = sentinels.get((startIndex + attemptIndex) % totalSentinels);
        PoolKey sentinelKey = new PoolKey(sentinel, ConnectionRole.SENTINEL);
        eventLoop.send(
            sentinelKey,
            Resp2Codec.encodeSentinelReplicasCommand(masterName),
            attemptDeadlineNanos,
            new ActionListener<>() {
                @Override
                public void onResponse(Object repReply) {
                    try {
                        List<RedisEndpoint> parsed = Resp2Codec.parseSentinelReplicasResponse(repReply, sentinel.host());
                        List<RedisEndpoint> replicas = List.of();
                        if (parsed.isEmpty() == false) {
                            List<RedisEndpoint> filtered = new ArrayList<>(parsed.size());
                            for (RedisEndpoint ep : parsed) {
                                if (ep.equals(masterEp) == false) {
                                    filtered.add(ep);
                                }
                            }
                            replicas = List.copyOf(filtered);
                        }
                        listener.onResponse(new ClusterShard(masterEp, replicas));
                    } catch (Exception e) {
                        logger.debug(
                            "Failed to parse SENTINEL REPLICAS for master [{}] from [{}]: {}",
                            masterName,
                            sentinel,
                            e.getMessage()
                        );
                        fetchSentinelReplicasWithFailover(
                            masterName,
                            masterEp,
                            sentinels,
                            startIndex,
                            attemptIndex + 1,
                            replicasDeadlineNanos,
                            fallbackReplicas,
                            degradedReplicaDiscovery,
                            listener
                        );
                    }
                }

                @Override
                public void onFailure(Exception repErr) {
                    logger.debug("SENTINEL REPLICAS failed for master [{}] on [{}]: {}", masterName, sentinel, repErr.getMessage());
                    fetchSentinelReplicasWithFailover(
                        masterName,
                        masterEp,
                        sentinels,
                        startIndex,
                        attemptIndex + 1,
                        replicasDeadlineNanos,
                        fallbackReplicas,
                        degradedReplicaDiscovery,
                        listener
                    );
                }
            }
        );
    }

    private static ClusterShard[] buildIndexedSentinelShards(
        List<Resp2Codec.SentinelMasterSlot> orderedSlots,
        List<ClusterShard> resolvedHealthyInOrder
    ) {
        ClusterShard[] indexed = new ClusterShard[orderedSlots.size()];
        int healthyIdx = 0;
        for (int i = 0; i < orderedSlots.size(); i++) {
            if (orderedSlots.get(i).endpoint() != null && healthyIdx < resolvedHealthyInOrder.size()) {
                indexed[i] = resolvedHealthyInOrder.get(healthyIdx++);
            }
        }
        return indexed;
    }

    private void finishSentinelSlot(
        ClusterShard[] resolvedSlots,
        AtomicReference<Exception> firstError,
        AtomicBoolean degradedReplicaDiscovery,
        AtomicInteger remaining,
        ActionListener<DiscoveryResult> listener
    ) {
        if (remaining.decrementAndGet() != 0) {
            return;
        }
        List<ClusterShard> resolved = new ArrayList<>(resolvedSlots.length);
        int failedCount = 0;
        for (ClusterShard shard : resolvedSlots) {
            if (shard != null) {
                resolved.add(shard);
            } else {
                failedCount++;
            }
        }
        if (resolved.isEmpty() == false) {
            listener.onResponse(
                new DiscoveryResult(
                    List.copyOf(resolved),
                    resolvedSlots.clone(),
                    failedCount,
                    firstError.get(),
                    degradedReplicaDiscovery.get() || failedCount > 0,
                    false
                )
            );
        } else {
            Exception err = firstError.get();
            listener.onFailure(err != null ? err : new IOException("Failed to resolve Redis master(s) via Sentinel"));
        }
    }

    static boolean isSentinelMasterFallbackEligible(@Nullable Exception err) {
        if (!(err instanceof Resp2Codec.RedisProtocolException) || err.getMessage() == null) {
            return false;
        }
        String msg = err.getMessage();
        String serverMsg = null;
        if (msg.startsWith("Redis returned error: ")) {
            serverMsg = msg.substring("Redis returned error: ".length()).trim();
        } else if (msg.startsWith("Redis SENTINEL MASTER error: ")) {
            serverMsg = msg.substring("Redis SENTINEL MASTER error: ".length()).trim();
        }
        if (serverMsg == null) {
            return false;
        }
        String upper = serverMsg.toUpperCase(Locale.ROOT);
        return upper.startsWith("NOPERM")
            || upper.contains("NO PERMISSION")
            || upper.contains("UNKNOWN SUBCOMMAND")
            || upper.contains("UNKNOWN COMMAND")
            || upper.contains("UNKNOWN SENTINEL");
    }

    private void resolveSingleSentinelMaster(
        String masterName,
        List<RedisEndpoint> sentinels,
        int startOffset,
        int attemptIndex,
        boolean fetchReplicas,
        Map<RedisEndpoint, List<RedisEndpoint>> prevReplicas,
        long overallDeadlineNanos,
        @Nullable Exception lastError,
        AtomicBoolean degradedReplicaDiscovery,
        Runnable rotateSentinelOnce,
        ActionListener<ClusterShard> listener
    ) {
        int totalSentinels = sentinels.size();
        if (attemptIndex >= totalSentinels) {
            listener.onFailure(lastError != null ? lastError : new IOException("Failed to resolve Sentinel master [" + masterName + "]"));
            return;
        }
        long now = System.nanoTime();
        if (RedisEventLoop.isExpired(now, overallDeadlineNanos)) {
            listener.onFailure(
                lastError != null ? lastError : new TimeoutException("Timed out resolving Sentinel master [" + masterName + "]")
            );
            return;
        }
        int remainingSentinels = totalSentinels - attemptIndex;
        long attemptDeadlineNanos = computeAttemptDeadline(now, overallDeadlineNanos, remainingSentinels);
        int sentinelIndex = (startOffset + attemptIndex) % totalSentinels;
        RedisEndpoint sentinel = sentinels.get(sentinelIndex);
        PoolKey sentinelKey = new PoolKey(sentinel, ConnectionRole.SENTINEL);
        ByteBuffer masterCmd = Resp2Codec.encodeSentinelMasterCommand(masterName);

        eventLoop.send(sentinelKey, masterCmd, attemptDeadlineNanos, new ActionListener<>() {
            @Override
            public void onResponse(Object reply) {
                final Resp2Codec.SentinelSingleMasterResult masterResult;
                try {
                    masterResult = Resp2Codec.parseSentinelMasterResponse(reply, sentinel.host());
                } catch (Exception e) {
                    if (isSentinelMasterFallbackEligible(e) && RedisEventLoop.isExpired(System.nanoTime(), attemptDeadlineNanos) == false) {
                        fallbackGetMasterAddrByName(
                            masterName,
                            sentinels,
                            startOffset,
                            attemptIndex,
                            sentinelIndex,
                            sentinel,
                            sentinelKey,
                            attemptDeadlineNanos,
                            fetchReplicas,
                            prevReplicas,
                            overallDeadlineNanos,
                            degradedReplicaDiscovery,
                            rotateSentinelOnce,
                            listener
                        );
                        return;
                    }
                    rotateSentinelOnce.run();
                    resolveSingleSentinelMaster(
                        masterName,
                        sentinels,
                        startOffset,
                        attemptIndex + 1,
                        fetchReplicas,
                        prevReplicas,
                        overallDeadlineNanos,
                        e,
                        degradedReplicaDiscovery,
                        rotateSentinelOnce,
                        listener
                    );
                    return;
                }
                if (masterResult.failoverInProgress()) {
                    degradedReplicaDiscovery.set(true);
                }
                completeSingleSentinelMaster(
                    masterName,
                    masterResult.endpoint(),
                    sentinels,
                    sentinelIndex,
                    fetchReplicas,
                    prevReplicas,
                    overallDeadlineNanos,
                    degradedReplicaDiscovery,
                    listener
                );
            }

            @Override
            public void onFailure(Exception err) {
                if (isSentinelMasterFallbackEligible(err) && RedisEventLoop.isExpired(System.nanoTime(), attemptDeadlineNanos) == false) {
                    fallbackGetMasterAddrByName(
                        masterName,
                        sentinels,
                        startOffset,
                        attemptIndex,
                        sentinelIndex,
                        sentinel,
                        sentinelKey,
                        attemptDeadlineNanos,
                        fetchReplicas,
                        prevReplicas,
                        overallDeadlineNanos,
                        degradedReplicaDiscovery,
                        rotateSentinelOnce,
                        listener
                    );
                    return;
                }
                rotateSentinelOnce.run();
                resolveSingleSentinelMaster(
                    masterName,
                    sentinels,
                    startOffset,
                    attemptIndex + 1,
                    fetchReplicas,
                    prevReplicas,
                    overallDeadlineNanos,
                    err,
                    degradedReplicaDiscovery,
                    rotateSentinelOnce,
                    listener
                );
            }
        });
    }

    private void fallbackGetMasterAddrByName(
        String masterName,
        List<RedisEndpoint> sentinels,
        int startOffset,
        int attemptIndex,
        int sentinelIndex,
        RedisEndpoint sentinel,
        PoolKey sentinelKey,
        long attemptDeadlineNanos,
        boolean fetchReplicas,
        Map<RedisEndpoint, List<RedisEndpoint>> prevReplicas,
        long overallDeadlineNanos,
        AtomicBoolean degradedReplicaDiscovery,
        Runnable rotateSentinelOnce,
        ActionListener<ClusterShard> listener
    ) {
        ByteBuffer fallbackCmd = Resp2Codec.encodeSentinelGetMasterAddrByNameCommand(masterName);
        eventLoop.send(sentinelKey, fallbackCmd, attemptDeadlineNanos, new ActionListener<>() {
            @Override
            public void onResponse(Object reply) {
                final RedisEndpoint masterEp;
                try {
                    masterEp = Resp2Codec.parseSentinelMasterAddrResponse(reply, sentinel.host());
                } catch (Exception e) {
                    rotateSentinelOnce.run();
                    resolveSingleSentinelMaster(
                        masterName,
                        sentinels,
                        startOffset,
                        attemptIndex + 1,
                        fetchReplicas,
                        prevReplicas,
                        overallDeadlineNanos,
                        e,
                        degradedReplicaDiscovery,
                        rotateSentinelOnce,
                        listener
                    );
                    return;
                }
                completeSingleSentinelMaster(
                    masterName,
                    masterEp,
                    sentinels,
                    sentinelIndex,
                    fetchReplicas,
                    prevReplicas,
                    overallDeadlineNanos,
                    degradedReplicaDiscovery,
                    listener
                );
            }

            @Override
            public void onFailure(Exception err) {
                rotateSentinelOnce.run();
                resolveSingleSentinelMaster(
                    masterName,
                    sentinels,
                    startOffset,
                    attemptIndex + 1,
                    fetchReplicas,
                    prevReplicas,
                    overallDeadlineNanos,
                    err,
                    degradedReplicaDiscovery,
                    rotateSentinelOnce,
                    listener
                );
            }
        });
    }

    private void completeSingleSentinelMaster(
        String masterName,
        RedisEndpoint masterEp,
        List<RedisEndpoint> sentinels,
        int sentinelIndex,
        boolean fetchReplicas,
        Map<RedisEndpoint, List<RedisEndpoint>> prevReplicas,
        long overallDeadlineNanos,
        AtomicBoolean degradedReplicaDiscovery,
        ActionListener<ClusterShard> listener
    ) {
        if (fetchReplicas == false) {
            listener.onResponse(new ClusterShard(masterEp, List.of()));
            return;
        }
        List<RedisEndpoint> fallbackReplicas = retainedReplicasFor(masterEp, prevReplicas);
        long afterMasterNow = System.nanoTime();
        if (RedisEventLoop.isExpired(afterMasterNow, overallDeadlineNanos)) {
            degradedReplicaDiscovery.set(true);
            listener.onResponse(new ClusterShard(masterEp, fallbackReplicas));
            return;
        }
        long replicasDeadlineNanos = computeAttemptDeadline(afterMasterNow, overallDeadlineNanos, 2);
        fetchSentinelReplicasWithFailover(
            masterName,
            masterEp,
            sentinels,
            sentinelIndex,
            0,
            replicasDeadlineNanos,
            fallbackReplicas,
            degradedReplicaDiscovery,
            listener
        );
    }

    private static long computeAttemptDeadline(long nowNanos, long overallDeadlineNanos, int remainingAttempts) {
        long remainingNanos = overallDeadlineNanos - nowNanos;
        if (remainingAttempts <= 1 || remainingNanos <= MIN_ATTEMPT_TIMEOUT_NANOS) {
            return overallDeadlineNanos;
        }
        long budgeted = Math.max(MIN_ATTEMPT_TIMEOUT_NANOS, remainingNanos / remainingAttempts);
        return nowNanos + Math.min(remainingNanos, budgeted);
    }

    private static long computeBuiltInClusterAttemptDeadline(long nowNanos, long overallDeadlineNanos, int remainingAttempts) {
        long remainingNanos = overallDeadlineNanos - nowNanos;
        if (remainingAttempts <= 1 || remainingNanos < 2L * MIN_ATTEMPT_TIMEOUT_NANOS) {
            return overallDeadlineNanos;
        }
        long budgeted = (remainingNanos * 3L) / 5L;
        long maxAllowed = remainingNanos - MIN_ATTEMPT_TIMEOUT_NANOS;
        long attemptBudget = Math.max(MIN_ATTEMPT_TIMEOUT_NANOS, Math.min(budgeted, maxAllowed));
        return nowNanos + attemptBudget;
    }

    /**
     * Dispatches a single round-robin {@code FT.SEARCH} when Redis 8+ built-in cluster search is
     * auto-detected in {@code CLUSTER SLOTS} mode, avoiding {@code N^2} query amplification while
     * failing over across healthy discovered nodes on transient transport/timeout/topology errors.
     */
    private void searchBuiltInClusterNode(
        BuiltInClusterSelection selection,
        @Nullable String partialCoverageMsg,
        ByteBuffer commandBuffer,
        Resp2Codec.FtSearchDecodeSpec decodeSpec,
        @Nullable String keyIdPrefix,
        int k,
        boolean deduplicateSingleReply,
        long deadlineNanos,
        ActionListener<KnnHitList> listener
    ) {
        List<PoolKey> primary = selection.primaryTargets();
        List<PoolKey> fallback = selection.fallbackTargets();
        if (primary.isEmpty()) {
            requestTopologyRefreshWithCooldown();
            Exception err = selection.missingReplicaError() != null
                ? selection.missingReplicaError()
                : new IOException("No Redis target endpoints available");
            listener.onFailure(err);
            return;
        }
        int totalTargets = primary.size() + fallback.size();
        int maxAttempts = Math.min(totalTargets, MAX_AUTO_CLUSTER_FAILOVER_ATTEMPTS);
        int primaryAttempts = fallback.isEmpty()
            ? maxAttempts
            : Math.min(primary.size(), Math.max(1, maxAttempts - 1));
        int primaryStartIdx = Math.floorMod(clusterNodeRoundRobinCounter.getAndIncrement(), primary.size());
        tryBuiltInClusterTarget(
            primary,
            fallback,
            null,
            false,
            partialCoverageMsg,
            primaryStartIdx,
            -1,
            primaryAttempts,
            0,
            maxAttempts,
            commandBuffer,
            decodeSpec,
            keyIdPrefix,
            k,
            deduplicateSingleReply,
            deadlineNanos,
            listener
        );
    }

    private void tryBuiltInClusterTarget(
        List<PoolKey> primaryTargets,
        List<PoolKey> fallbackTargets,
        @Nullable PoolKey redirectOverride,
        boolean followedRedirect,
        @Nullable String partialCoverageMsg,
        int primaryStartIdx,
        int fallbackStartIdx,
        int primaryAttempts,
        int attempt,
        int maxAttempts,
        ByteBuffer commandBuffer,
        Resp2Codec.FtSearchDecodeSpec decodeSpec,
        @Nullable String keyIdPrefix,
        int k,
        boolean deduplicateSingleReply,
        long deadlineNanos,
        ActionListener<KnnHitList> listener
    ) {
        if (closed.get()) {
            listener.onFailure(new ClientClosedException("Redis KNN client is closed"));
            return;
        }
        long now = System.nanoTime();
        int remainingAttempts = Math.max(1, maxAttempts - attempt + (redirectOverride != null ? 1 : 0));
        long attemptDeadlineNanos = computeBuiltInClusterAttemptDeadline(now, deadlineNanos, remainingAttempts);
        final PoolKey target;
        final int effectiveFallbackStart;
        if (redirectOverride != null) {
            target = redirectOverride;
            effectiveFallbackStart = fallbackStartIdx;
        } else if (attempt < primaryAttempts) {
            target = primaryTargets.get((primaryStartIdx + attempt) % primaryTargets.size());
            effectiveFallbackStart = fallbackStartIdx;
        } else {
            effectiveFallbackStart = fallbackStartIdx >= 0
                ? fallbackStartIdx
                : Math.floorMod(clusterFallbackRoundRobinCounter.getAndIncrement(), fallbackTargets.size());
            int fallbackOffset = attempt - primaryAttempts;
            target = fallbackTargets.get((effectiveFallbackStart + fallbackOffset) % fallbackTargets.size());
        }
        eventLoop.sendFtSearch(target, commandBuffer.duplicate(), decodeSpec, attemptDeadlineNanos, new ActionListener<>() {
            @Override
            public void onResponse(Object reply) {
                final KnnHitList gathered;
                try {
                    KnnHitList parsed = reply instanceof KnnHitList hitList
                        ? hitList
                        : Resp2Codec.parseFtSearchResponse(reply, decodeSpec.idField(), keyIdPrefix, decodeSpec.metric(), k);
                    if (deduplicateSingleReply == false && parsed.size() <= k) {
                        gathered = parsed;
                    } else {
                        gathered = HitGatherer.gatherTopK(List.of(parsed), k);
                    }
                } catch (Exception e) {
                    handleFailure(e);
                    return;
                }
                listener.onResponse(partialCoverageMsg != null ? gathered.withPartialFailureMessage(partialCoverageMsg) : gathered);
            }

            @Override
            public void onFailure(Exception e) {
                handleFailure(e);
            }

            private void handleFailure(Exception e) {
                if (isTopologyTriggeringError(e)) {
                    requestTopologyRefreshWithCooldown();
                }
                boolean retryable = e != null
                    && (e instanceof ClientClosedException) == false
                    && (e instanceof PipelineSaturatedException || isTopologyTriggeringError(e));
                if (retryable
                    && closed.get() == false
                    && AsyncRedisKnnClient.this.topologyMode == TopologyMode.CLUSTER
                    && (deadlineNanos - System.nanoTime()) >= MIN_ATTEMPT_TIMEOUT_NANOS) {
                    if (followedRedirect == false && AsyncRedisKnnClient.this.readFrom != RedisReadFrom.REPLICA_ONLY) {
                        RedisEndpoint redirectEp = tryParseClusterMovedEndpoint(e, target.endpoint().host());
                        if (redirectEp != null && redirectEp.equals(target.endpoint()) == false) {
                            tryBuiltInClusterTarget(
                                primaryTargets,
                                fallbackTargets,
                                new PoolKey(redirectEp, ConnectionRole.DATA_MASTER),
                                true,
                                partialCoverageMsg,
                                primaryStartIdx,
                                effectiveFallbackStart,
                                primaryAttempts,
                                attempt + 1,
                                maxAttempts,
                                commandBuffer,
                                decodeSpec,
                                keyIdPrefix,
                                k,
                                deduplicateSingleReply,
                                deadlineNanos,
                                listener
                            );
                            return;
                        }
                    }
                    int nextAttempt = redirectOverride != null ? attempt : (attempt + 1);
                    if (nextAttempt < maxAttempts) {
                        tryBuiltInClusterTarget(
                            primaryTargets,
                            fallbackTargets,
                            null,
                            followedRedirect,
                            partialCoverageMsg,
                            primaryStartIdx,
                            effectiveFallbackStart,
                            primaryAttempts,
                            nextAttempt,
                            maxAttempts,
                            commandBuffer,
                            decodeSpec,
                            keyIdPrefix,
                            k,
                            deduplicateSingleReply,
                            deadlineNanos,
                            listener
                        );
                        return;
                    }
                }
                listener.onFailure(e);
            }
        });
    }

    private static BuiltInClusterSelection buildBuiltInClusterSelection(
        List<ClusterShard> shards,
        RedisReadFrom policy,
        ConnectionRole replicaRole
    ) {
        LinkedHashSet<PoolKey> masters = new LinkedHashSet<>(shards.size());
        LinkedHashSet<PoolKey> replicas = new LinkedHashSet<>();
        for (ClusterShard shard : shards) {
            masters.add(new PoolKey(shard.master(), ConnectionRole.DATA_MASTER));
            for (RedisEndpoint replica : shard.replicas()) {
                replicas.add(new PoolKey(replica, replicaRole));
            }
        }
        return switch (policy) {
            case MASTER -> new BuiltInClusterSelection(List.copyOf(masters), List.of(), null);
            case REPLICA_ONLY -> {
                if (replicas.isEmpty()) {
                    yield new BuiltInClusterSelection(
                        List.of(),
                        List.of(),
                        new IOException("No replica available in Redis Cluster with read_from=replica_only")
                    );
                }
                yield new BuiltInClusterSelection(List.copyOf(replicas), List.of(), null);
            }
            case REPLICA_PREFERRED -> {
                if (replicas.isEmpty()) {
                    yield new BuiltInClusterSelection(List.copyOf(masters), List.of(), null);
                }
                yield new BuiltInClusterSelection(List.copyOf(replicas), List.copyOf(masters), null);
            }
            case ANY -> {
                List<PoolKey> combined = new ArrayList<>(masters.size() + replicas.size());
                combined.addAll(masters);
                combined.addAll(replicas);
                yield new BuiltInClusterSelection(List.copyOf(combined), List.of(), null);
            }
        };
    }

    private void scatterAndGather(
        TargetSelection selection,
        TopologyMode mode,
        ByteBuffer commandBuffer,
        Resp2Codec.FtSearchDecodeSpec decodeSpec,
        @Nullable String keyIdPrefix,
        int k,
        boolean deduplicateSingleReply,
        long deadlineNanos,
        ActionListener<KnnHitList> listener
    ) {
        List<List<PoolKey>> shardPlans = selection.shardPlans();
        if (shardPlans.isEmpty() || (allowPartialResults == false && selection.preExistingFailureCount() > 0)) {
            if (mode != TopologyMode.STATIC) {
                requestTopologyRefreshWithCooldown();
            }
            Exception err = selection.missingReplicaError() != null
                ? selection.missingReplicaError()
                : new IOException("No Redis target endpoints available");
            listener.onFailure(err);
            return;
        }

        final int numTargets = shardPlans.size();
        final KnnHitList[] shardHits = new KnnHitList[numTargets];
        final AtomicInteger remaining = new AtomicInteger(numTargets);
        final AtomicInteger failures = new AtomicInteger(selection.preExistingFailureCount());
        final AtomicReference<Exception> firstError = new AtomicReference<>(selection.missingReplicaError());
        final AtomicBoolean sawTopologyTriggerError = new AtomicBoolean(isTopologyTriggeringError(selection.missingReplicaError()));

        for (int i = 0; i < numTargets; i++) {
            final int idx = i;
            List<PoolKey> plan = shardPlans.get(i);
            dispatchScatterShardAttempt(
                plan,
                0,
                false,
                mode,
                commandBuffer,
                decodeSpec,
                keyIdPrefix,
                k,
                deadlineNanos,
                new ActionListener<>() {
                    @Override
                    public void onResponse(KnnHitList hits) {
                        shardHits[idx] = hits;
                        onShardDone();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        failures.incrementAndGet();
                        firstError.compareAndSet(null, e);
                        if (isTopologyTriggeringError(e)) {
                            sawTopologyTriggerError.set(true);
                        }
                        onShardDone();
                    }

                    private void onShardDone() {
                        if (remaining.decrementAndGet() != 0) {
                            return;
                        }
                        finalizeGather(
                            shardHits,
                            failures.get(),
                            selection.preExistingFailureCount(),
                            firstError.get(),
                            sawTopologyTriggerError.get(),
                            mode,
                            k,
                            deduplicateSingleReply,
                            listener
                        );
                    }
                }
            );
        }
    }

    private void dispatchScatterShardAttempt(
        List<PoolKey> plan,
        int attempt,
        boolean followedRedirect,
        TopologyMode mode,
        ByteBuffer commandBuffer,
        Resp2Codec.FtSearchDecodeSpec decodeSpec,
        @Nullable String keyIdPrefix,
        int k,
        long deadlineNanos,
        ActionListener<KnnHitList> shardListener
    ) {
        if (closed.get()) {
            shardListener.onFailure(new ClientClosedException("Redis KNN client is closed"));
            return;
        }
        long now = System.nanoTime();
        long attemptDeadlineNanos = (plan.size() - attempt) <= 1
            ? deadlineNanos
            : computeBuiltInClusterAttemptDeadline(now, deadlineNanos, plan.size() - attempt);
        PoolKey target = plan.get(attempt);
        eventLoop.sendFtSearch(target, commandBuffer.duplicate(), decodeSpec, attemptDeadlineNanos, new ActionListener<>() {
            @Override
            public void onResponse(Object reply) {
                final KnnHitList parsed;
                try {
                    parsed = reply instanceof KnnHitList hitList
                        ? hitList
                        : Resp2Codec.parseFtSearchResponse(reply, decodeSpec.idField(), keyIdPrefix, decodeSpec.metric(), k);
                } catch (Exception e) {
                    handleShardFailure(e);
                    return;
                }
                shardListener.onResponse(parsed);
            }

            @Override
            public void onFailure(Exception e) {
                handleShardFailure(e);
            }

            private void handleShardFailure(Exception e) {
                boolean isTopoErr = isTopologyTriggeringError(e);
                if (isTopoErr && mode != TopologyMode.STATIC) {
                    requestTopologyRefreshWithCooldown();
                }
                boolean retryable = e != null
                    && (e instanceof ClientClosedException) == false
                    && (e instanceof PipelineSaturatedException || isTopoErr);
                if (retryable
                    && closed.get() == false
                    && AsyncRedisKnnClient.this.topologyMode == mode
                    && (deadlineNanos - System.nanoTime()) >= MIN_ATTEMPT_TIMEOUT_NANOS) {
                    if (mode == TopologyMode.CLUSTER
                        && followedRedirect == false
                        && AsyncRedisKnnClient.this.readFrom != RedisReadFrom.REPLICA_ONLY) {
                        // Only follow MOVED redirects (ASK requires atomic ASKING+cmd for single-key migration;
                        // for shard-wide FT.SEARCH, fall through plan and refresh topology instead).
                        RedisEndpoint redirectEp = tryParseClusterMovedEndpoint(e, target.endpoint().host());
                        if (redirectEp != null && redirectEp.equals(target.endpoint()) == false) {
                            List<PoolKey> redirectedPlan = new ArrayList<>(1 + Math.max(0, plan.size() - attempt - 1));
                            PoolKey redirectKey = new PoolKey(redirectEp, ConnectionRole.DATA_MASTER);
                            redirectedPlan.add(redirectKey);
                            for (int pIdx = attempt + 1; pIdx < plan.size(); pIdx++) {
                                PoolKey fallback = plan.get(pIdx);
                                if (fallback.equals(redirectKey) == false) {
                                    redirectedPlan.add(fallback);
                                }
                            }
                            dispatchScatterShardAttempt(
                                redirectedPlan,
                                0,
                                true,
                                mode,
                                commandBuffer,
                                decodeSpec,
                                keyIdPrefix,
                                k,
                                deadlineNanos,
                                shardListener
                            );
                            return;
                        }
                    }
                    if ((attempt + 1) < plan.size()) {
                        dispatchScatterShardAttempt(
                            plan,
                            attempt + 1,
                            followedRedirect,
                            mode,
                            commandBuffer,
                            decodeSpec,
                            keyIdPrefix,
                            k,
                            deadlineNanos,
                            shardListener
                        );
                        return;
                    }
                }
                shardListener.onFailure(e);
            }
        });
    }

    @Nullable
    static RedisEndpoint tryParseClusterRedirectEndpoint(@Nullable Exception e) {
        return tryParseClusterMovedEndpoint(e, null);
    }

    @Nullable
    static RedisEndpoint tryParseClusterMovedEndpoint(@Nullable Exception e, @Nullable String sourceHost) {
        if (!(e instanceof Resp2Codec.RedisProtocolException) || e.getMessage() == null) {
            return null;
        }
        String msg = e.getMessage();
        if (msg.startsWith("Redis returned error: ")) {
            msg = msg.substring("Redis returned error: ".length());
        }
        String trimmed = msg.trim();
        String upper = trimmed.toUpperCase(Locale.ROOT);
        if (upper.startsWith("MOVED ") == false) {
            return null;
        }
        String[] parts = trimmed.split("\\s+");
        if (parts.length < 3) {
            return null;
        }
        String hostPort = parts[2];
        int lastColon = hostPort.lastIndexOf(':');
        if (lastColon < 0 || lastColon == hostPort.length() - 1) {
            return null;
        }
        String rawHost = hostPort.substring(0, lastColon);
        String rawPort = hostPort.substring(lastColon + 1);
        final int port;
        try {
            port = Integer.parseInt(rawPort);
        } catch (NumberFormatException ignored) {
            return null;
        }
        if (port < 1 || port > 65535) {
            return null;
        }
        if (rawHost.startsWith("[") && rawHost.endsWith("]") && rawHost.length() >= 2) {
            rawHost = rawHost.substring(1, rawHost.length() - 1);
        }
        String normalizedHost;
        if (sourceHost != null && sourceHost.isBlank() == false) {
            normalizedHost = Resp2Codec.normalizeReportedHost(rawHost, sourceHost);
        } else if (rawHost.isBlank() || "0.0.0.0".equals(rawHost) || "::".equals(rawHost)) {
            return null;
        } else {
            normalizedHost = rawHost;
        }
        try {
            return new RedisEndpoint(normalizedHost, port);
        } catch (IllegalArgumentException ignored) {
            return null;
        }
    }

    private void finalizeGather(
        KnnHitList[] shardHits,
        int failureCount,
        int preExistingFailureCount,
        @Nullable Exception firstError,
        boolean sawTopologyTriggerError,
        TopologyMode mode,
        int k,
        boolean deduplicateSingleReply,
        ActionListener<KnnHitList> listener
    ) {
        KnnHitList gathered = null;
        Exception terminalError = null;
        try {
            if (failureCount > 0 && sawTopologyTriggerError && mode != TopologyMode.STATIC) {
                requestTopologyRefreshWithCooldown();
            }

            List<KnnHitList> successfulHits = new ArrayList<>(shardHits.length);
            for (KnnHitList list : shardHits) {
                if (list != null) {
                    successfulHits.add(list);
                }
            }

            String partialFailureMessage = null;
            if (failureCount > 0) {
                if (successfulHits.isEmpty() || allowPartialResults == false) {
                    terminalError = firstError != null ? firstError : new IOException("All Redis KNN shard requests failed");
                } else {
                    int totalShards = shardHits.length + preExistingFailureCount;
                    String errSummary = firstError != null ? firstError.getMessage() : "unknown";
                    partialFailureMessage = "partial Redis KNN results: "
                        + failureCount
                        + "/"
                        + totalShards
                        + " shard(s) failed ("
                        + errSummary
                        + ")";
                    logger.warn(
                        "Redis KNN scatter-gather partial failure: [{}/{}] shards failed (first error: {}); "
                            + "gathering partial results from [{}] responsive shard(s)",
                        failureCount,
                        totalShards,
                        errSummary,
                        successfulHits.size()
                    );
                }
            }

            if (terminalError == null) {
                if (deduplicateSingleReply == false && successfulHits.size() == 1 && successfulHits.get(0).size() <= k) {
                    gathered = successfulHits.get(0).withPartialFailureMessage(partialFailureMessage);
                } else {
                    gathered = HitGatherer.gatherTopK(successfulHits, k).withPartialFailureMessage(partialFailureMessage);
                }
            }
        } catch (Exception e) {
            terminalError = e;
        }
        // Complete listener OUTSIDE try/catch so downstream exceptions never cause double completion.
        if (terminalError != null) {
            listener.onFailure(terminalError);
        } else {
            listener.onResponse(gathered);
        }
    }

    private void requestTopologyRefreshWithCooldown() {
        long now = System.nanoTime();
        long prev = lastRefreshRequestNanos.get();
        if (prev == 0L || (now - prev) >= MIN_TOPOLOGY_REFRESH_COOLDOWN_NANOS) {
            if (lastRefreshRequestNanos.compareAndSet(prev, now)) {
                seedRotationCounter.incrementAndGet();
                sentinelRotationCounter.incrementAndGet();
                synchronized (discoveryLock) {
                    refreshRequestSeq++;
                    topologyRefreshRequested.set(true);
                }
            }
        }
    }

    static boolean isTopologyTriggeringError(@Nullable Exception e) {
        if (e == null || e instanceof ClientClosedException || e instanceof PipelineSaturatedException) {
            return false;
        }
        if (e instanceof TimeoutException) {
            return true;
        }
        if (e instanceof Resp2Codec.RedisProtocolException) {
            String msg = e.getMessage();
            if (msg == null) {
                return false;
            }
            String normalized = msg;
            if (normalized.startsWith("Redis READONLY failed:")) {
                return true;
            }
            if (normalized.startsWith("Redis returned error: ")) {
                normalized = normalized.substring("Redis returned error: ".length());
            } else if (normalized.startsWith("Redis AUTH failed: ")) {
                normalized = normalized.substring("Redis AUTH failed: ".length());
            }
            String upper = normalized.trim().toUpperCase(Locale.ROOT);
            return upper.startsWith("MOVED ")
                || upper.startsWith("ASK ")
                || upper.startsWith("CLUSTERDOWN")
                || upper.startsWith("LOADING")
                || upper.startsWith("READONLY")
                || upper.startsWith("TRYAGAIN")
                || upper.startsWith("MASTERDOWN");
        }
        return e instanceof IOException;
    }

    private TargetSelection selectShardTargets(
        List<ClusterShard> shards,
        RedisReadFrom policy,
        ConnectionRole replicaRole,
        int failedDiscoveryCount,
        @Nullable Exception discoveryError
    ) {
        int ticket = Math.floorMod(roundRobinCounter.getAndIncrement(), Integer.MAX_VALUE);
        List<List<PoolKey>> shardPlans = new ArrayList<>(shards.size());
        int preExistingFailures = failedDiscoveryCount;
        Exception preExistingError = discoveryError;

        for (int i = 0; i < shards.size(); i++) {
            ClusterShard shard = shards.get(i);
            try {
                shardPlans.add(buildSingleShardTargetPlan(shard, policy, replicaRole, ticket + i));
            } catch (IOException e) {
                preExistingFailures++;
                if (preExistingError == null) {
                    preExistingError = e;
                }
            }
        }
        return new TargetSelection(shardPlans, preExistingFailures, preExistingError);
    }

    private Set<PoolKey> collectActivePoolKeys(List<ClusterShard> shards, ConnectionRole replicaRole, TopologyMode mode) {
        Set<PoolKey> active = new HashSet<>();
        boolean includeReplicas = this.readFrom != RedisReadFrom.MASTER;
        for (ClusterShard shard : shards) {
            active.add(new PoolKey(shard.master(), ConnectionRole.DATA_MASTER));
            if (includeReplicas) {
                for (RedisEndpoint replica : shard.replicas()) {
                    active.add(new PoolKey(replica, replicaRole));
                }
            }
        }
        if (mode == TopologyMode.SENTINEL) {
            for (RedisEndpoint sentinel : sentinelEndpoints) {
                active.add(new PoolKey(sentinel, ConnectionRole.SENTINEL));
            }
        }
        return active;
    }

    private void evictUnusedConnections(long expectedGen, TopologyMode expectedMode, Set<PoolKey> activeKeys) {
        if (topologyGeneration.get() != expectedGen || this.topologyMode != expectedMode) {
            return;
        }
        Set<PoolKey> keep = new HashSet<>(activeKeys);
        if (expectedMode != TopologyMode.SENTINEL) {
            for (RedisEndpoint seed : seedEndpoints) {
                keep.add(new PoolKey(seed, ConnectionRole.DATA_MASTER));
            }
        } else {
            for (RedisEndpoint sentinel : sentinelEndpoints) {
                keep.add(new PoolKey(sentinel, ConnectionRole.SENTINEL));
            }
        }
        eventLoop.evictUnused(expectedGen, keep);
    }

    private AuthCredentials credentialsFor(ConnectionRole role) {
        return role == ConnectionRole.SENTINEL ? this.sentinelCredentials : this.dataCredentials;
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            synchronized (discoveryLock) {
                this.topologyGeneration.incrementAndGet();
                this.cachedTopology = null;
                if (discoveryWaiterSweepFuture != null) {
                    discoveryWaiterSweepFuture.cancel(false);
                    discoveryWaiterSweepFuture = null;
                }
            }
            completeDiscoveryWaiters(-1L, null, null, new ClientClosedException("Redis KNN client is closed"));
            boolean stopped = eventLoop.closeAndAwaitStop();
            synchronized (credentialsLock) {
                AuthCredentials prevData = this.dataCredentials;
                AuthCredentials prevSentinel = this.sentinelCredentials;
                this.dataCredentials = AuthCredentials.NONE;
                this.sentinelCredentials = AuthCredentials.NONE;
                if (stopped) {
                    prevData.clear();
                    prevSentinel.clear();
                }
            }
        }
    }

    private static AuthCredentials buildCredentials(
        @Nullable SecureString username,
        @Nullable SecureString password,
        String usernameSettingKey,
        String passwordSettingKey
    ) {
        byte[] userBytes = toUtf8Bytes(username);
        byte[] passBytes = toUtf8Bytes(password);
        if (passBytes == null || passBytes.length == 0) {
            if (userBytes != null && userBytes.length > 0) {
                Arrays.fill(userBytes, (byte) 0);
                throw new IllegalArgumentException("[" + usernameSettingKey + "] cannot be set without [" + passwordSettingKey + "]");
            }
            return AuthCredentials.NONE;
        }
        return new AuthCredentials(userBytes, passBytes);
    }

    private static byte[] toUtf8Bytes(@Nullable SecureString secret) {
        if (secret == null || secret.length() == 0) {
            return null;
        }
        ByteBuffer encoded = StandardCharsets.UTF_8.encode(CharBuffer.wrap(secret.getChars()));
        byte[] bytes = new byte[encoded.remaining()];
        encoded.get(bytes);
        if (encoded.hasArray()) {
            Arrays.fill(encoded.array(), (byte) 0);
        }
        return bytes;
    }

    private record DiscoveryWaiter(
        long generation,
        TopologyMode mode,
        long deadlineNanos,
        boolean retriedOnLeaderTimeout,
        @Nullable Supplier<ThreadContext.StoredContext> restorableContext,
        ActionListener<TopologySnapshot> listener,
        AtomicBoolean completed
    ) {}

    private record TargetSelection(List<List<PoolKey>> shardPlans, int preExistingFailureCount, @Nullable Exception missingReplicaError) {}

    private record BuiltInClusterSelection(
        List<PoolKey> primaryTargets,
        List<PoolKey> fallbackTargets,
        @Nullable Exception missingReplicaError
    ) {}

    private record DiscoveryResult(
        List<ClusterShard> shards,
        @Nullable ClusterShard[] indexedShards,
        int failedDiscoveryCount,
        @Nullable Exception firstError,
        boolean degradedReplicaDiscovery,
        boolean builtInClusterSearch
    ) {
        DiscoveryResult(
            List<ClusterShard> shards,
            int failedDiscoveryCount,
            @Nullable Exception firstError,
            boolean degradedReplicaDiscovery,
            boolean builtInClusterSearch
        ) {
            this(shards, null, failedDiscoveryCount, firstError, degradedReplicaDiscovery, builtInClusterSearch);
        }
    }

    private static final class TopologySnapshot {
        private final List<ClusterShard> shards;
        @Nullable
        private final ClusterShard[] indexedShards;
        private final long expiresAtNanos;
        private final long generation;
        private final TopologyMode mode;
        private final int failedDiscoveryCount;
        @Nullable
        private final Exception discoveryError;
        private final boolean builtInClusterSearch;
        private final AtomicReferenceArray<BuiltInClusterSelection> cachedClusterSelections = new AtomicReferenceArray<>(
            RedisReadFrom.values().length
        );

        TopologySnapshot(
            List<ClusterShard> shards,
            @Nullable ClusterShard[] indexedShards,
            long expiresAtNanos,
            long generation,
            TopologyMode mode,
            int failedDiscoveryCount,
            @Nullable Exception discoveryError,
            boolean builtInClusterSearch
        ) {
            this.shards = shards;
            this.indexedShards = indexedShards;
            this.expiresAtNanos = expiresAtNanos;
            this.generation = generation;
            this.mode = mode;
            this.failedDiscoveryCount = failedDiscoveryCount;
            this.discoveryError = discoveryError;
            this.builtInClusterSearch = builtInClusterSearch;
        }

        List<ClusterShard> shards() {
            return shards;
        }

        @Nullable
        ClusterShard[] indexedShards() {
            return indexedShards;
        }

        @Nullable
        ClusterShard indexedShard(int shardId) {
            if (indexedShards != null && indexedShards.length > 0) {
                return indexedShards[Math.floorMod(shardId, indexedShards.length)];
            }
            if (shards.isEmpty() == false) {
                return shards.get(Math.floorMod(shardId, shards.size()));
            }
            return null;
        }

        long expiresAtNanos() {
            return expiresAtNanos;
        }

        long generation() {
            return generation;
        }

        TopologyMode mode() {
            return mode;
        }

        int failedDiscoveryCount() {
            return failedDiscoveryCount;
        }

        @Nullable
        Exception discoveryError() {
            return discoveryError;
        }

        boolean builtInClusterSearch() {
            return builtInClusterSearch;
        }

        BuiltInClusterSelection builtInClusterSelection(RedisReadFrom policy, ConnectionRole replicaRole) {
            if (replicaRole == ConnectionRole.DATA_REPLICA) {
                int idx = policy.ordinal();
                BuiltInClusterSelection cached = cachedClusterSelections.get(idx);
                if (cached != null) {
                    return cached;
                }
                BuiltInClusterSelection computed = buildBuiltInClusterSelection(shards, policy, replicaRole);
                cachedClusterSelections.compareAndSet(idx, null, computed);
                return cachedClusterSelections.get(idx);
            }
            return buildBuiltInClusterSelection(shards, policy, replicaRole);
        }
    }
}
