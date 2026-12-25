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

import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.externalknn.driver.rescore.grpc.GrpcRescoreSettings.GrpcEndpoint;
import org.elasticsearch.plugin.externalknn.http.HttpClientSupport;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreSettings;
import org.elasticsearch.plugin.externalknn.rescore.model.ParamValue;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreRequest;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreResponse;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreDriver;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;
import org.elasticsearch.plugin.externalknn.spi.DriverContext;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLContext;

/**
 * Unary HTTP/2 gRPC {@link RescoreDriver} backed by {@link AsyncHttp2GrpcClient} with live dynamic
 * settings updates, keystore credential/TLS rotation, and graceful client retirement.
 */
public final class GrpcRescoreDriver implements RescoreDriver {

    public static final String TYPE = "grpc";
    private static final Logger logger = LogManager.getLogger(GrpcRescoreDriver.class);
    private static final long MIN_RETIRE_GRACE_MS = 5_000L;
    private static final long RETIRE_MARGIN_MS = 2_000L;

    private record RuntimeSnapshot(
        AsyncHttp2GrpcClient client,
        List<GrpcEndpoint> endpoints,
        long timeoutNanos,
        long connectTimeoutNanos,
        int maxConcurrentRequests,
        String authHeader,
        String authScheme
    ) {}

    private final String providerName;
    private final int connectionsPerEndpoint;
    private final DriverContext driverContext;
    private final Object configLock = new Object();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Set<AsyncHttp2GrpcClient> retiringClients = ConcurrentHashMap.newKeySet();
    private final Set<ScheduledFuture<?>> retirementFutures = ConcurrentHashMap.newKeySet();

    private volatile RuntimeSnapshot snapshot;
    @Nullable
    private String currentApiKey;
    @Nullable
    private SSLContext currentSslContext;
    @Nullable
    private byte[] currentCaCertDigest;

    public GrpcRescoreDriver(
        String providerName,
        Settings nodeSettings,
        Settings providerSettings,
        Settings secureSettings,
        DriverContext driverContext
    ) {
        this.providerName = Objects.requireNonNull(providerName, "providerName must not be null");
        this.driverContext = Objects.requireNonNull(driverContext, "driverContext must not be null");
        this.connectionsPerEndpoint = GrpcRescoreSettings.PROVIDER_CONNECTIONS_PER_ENDPOINT
            .getConcreteSettingForNamespace(providerName)
            .get(nodeSettings);

        this.currentApiKey = extractOptionalApiKey(secureSettings, providerName);
        SslMaterial ssl = buildOptionalSslMaterial(secureSettings, providerName);
        this.currentSslContext = ssl != null ? ssl.context() : null;
        this.currentCaCertDigest = ssl != null ? ssl.sha256() : null;
        this.snapshot = createSnapshotLocked(providerSettings);
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public String providerName() {
        return providerName;
    }

    @Override
    public long timeoutNanos() {
        return snapshot.timeoutNanos();
    }

    @Override
    public int maxConcurrentRequests() {
        return snapshot.maxConcurrentRequests();
    }

    public int activeSelectorShardCount() {
        return snapshot.client().selectorShardCount();
    }

    @Override
    @Nullable
    public Object prepareQueryContext(@Nullable float[] queryVector, Map<String, ParamValue> params) {
        return RescoreProtoCodec.encodeRequestStaticPrefix(queryVector, params);
    }

    @Override
    public boolean completesOnWorkerThread() {
        return true;
    }

    @Override
    public CompletableFuture<RescoreResponse> rescoreAsync(RescoreRequest request) {
        if (closed.get()) {
            return CompletableFuture.failedFuture(new ClientClosedException("GrpcRescoreDriver [" + providerName + "] is closed"));
        }
        AsyncHttp2GrpcClient client = snapshot.client();
        CompletableFuture<RescoreResponse> future = client.rescoreAsync(request);
        if (client.isRetired() && closed.get() == false && future.isCompletedExceptionally()) {
            AsyncHttp2GrpcClient refreshed = snapshot.client();
            if (refreshed != client) {
                return refreshed.rescoreAsync(request);
            }
        }
        return future;
    }

    @Override
    public void updateDynamicSettings(Settings providerSettings) {
        AsyncHttp2GrpcClient oldClient = null;
        long prevTimeoutNanos = 0L;
        synchronized (configLock) {
            if (closed.get()) {
                return;
            }
            RuntimeSnapshot prev = this.snapshot;
            List<GrpcEndpoint> endpoints = GrpcRescoreSettings.parseAndValidateEndpoints(providerName, providerSettings);
            long timeoutNanos = ExternalRescoreSettings.PROVIDER_TIMEOUT
                .getConcreteSettingForNamespace(providerName)
                .get(providerSettings)
                .nanos();
            long connectTimeoutNanos = ExternalRescoreSettings.PROVIDER_CONNECT_TIMEOUT
                .getConcreteSettingForNamespace(providerName)
                .get(providerSettings)
                .nanos();
            int maxConcurrent = ExternalRescoreSettings.PROVIDER_MAX_CONCURRENT_REQUESTS
                .getConcreteSettingForNamespace(providerName)
                .get(providerSettings);
            String authHeader = ExternalRescoreSettings.PROVIDER_AUTH_HEADER
                .getConcreteSettingForNamespace(providerName)
                .get(providerSettings);
            String authScheme = ExternalRescoreSettings.PROVIDER_AUTH_SCHEME
                .getConcreteSettingForNamespace(providerName)
                .get(providerSettings);

            // Skip rebuilding HTTP/2 client & selectors when only metadata settings (e.g. id_field,
            // score_normalization, fallback_on_error) changed.
            if (prev.endpoints().equals(endpoints)
                && prev.timeoutNanos() == timeoutNanos
                && prev.connectTimeoutNanos() == connectTimeoutNanos
                && prev.maxConcurrentRequests() == maxConcurrent
                && Objects.equals(prev.authHeader(), authHeader)
                && Objects.equals(prev.authScheme(), authScheme)) {
                return;
            }

            AsyncHttp2GrpcClient nextClient = buildClient(
                endpoints,
                timeoutNanos,
                connectTimeoutNanos,
                maxConcurrent,
                authHeader,
                authScheme,
                currentApiKey,
                currentSslContext
            );
            this.snapshot = new RuntimeSnapshot(
                nextClient,
                endpoints,
                timeoutNanos,
                connectTimeoutNanos,
                maxConcurrent,
                authHeader,
                authScheme
            );
            oldClient = prev.client();
            prevTimeoutNanos = prev.timeoutNanos();
            retiringClients.add(oldClient);
        }
        if (oldClient != null) {
            retireOldClient(oldClient, prevTimeoutNanos);
        }
    }

    @Override
    public void reloadCredentials(Settings secureSettings) {
        AsyncHttp2GrpcClient oldClient = null;
        long prevTimeoutNanos = 0L;
        synchronized (configLock) {
            if (closed.get()) {
                return;
            }
            String nextApiKey = extractOptionalApiKey(secureSettings, providerName);
            SslMaterial nextSsl = buildOptionalSslMaterial(secureSettings, providerName);
            SSLContext nextSslContext = nextSsl != null ? nextSsl.context() : null;
            byte[] nextDigest = nextSsl != null ? nextSsl.sha256() : null;
            if (Objects.equals(this.currentApiKey, nextApiKey) && Arrays.equals(this.currentCaCertDigest, nextDigest)) {
                return;
            }
            RuntimeSnapshot prev = this.snapshot;
            AsyncHttp2GrpcClient nextClient = buildClient(
                prev.endpoints(),
                prev.timeoutNanos(),
                prev.connectTimeoutNanos(),
                prev.maxConcurrentRequests(),
                prev.authHeader(),
                prev.authScheme(),
                nextApiKey,
                nextSslContext
            );
            this.currentApiKey = nextApiKey;
            this.currentSslContext = nextSslContext;
            this.currentCaCertDigest = nextDigest;
            this.snapshot = new RuntimeSnapshot(
                nextClient,
                prev.endpoints(),
                prev.timeoutNanos(),
                prev.connectTimeoutNanos(),
                prev.maxConcurrentRequests(),
                prev.authHeader(),
                prev.authScheme()
            );
            oldClient = prev.client();
            prevTimeoutNanos = prev.timeoutNanos();
            retiringClients.add(oldClient);
        }
        if (oldClient != null) {
            retireOldClient(oldClient, prevTimeoutNanos);
        }
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true) == false) {
            return;
        }
        AsyncHttp2GrpcClient activeClient;
        synchronized (configLock) {
            for (ScheduledFuture<?> f : retirementFutures) {
                try {
                    f.cancel(false);
                } catch (Throwable ignored) {}
            }
            retirementFutures.clear();
            activeClient = snapshot != null ? snapshot.client() : null;
        }
        if (activeClient != null) {
            activeClient.close();
        }
        for (AsyncHttp2GrpcClient retiring : retiringClients) {
            try {
                retiring.close();
            } catch (Throwable ignored) {}
        }
        retiringClients.clear();
    }

    private RuntimeSnapshot createSnapshotLocked(Settings providerSettings) {
        List<GrpcEndpoint> endpoints = GrpcRescoreSettings.parseAndValidateEndpoints(providerName, providerSettings);
        long timeoutNanos = ExternalRescoreSettings.PROVIDER_TIMEOUT
            .getConcreteSettingForNamespace(providerName)
            .get(providerSettings)
            .nanos();
        long connectTimeoutNanos = ExternalRescoreSettings.PROVIDER_CONNECT_TIMEOUT
            .getConcreteSettingForNamespace(providerName)
            .get(providerSettings)
            .nanos();
        int maxConcurrent = ExternalRescoreSettings.PROVIDER_MAX_CONCURRENT_REQUESTS
            .getConcreteSettingForNamespace(providerName)
            .get(providerSettings);
        String authHeader = ExternalRescoreSettings.PROVIDER_AUTH_HEADER
            .getConcreteSettingForNamespace(providerName)
            .get(providerSettings);
        String authScheme = ExternalRescoreSettings.PROVIDER_AUTH_SCHEME
            .getConcreteSettingForNamespace(providerName)
            .get(providerSettings);
        AsyncHttp2GrpcClient client = buildClient(
            endpoints,
            timeoutNanos,
            connectTimeoutNanos,
            maxConcurrent,
            authHeader,
            authScheme,
            currentApiKey,
            currentSslContext
        );
        return new RuntimeSnapshot(client, endpoints, timeoutNanos, connectTimeoutNanos, maxConcurrent, authHeader, authScheme);
    }

    private AsyncHttp2GrpcClient buildClient(
        List<GrpcEndpoint> endpoints,
        long timeoutNanos,
        long connectTimeoutNanos,
        int maxConcurrent,
        String authHeader,
        String authScheme,
        @Nullable String apiKey,
        @Nullable SSLContext sslContext
    ) {
        String effectiveAuthHeader = (authHeader != null && authHeader.isEmpty() == false && apiKey != null) ? authHeader : null;
        String effectiveAuthValue = null;
        if (effectiveAuthHeader != null) {
            effectiveAuthValue = (authScheme != null && authScheme.isEmpty() == false) ? (authScheme + " " + apiKey) : apiKey;
        }
        try {
            return new AsyncHttp2GrpcClient(
                providerName,
                endpoints,
                connectionsPerEndpoint,
                timeoutNanos,
                connectTimeoutNanos,
                maxConcurrent,
                effectiveAuthHeader,
                effectiveAuthValue,
                sslContext,
                driverContext.selectorExecutor(),
                driverContext.executor(),
                driverContext.dnsPermits()
            );
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to initialize gRPC rescore client for provider [" + providerName + "]", ex);
        }
    }

    private void retireOldClient(AsyncHttp2GrpcClient oldClient, long prevTimeoutNanos) {
        if (closed.get()) {
            closeRetiringClientNow(oldClient);
            return;
        }
        AtomicReference<ScheduledFuture<?>> futureRef = new AtomicReference<>();
        AtomicBoolean closeInitiated = new AtomicBoolean(false);
        Runnable closeTask = () -> {
            if (closeInitiated.compareAndSet(false, true) == false) {
                return;
            }
            ScheduledFuture<?> f = futureRef.getAndSet(null);
            if (f != null) {
                f.cancel(false);
                retirementFutures.remove(f);
            }
            closeRetiringClientNow(oldClient);
        };
        Runnable closeAsyncOnDrain = () -> {
            if (closeInitiated.get()) {
                return;
            }
            try {
                driverContext.executor().execute(closeTask);
            } catch (RejectedExecutionException ignored) {
                closeTask.run();
            }
        };

        // If no RPCs are in flight on oldClient, close immediately so selector permits are freed
        // before returning from live settings updates / keystore reloads.
        if (oldClient.retire(closeAsyncOnDrain)) {
            closeTask.run();
            return;
        }

        // RPCs are still in flight: drain cleanly and arm an upper-bound forced-close safety timer.
        if (closed.get()) {
            closeTask.run();
            return;
        }
        long graceMs = Math.max(MIN_RETIRE_GRACE_MS, TimeUnit.NANOSECONDS.toMillis(Math.max(0L, prevTimeoutNanos)) + RETIRE_MARGIN_MS);
        if (driverContext.scheduler() != null) {
            try {
                ScheduledFuture<?> f = driverContext.scheduler().schedule(closeTask, graceMs, TimeUnit.MILLISECONDS);
                futureRef.set(f);
                retirementFutures.add(f);
                if (closeInitiated.get() || f.isDone()) {
                    f.cancel(false);
                    retirementFutures.remove(f);
                } else if (closed.get()) {
                    closeTask.run();
                }
                return;
            } catch (RejectedExecutionException ignored) {
                if (closed.get()) {
                    closeTask.run();
                    return;
                }
                // Scheduler saturated during live reload: fall through to delayedExecutor to preserve drain grace.
            }
        }
        CompletableFuture.delayedExecutor(graceMs, TimeUnit.MILLISECONDS).execute(closeTask);
    }

    private void closeRetiringClientNow(AsyncHttp2GrpcClient oldClient) {
        try {
            oldClient.close();
        } catch (Throwable ex) {
            logger.debug("Error closing retired gRPC client for provider [{}]", providerName, ex);
        } finally {
            retiringClients.remove(oldClient);
        }
    }

    private record SslMaterial(SSLContext context, byte[] sha256) {}

    @Nullable
    private static String extractOptionalApiKey(@Nullable Settings secureSettings, String providerName) {
        if (secureSettings == null) {
            return null;
        }
        try (
            SecureString secret = ExternalRescoreSettings.PROVIDER_API_KEY
                .getConcreteSettingForNamespace(providerName)
                .get(secureSettings)
        ) {
            if (secret == null || secret.length() == 0) {
                return null;
            }
            String s = secret.toString().trim();
            if (s.isEmpty()) {
                return null;
            }
            GrpcRescoreSettings.validateApiKey(providerName, s);
            return s;
        }
    }

    @Nullable
    private static SslMaterial buildOptionalSslMaterial(@Nullable Settings secureSettings, String providerName) {
        byte[] caPem = HttpClientSupport.extractOptionalPemBytes(
            secureSettings,
            ExternalRescoreSettings.PROVIDER_TLS_CA_CERT,
            providerName
        );
        if (caPem == null) {
            return null;
        }
        try {
            byte[] digest = sha256(caPem);
            SSLContext ctx = HttpClientSupport.buildSslContextFromPem(
                caPem,
                ExternalRescoreSettings.PROVIDERS_PREFIX + providerName + ".tls.ca_cert"
            );
            return new SslMaterial(ctx, digest);
        } finally {
            Arrays.fill(caPem, (byte) 0);
        }
    }

    private static byte[] sha256(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 not available", ex);
        }
    }
}
