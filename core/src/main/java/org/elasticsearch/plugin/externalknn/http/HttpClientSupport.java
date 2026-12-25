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

package org.elasticsearch.plugin.externalknn.http;

import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.Logger;

import java.io.ByteArrayInputStream;
import java.net.http.HttpClient;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.Arrays;
import java.util.Collection;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * Shared zero-dependency HTTP/2 client lifecycle, graceful retirement, and in-memory PEM TLS
 * truststore helpers for HTTP backend drivers ({@code qdrant}, {@code milvus}, {@code vespa}).
 */
public final class HttpClientSupport {

    private static final long MIN_RETIRE_GRACE_MS = 5_000L;
    private static final long RETIRE_TIMEOUT_MARGIN_MS = 2_000L;

    private HttpClientSupport() {}

    /**
     * Reference-counted lease around a JDK 21 {@link HttpClient} ensuring {@link HttpClient#shutdown()}
     * is never invoked concurrently with an active {@code sendAsync()} dispatch during live settings
     * or TLS certificate reloads.
     */
    public static final class ClientLease {
        private final HttpClient client;
        private final AtomicInteger activeDispatches = new AtomicInteger(0);
        private final AtomicBoolean retired = new AtomicBoolean(false);
        private final AtomicBoolean shutdownInitiated = new AtomicBoolean(false);

        public ClientLease(HttpClient client) {
            this.client = client;
        }

        public HttpClient client() {
            return client;
        }

        /**
         * Attempts to pin this client for the duration of a synchronous {@code sendAsync()} call.
         * Returns {@code false} once {@link #markRetired()} has been invoked, signalling the caller
         * to re-read the latest {@code ConfigSnapshot} and dispatch on the replacement client.
         */
        public boolean tryAcquireDispatch() {
            while (true) {
                if (retired.get()) {
                    return false;
                }
                int cur = activeDispatches.get();
                if (activeDispatches.compareAndSet(cur, cur + 1)) {
                    if (retired.get()) {
                        releaseDispatch();
                        return false;
                    }
                    return true;
                }
            }
        }

        public void releaseDispatch() {
            int remaining = activeDispatches.decrementAndGet();
            if (remaining == 0 && retired.get()) {
                initiateGracefulShutdownOnce();
            }
        }

        public void markRetired() {
            retired.set(true);
            if (activeDispatches.get() == 0) {
                initiateGracefulShutdownOnce();
            }
        }

        private void initiateGracefulShutdownOnce() {
            if (shutdownInitiated.compareAndSet(false, true)) {
                try {
                    client.shutdown();
                } catch (Throwable ignored) {
                    // Best-effort graceful drain
                }
            }
        }
    }

    /**
     * Redacts any embedded {@code user:pass@} authority credentials from a raw URL string before
     * including it in exception messages or logs.
     */
    public static String redactUrlForError(String url) {
        if (url == null) {
            return "";
        }
        int schemeSep = url.indexOf("://");
        if (schemeSep >= 0) {
            int authStart = schemeSep + 3;
            int pathStart = url.indexOf('/', authStart);
            int authEnd = pathStart >= 0 ? pathStart : url.length();
            int atIdx = url.lastIndexOf('@', authEnd - 1);
            if (atIdx >= authStart) {
                return url.substring(0, authStart) + "***@" + url.substring(atIdx + 1);
            }
        }
        if (url.indexOf('@') >= 0) {
            return "<redacted>";
        }
        return url;
    }

    /**
     * Phase 1 of graceful client retirement — MUST be invoked while holding the caller's {@code configLock}
     * so a racing {@code close()} always sees {@code oldLease.client()} in {@code retiringClients}.
     */
    public static void beginClientRetirement(ClientLease oldLease, Set<HttpClient> retiringClients) {
        retiringClients.removeIf(HttpClient::isTerminated);
        retiringClients.add(oldLease.client());
        oldLease.markRetired();
    }

    /**
     * Phase 2 of graceful client retirement — invoked after releasing {@code configLock}. Forces
     * immediate shutdown if {@code closed} is already true; otherwise schedules forced
     * {@link HttpClient#shutdownNow()} strictly after {@code max(5s, prevTimeout + 2s)} and tracks
     * the scheduled future so {@code close()} can cancel pending timers cleanly.
     */
    @Nullable
    public static ScheduledFuture<?> scheduleClientForcedShutdown(
        HttpClient oldClient,
        Set<HttpClient> retiringClients,
        @Nullable Set<ScheduledFuture<?>> retirementFutures,
        AtomicBoolean closed,
        @Nullable ScheduledExecutorService scheduler,
        long prevTimeoutNanos,
        String providerName,
        Logger logger
    ) {
        if (closed.get()) {
            closeAllClients(java.util.List.of(oldClient), 2_000L, providerName, logger);
            retiringClients.remove(oldClient);
            return null;
        }
        long graceMs = Math.max(MIN_RETIRE_GRACE_MS, TimeUnit.NANOSECONDS.toMillis(Math.max(0L, prevTimeoutNanos)) + RETIRE_TIMEOUT_MARGIN_MS);
        AtomicReference<ScheduledFuture<?>> futureRef = new AtomicReference<>();
        AtomicBoolean taskFinished = new AtomicBoolean(false);
        Runnable forceClose = () -> {
            try {
                if (oldClient.isTerminated() == false) {
                    oldClient.shutdownNow();
                }
            } catch (Throwable ex) {
                logger.debug("Error forcing shutdown of retired HTTP client for provider [{}]", providerName, ex);
            } finally {
                retiringClients.remove(oldClient);
                taskFinished.set(true);
                ScheduledFuture<?> f = futureRef.get();
                if (f != null && retirementFutures != null) {
                    retirementFutures.remove(f);
                }
            }
        };
        if (scheduler != null) {
            try {
                ScheduledFuture<?> future = scheduler.schedule(forceClose, graceMs, TimeUnit.MILLISECONDS);
                futureRef.set(future);
                if (retirementFutures != null) {
                    retirementFutures.add(future);
                    if (taskFinished.get() || future.isDone()) {
                        retirementFutures.remove(future);
                    }
                }
                if (closed.get()) {
                    future.cancel(false);
                    if (retirementFutures != null) {
                        retirementFutures.remove(future);
                    }
                    closeAllClients(java.util.List.of(oldClient), 2_000L, providerName, logger);
                    retiringClients.remove(oldClient);
                    return null;
                }
                return future;
            } catch (RejectedExecutionException ignored) {
                if (closed.get()) {
                    closeAllClients(java.util.List.of(oldClient), 2_000L, providerName, logger);
                    retiringClients.remove(oldClient);
                    return null;
                }
                // Fall through to delayedExecutor so retired HttpClients never leak when the ES scheduler rejects.
            }
        }
        // Fallback when no scheduler was provided (direct client usage): enforce forced shutdown
        // via CompletableFuture.delayedExecutor so retired clients never leak indefinitely.
        CompletableFuture.delayedExecutor(graceMs, TimeUnit.MILLISECONDS).execute(() -> {
            if (oldClient.isTerminated() == false) {
                forceClose.run();
            } else {
                retiringClients.remove(oldClient);
            }
        });
        return null;
    }

    /**
     * Cancels and clears all tracked client retirement timers during driver shutdown.
     */
    public static void cancelRetirementFutures(Set<ScheduledFuture<?>> retirementFutures) {
        for (ScheduledFuture<?> f : retirementFutures) {
            try {
                f.cancel(false);
            } catch (Throwable ignored) {}
        }
        retirementFutures.clear();
    }

    /**
     * Convenience wrapper combining {@link #beginClientRetirement} and {@link #scheduleClientForcedShutdown}.
     */
    @Nullable
    public static ScheduledFuture<?> retireClientGracefully(
        ClientLease oldLease,
        Set<HttpClient> retiringClients,
        @Nullable ScheduledExecutorService scheduler,
        long prevTimeoutNanos,
        String providerName,
        Logger logger
    ) {
        beginClientRetirement(oldLease, retiringClients);
        return scheduleClientForcedShutdown(
            oldLease.client(),
            retiringClients,
            null,
            new AtomicBoolean(false),
            scheduler,
            prevTimeoutNanos,
            providerName,
            logger
        );
    }

    /**
     * Forces immediate shutdown on all supplied {@link HttpClient} instances and awaits termination
     * against a single shared wall-clock budget so shutdown latency stays bounded regardless of how
     * many clients were retiring.
     */
    public static void closeAllClients(
        Collection<HttpClient> clients,
        long totalAwaitMillis,
        String providerName,
        Logger logger
    ) {
        for (HttpClient client : clients) {
            if (client == null) {
                continue;
            }
            try {
                client.shutdownNow();
            } catch (Throwable ex) {
                logger.debug("Error shutting down HTTP client for provider [{}]", providerName, ex);
            }
        }
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0L, totalAwaitMillis));
        for (HttpClient client : clients) {
            if (client == null || client.isTerminated()) {
                continue;
            }
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(Math.max(0L, deadlineNanos - System.nanoTime()));
            if (remainingMs <= 0L) {
                break;
            }
            try {
                client.awaitTermination(java.time.Duration.ofMillis(remainingMs));
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            } catch (Throwable ex) {
                logger.debug("Error awaiting HTTP client termination for provider [{}]", providerName, ex);
            }
        }
    }

    /**
     * Extracts optional PEM certificate bytes from an Elasticsearch keystore {@link SecureString}.
     * Uses unsigned byte comparison so non-ASCII UTF-8 bytes and control bytes are never
     * misclassified as whitespace and silently treated as unset.
     */
    @Nullable
    public static byte[] extractOptionalPemBytes(@Nullable SecureString secret) {
        if (secret == null || secret.length() == 0) {
            return null;
        }
        char[] chars = secret.getChars();
        ByteBuffer encoded = StandardCharsets.UTF_8.encode(CharBuffer.wrap(chars));
        byte[] bytes = new byte[encoded.remaining()];
        encoded.get(bytes);
        if (encoded.hasArray()) {
            Arrays.fill(encoded.array(), (byte) 0);
        }
        boolean allAsciiWhitespace = true;
        for (byte b : bytes) {
            int ub = b & 0xFF;
            if (ub != ' ' && ub != '\t' && ub != '\r' && ub != '\n') {
                allAsciiWhitespace = false;
                break;
            }
        }
        if (allAsciiWhitespace) {
            Arrays.fill(bytes, (byte) 0);
            return null;
        }
        return bytes;
    }

    @Nullable
    public static byte[] extractOptionalPemBytes(
        @Nullable Settings secureSettings,
        AffixSetting<SecureString> setting,
        String providerName
    ) {
        if (secureSettings == null) {
            return null;
        }
        try (SecureString secret = setting.getConcreteSettingForNamespace(providerName).get(secureSettings)) {
            return extractOptionalPemBytes(secret);
        }
    }

    /**
     * Builds an in-memory TLS {@link SSLContext} trusting all X.509 certificates parsed from
     * {@code pemBytes}, requiring zero filesystem entitlements.
     */
    public static SSLContext buildSslContextFromPem(byte[] pemBytes, String settingKey) {
        try {
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            Collection<? extends Certificate> certs = cf.generateCertificates(new ByteArrayInputStream(pemBytes));
            if (certs == null || certs.isEmpty()) {
                throw new IllegalArgumentException(settingKey + " does not contain any valid X.509 PEM certificate");
            }
            KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
            ks.load(null, null);
            int idx = 0;
            for (Certificate cert : certs) {
                ks.setCertificateEntry("external-knn-ca-" + idx++, cert);
            }
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ks);
            SSLContext ctx = SSLContext.getInstance("TLS");
            ctx.init(null, tmf.getTrustManagers(), null);
            return ctx;
        } catch (IllegalArgumentException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalArgumentException(
                "Invalid X.509 PEM certificate in " + settingKey + ": " + ex.getMessage(),
                ex
            );
        }
    }
}
