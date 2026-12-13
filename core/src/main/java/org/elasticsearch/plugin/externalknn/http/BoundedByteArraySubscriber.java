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

import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugin.externalknn.spi.BackendProtocolException;

import java.io.ByteArrayOutputStream;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.function.Function;

/**
 * Bounded, streaming {@link HttpResponse.BodySubscriber} shared by HTTP/2 backend drivers.
 * <p>
 * Completes {@link #bodyFuture} and publishes terminal {@code volatile} overflow/truncation state
 * <em>before</em> cancelling the upstream {@link Flow.Subscription}. This prevents JDK 21's HTTP/2
 * {@code Stream.cancelImpl} and HTTP/1.1 {@code Http1AsyncReceiver} cancellation errors from masking
 * non-retryable 2xx body-cap overflows or non-2xx truncated error responses as retryable
 * {@code IOException}s.
 */
public final class BoundedByteArraySubscriber implements HttpResponse.BodySubscriber<byte[]> {

    private final int statusCode;
    private final int maxBytes;
    private final boolean failOnOverflow;
    private final Function<String, ? extends BackendProtocolException> overflowExceptionFactory;
    private final ByteArrayOutputStream buffer;
    private final CompletableFuture<byte[]> bodyFuture = new CompletableFuture<>();
    private final Object lock = new Object();

    private Flow.Subscription subscription;
    private int totalBytes;
    private boolean done;

    @Nullable
    private volatile BackendProtocolException overflowError;
    @Nullable
    private volatile byte[] truncatedBody;

    public BoundedByteArraySubscriber(
        int statusCode,
        int maxBytes,
        boolean failOnOverflow,
        Function<String, ? extends BackendProtocolException> overflowExceptionFactory
    ) {
        if (maxBytes < 1) {
            throw new IllegalArgumentException("maxBytes must be >= 1, got [" + maxBytes + "]");
        }
        this.statusCode = statusCode;
        this.maxBytes = maxBytes;
        this.failOnOverflow = failOnOverflow;
        this.overflowExceptionFactory = Objects.requireNonNull(overflowExceptionFactory, "overflowExceptionFactory must not be null");
        this.buffer = new ByteArrayOutputStream(Math.min(maxBytes, 8192));
    }

    public int statusCode() {
        return statusCode;
    }

    @Nullable
    public BackendProtocolException overflowError() {
        return overflowError;
    }

    @Nullable
    public byte[] truncatedBody() {
        return truncatedBody;
    }

    @Override
    public void onSubscribe(Flow.Subscription subscription) {
        boolean cancelNow = false;
        synchronized (lock) {
            if (done || this.subscription != null) {
                cancelNow = true;
            } else {
                this.subscription = subscription;
            }
        }
        if (cancelNow) {
            subscription.cancel();
        } else {
            subscription.request(1L);
        }
    }

    @Override
    public void onNext(List<ByteBuffer> items) {
        Flow.Subscription toCancel = null;
        Flow.Subscription toRequest = null;
        BackendProtocolException overflow = null;
        byte[] truncated = null;

        synchronized (lock) {
            if (done) {
                return;
            }
            for (ByteBuffer bb : items) {
                int remaining = bb.remaining();
                if (remaining <= 0) {
                    continue;
                }
                int spaceLeft = maxBytes - totalBytes;
                if (remaining > spaceLeft) {
                    if (failOnOverflow) {
                        done = true;
                        toCancel = subscription;
                        overflow = overflowExceptionFactory.apply(
                            "Response body exceeded maximum allowed size [" + maxBytes + "] bytes"
                        );
                        this.overflowError = overflow;
                        break;
                    }
                    if (spaceLeft > 0) {
                        copyBytes(bb, spaceLeft);
                        totalBytes += spaceLeft;
                    }
                    done = true;
                    toCancel = subscription;
                    truncated = buffer.toByteArray();
                    this.truncatedBody = truncated;
                    break;
                }
                copyBytes(bb, remaining);
                totalBytes += remaining;
            }
            if (done == false) {
                toRequest = subscription;
            }
        }

        // Complete bodyFuture BEFORE cancelling the Flow subscription so JDK 21's HTTP/2 Stream.cancelImpl
        // does not race ahead and fail the response with a retryable IOException("Stream N cancelled").
        if (overflow != null) {
            bodyFuture.completeExceptionally(overflow);
        } else if (truncated != null) {
            bodyFuture.complete(truncated);
        }
        if (toCancel != null) {
            toCancel.cancel();
        } else if (toRequest != null) {
            toRequest.request(1L);
        }
    }

    @Override
    public void onError(Throwable throwable) {
        synchronized (lock) {
            if (done) {
                return;
            }
            done = true;
        }
        bodyFuture.completeExceptionally(throwable);
    }

    @Override
    public void onComplete() {
        byte[] result;
        synchronized (lock) {
            if (done) {
                return;
            }
            done = true;
            result = buffer.toByteArray();
        }
        bodyFuture.complete(result);
    }

    @Override
    public CompletionStage<byte[]> getBody() {
        return bodyFuture;
    }

    public void abort(Throwable cause) {
        Flow.Subscription toCancel;
        synchronized (lock) {
            if (done) {
                return;
            }
            done = true;
            toCancel = subscription;
        }
        bodyFuture.completeExceptionally(cause);
        if (toCancel != null) {
            toCancel.cancel();
        }
    }

    private void copyBytes(ByteBuffer bb, int length) {
        if (bb.hasArray()) {
            buffer.write(bb.array(), bb.arrayOffset() + bb.position(), length);
            bb.position(bb.position() + length);
        } else {
            byte[] tmp = new byte[Math.min(length, 4096)];
            int left = length;
            while (left > 0) {
                int chunk = Math.min(left, tmp.length);
                bb.get(tmp, 0, chunk);
                buffer.write(tmp, 0, chunk);
                left -= chunk;
            }
        }
    }
}
