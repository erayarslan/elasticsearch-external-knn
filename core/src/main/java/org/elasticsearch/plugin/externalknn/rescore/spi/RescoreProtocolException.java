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

package org.elasticsearch.plugin.externalknn.rescore.spi;

/**
 * Thrown when an external rescore backend returns a malformed wire frame, invariant violation,
 * or non-OK gRPC/transport status.
 */
public class RescoreProtocolException extends RuntimeException {

    private final int grpcStatus;
    private final boolean retryable;

    public RescoreProtocolException(String message) {
        this(message, -1, false, null);
    }

    public RescoreProtocolException(String message, Throwable cause) {
        this(message, -1, false, cause);
    }

    public RescoreProtocolException(String message, int grpcStatus, boolean retryable) {
        this(message, grpcStatus, retryable, null);
    }

    public RescoreProtocolException(String message, int grpcStatus, boolean retryable, Throwable cause) {
        super(message, cause);
        this.grpcStatus = grpcStatus;
        this.retryable = retryable;
    }

    public int grpcStatus() {
        return grpcStatus;
    }

    public boolean isRetryable() {
        return retryable;
    }
}
