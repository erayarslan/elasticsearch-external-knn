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

import org.elasticsearch.plugin.externalknn.spi.BackendProtocolException;

/**
 * Thrown when Milvus returns an unexpected HTTP status, non-zero REST v2 error {@code code},
 * malformed JSON payload, or oversized response body.
 */
public final class MilvusProtocolException extends BackendProtocolException {

    private final int httpStatus;
    private final boolean retryable;

    public MilvusProtocolException(String message) {
        this(message, -1, false, null);
    }

    public MilvusProtocolException(String message, Throwable cause) {
        this(message, -1, false, cause);
    }

    public MilvusProtocolException(String message, int httpStatus, boolean retryable) {
        this(message, httpStatus, retryable, null);
    }

    public MilvusProtocolException(String message, int httpStatus, boolean retryable, Throwable cause) {
        super(message, cause);
        this.httpStatus = httpStatus;
        this.retryable = retryable;
    }

    public int httpStatus() {
        return httpStatus;
    }

    public boolean retryable() {
        return retryable;
    }
}
