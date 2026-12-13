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

package org.elasticsearch.plugin.externalknn.spi;

import java.io.IOException;

/**
 * Thrown by a backend driver when the external server returns a protocol-level or server-side
 * execution error (for example, a RESP2 error reply or an HTTP/JSON Vespa search error).
 */
public class BackendProtocolException extends IOException {

    public BackendProtocolException(String message) {
        super(message);
    }

    public BackendProtocolException(String message, Throwable cause) {
        super(message, cause);
    }
}
