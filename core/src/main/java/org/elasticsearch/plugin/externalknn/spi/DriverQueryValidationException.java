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

/**
 * Signals a deterministic client query or provider configuration error (such as an unknown provider
 * name, mismatched driver option block, or unsupported query parameter for the selected backend).
 * <p>
 * Unlike transient network, timeout, or backend outage errors, {@code DriverQueryValidationException}
 * always fails fast with HTTP 400 and is never silently suppressed by {@code fallback_on_error}.
 */
public class DriverQueryValidationException extends IllegalArgumentException {
    public DriverQueryValidationException(String message) {
        super(message);
    }
}
