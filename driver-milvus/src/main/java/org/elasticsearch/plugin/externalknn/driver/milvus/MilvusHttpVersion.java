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

import java.net.http.HttpClient;
import java.util.Locale;

/**
 * HTTP protocol version preference for the Milvus v2 REST driver.
 */
public enum MilvusHttpVersion {
    HTTP2("http2", HttpClient.Version.HTTP_2),
    HTTP1_1("http1_1", HttpClient.Version.HTTP_1_1);

    private final String value;
    private final HttpClient.Version jdkVersion;

    MilvusHttpVersion(String value, HttpClient.Version jdkVersion) {
        this.value = value;
        this.jdkVersion = jdkVersion;
    }

    public String getValue() {
        return value;
    }

    public HttpClient.Version toJdkVersion() {
        return jdkVersion;
    }

    public static MilvusHttpVersion fromString(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("Milvus http_version must not be blank (supported: http2, http1_1)");
        }
        return switch (raw.trim().toLowerCase(Locale.ROOT)) {
            case "http2", "h2", "2" -> HTTP2;
            case "http1_1", "http1.1", "http1", "1.1" -> HTTP1_1;
            default -> throw new IllegalArgumentException(
                "Unsupported Milvus http_version [" + raw + "] (supported: http2, http1_1)"
            );
        };
    }
}
