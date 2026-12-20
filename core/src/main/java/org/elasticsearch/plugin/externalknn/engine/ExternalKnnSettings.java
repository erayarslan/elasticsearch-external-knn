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

package org.elasticsearch.plugin.externalknn.engine;

import org.elasticsearch.common.settings.SecureSetting;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.model.ExecutionMode;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;
import org.elasticsearch.plugin.externalknn.spi.DriverRegistry;
import org.elasticsearch.plugin.externalknn.spi.KnnDriverFactory;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Node and dynamic cluster settings for {@code external_knn}, supporting multiple named providers
 * under {@code external_knn.providers.<name>.*}.
 */
public final class ExternalKnnSettings {

    public static final String PROVIDERS_PREFIX = "external_knn.providers.";
    public static final int MAX_PROVIDERS = 32;
    public static final int MAX_HTTP_ENDPOINTS = 256;
    private static final Set<String> RESTRICTED_HTTP_HEADERS = Set.of(
        "connection",
        "keep-alive",
        "proxy-connection",
        "te",
        "content-length",
        "expect",
        "host",
        "upgrade",
        "content-type",
        "accept",
        "transfer-encoding",
        "date"
    );

    /**
     * Optional default provider name used when an {@code external_knn} query omits {@code provider}.
     * When blank and exactly one provider is configured, that sole provider is automatically selected.
     */
    public static final Setting<String> DEFAULT_PROVIDER = new Setting<>("external_knn.default_provider", "", value -> {
        if (value == null || value.isBlank()) {
            return "";
        }
        String trimmed = value.trim();
        QueryValidation.validateProviderName("external_knn.default_provider", trimmed);
        return trimmed;
    }, Property.NodeScope, Property.Dynamic);

    /**
     * Global default execution placement mode ({@code coordinator} or {@code shard}).
     * Can be overridden per provider ({@code external_knn.providers.<name>.execution_mode}) or per query.
     */
    public static final Setting<ExecutionMode> EXECUTION_MODE = new Setting<>(
        "external_knn.execution_mode",
        ExecutionMode.COORDINATOR.getValue(),
        ExecutionMode::fromString,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Global default error fallback policy. A backend outage degrades the clause to {@code match_none}
     * by default. Disabling fallback fails the coordinator request or the affected shard. Elasticsearch's
     * {@code allow_partial_search_results} controls whether a shard failure fails the whole request.
     * Can be overridden per provider or per query.
     */
    public static final Setting<Boolean> FALLBACK_ON_ERROR = Setting.boolSetting(
        "external_knn.fallback_on_error",
        true,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Maximum threads for the shared {@code external_knn} scaling executor pool across all providers.
     */
    public static final Setting<Integer> MAX_WORKER_THREADS = Setting.intSetting(
        "external_knn.max_worker_threads",
        64,
        4,
        1025,
        Property.NodeScope
    );

    // --- Common provider-scoped affix settings (external_knn.providers.<name>.*) ---

    /**
     * Backend driver type for provider {@code <name>} (e.g. {@code redis}, {@code vespa}).
     */
    public static final AffixSetting<String> PROVIDER_TYPE = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "type",
        key -> new Setting<>(key, "", value -> {
            if (value == null || value.isBlank()) {
                return "";
            }
            String normalized = value.trim().toLowerCase(Locale.ROOT);
            QueryValidation.validateProviderName(key, normalized);
            return normalized;
        }, Property.NodeScope, Property.Dynamic)
    );

    /**
     * Per-request backend timeout for provider {@code <name>}.
     */
    public static final AffixSetting<TimeValue> PROVIDER_TIMEOUT = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "timeout",
        key -> Setting.timeSetting(
            key,
            TimeValue.timeValueMillis(50),
            TimeValue.timeValueMillis(1),
            TimeValue.timeValueSeconds(60),
            Property.NodeScope,
            Property.Dynamic
        )
    );

    /**
     * Optional per-provider override for {@link #FALLBACK_ON_ERROR} ({@code ""}, {@code "true"}, or {@code "false"}).
     */
    public static final AffixSetting<String> PROVIDER_FALLBACK_ON_ERROR = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "fallback_on_error",
        key -> new Setting<>(key, "", value -> {
            if (value == null || value.isBlank()) {
                return "";
            }
            String normalized = value.trim().toLowerCase(Locale.ROOT);
            if ("true".equals(normalized) == false && "false".equals(normalized) == false) {
                throw new IllegalArgumentException(key + " must be [true], [false], or empty");
            }
            return normalized;
        }, Property.NodeScope, Property.Dynamic)
    );

    /**
     * Optional per-provider override for {@link #EXECUTION_MODE} ({@code ""}, {@code "coordinator"}, or {@code "shard"}).
     */
    public static final AffixSetting<String> PROVIDER_EXECUTION_MODE = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "execution_mode",
        key -> new Setting<>(key, "", value -> {
            if (value == null || value.isBlank()) {
                return "";
            }
            return ExecutionMode.fromString(value).getValue();
        }, Property.NodeScope, Property.Dynamic)
    );

    // --- Shared HTTP/HTTPS transport settings (reused by Vespa, Qdrant, and future HTTP drivers) ---

    public static final AffixSetting<List<String>> PROVIDER_ENDPOINTS = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "endpoints",
        key -> Setting.listSetting(key, List.of(), spec -> {
            validateHttpEndpointUrl(key, spec);
            return spec.trim();
        }, list -> {
            if (list.size() > MAX_HTTP_ENDPOINTS) {
                throw new IllegalArgumentException(key + " exceeds maximum size [" + MAX_HTTP_ENDPOINTS + "]");
            }
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<String> PROVIDER_HTTP_VERSION = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "http_version",
        key -> new Setting<>(key, "http2", value -> {
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(key + " must not be blank (supported: http2, http1_1)");
            }
            return switch (value.trim().toLowerCase(Locale.ROOT)) {
                case "http2", "h2", "2" -> "http2";
                case "http1_1", "http1.1", "http1", "1.1" -> "http1_1";
                default -> throw new IllegalArgumentException(
                    "Unsupported " + key + " [" + value + "] (supported: http2, http1_1)"
                );
            };
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<TimeValue> PROVIDER_CONNECT_TIMEOUT = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "connect_timeout",
        key -> Setting.timeSetting(
            key,
            TimeValue.timeValueSeconds(2),
            TimeValue.timeValueMillis(100),
            TimeValue.timeValueSeconds(60),
            Property.NodeScope,
            Property.Dynamic
        )
    );

    public static final AffixSetting<Integer> PROVIDER_MAX_CONCURRENT_REQUESTS = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "max_concurrent_requests",
        key -> Setting.intSetting(key, 256, 1, 4096, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<String> PROVIDER_AUTH_HEADER = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "auth_header",
        key -> new Setting<>(key, "", value -> {
            if (value == null || value.isBlank()) {
                return "";
            }
            String trimmed = value.trim();
            validateHttpHeaderName(key, trimmed);
            return trimmed;
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<String> PROVIDER_AUTH_SCHEME = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "auth_scheme",
        key -> new Setting<>(key, "", value -> {
            if (value == null || value.isBlank()) {
                return "";
            }
            String trimmed = value.trim();
            for (int i = 0; i < trimmed.length(); i++) {
                char c = trimmed.charAt(i);
                if (c <= 0x20 || c >= 0x7f) {
                    throw new IllegalArgumentException(key + " must not contain whitespace or non-ASCII/control characters");
                }
            }
            return trimmed;
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<SecureString> PROVIDER_API_KEY = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "api_key",
        key -> SecureSetting.secureString(key, null)
    );

    public static final AffixSetting<SecureString> PROVIDER_TLS_CA_CERT = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "tls.ca_cert",
        key -> SecureSetting.secureString(key, null)
    );

    public static final AffixSetting<Boolean> PROVIDER_SCATTER_GATHER = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "scatter_gather",
        key -> Setting.boolSetting(key, false, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<Boolean> PROVIDER_ALLOW_PARTIAL_RESULTS = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "allow_partial_results",
        key -> Setting.boolSetting(key, true, Property.NodeScope, Property.Dynamic)
    );

    private static void validateHttpEndpointUrl(String settingName, String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException(settingName + " entry must not be blank");
        }
        String trimmed = raw.trim();
        final URI parsed;
        try {
            parsed = new URI(trimmed);
        } catch (URISyntaxException ex) {
            String safeUrl = redactUrlForError(trimmed);
            if (trimmed.indexOf('@') >= 0) {
                throw new IllegalArgumentException("Invalid URL [" + safeUrl + "] in " + settingName + ": " + ex.getReason());
            }
            throw new IllegalArgumentException("Invalid URL [" + safeUrl + "] in " + settingName + ": " + ex.getReason(), ex);
        }
        if (parsed.getRawUserInfo() != null) {
            throw new IllegalArgumentException(settingName + " URL must not embed credentials; use api_key in keystore");
        }
        String safeUrl = redactUrlForError(trimmed);
        String scheme = parsed.getScheme();
        if (scheme == null || ("http".equalsIgnoreCase(scheme) == false && "https".equalsIgnoreCase(scheme) == false)) {
            throw new IllegalArgumentException(settingName + " URL [" + safeUrl + "] must use http:// or https://");
        }
        if (parsed.getHost() == null || parsed.getHost().isBlank()) {
            throw new IllegalArgumentException(settingName + " URL [" + safeUrl + "] is missing host");
        }
        int port = parsed.getPort();
        if (port == 0 || port > 65535 || port < -1) {
            throw new IllegalArgumentException("Invalid port [" + port + "] in " + settingName + " URL [" + safeUrl + "]");
        }
        if (parsed.getRawQuery() != null || parsed.getRawFragment() != null) {
            throw new IllegalArgumentException(settingName + " URL [" + safeUrl + "] must not contain query or fragment");
        }
    }

    private static String redactUrlForError(String url) {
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

    private static void validateHttpHeaderName(String settingName, String headerName) {
        if (headerName.length() > 128) {
            throw new IllegalArgumentException(settingName + " exceeds max length [128]");
        }
        for (int i = 0; i < headerName.length(); i++) {
            char c = headerName.charAt(i);
            boolean allowed = (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9')
                || c == '-'
                || c == '_';
            if (allowed == false) {
                throw new IllegalArgumentException(settingName + " contains invalid HTTP header character [" + c + "]");
            }
        }
        if (RESTRICTED_HTTP_HEADERS.contains(headerName.toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException(settingName + " must not use restricted HTTP header [" + headerName + "]");
        }
    }

    private ExternalKnnSettings() {}

    @Nullable
    public static Boolean parseOptionalBoolean(@Nullable String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String normalized = raw.trim().toLowerCase(Locale.ROOT);
        if ("true".equals(normalized)) {
            return Boolean.TRUE;
        }
        if ("false".equals(normalized)) {
            return Boolean.FALSE;
        }
        throw new IllegalArgumentException("Invalid boolean override [" + raw + "]");
    }

    @Nullable
    public static ExecutionMode parseOptionalExecutionMode(@Nullable String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        return ExecutionMode.fromString(raw);
    }

    public static List<Setting<?>> getSettings(DriverRegistry registry) {
        List<Setting<?>> all = new ArrayList<>();
        all.add(DEFAULT_PROVIDER);
        all.add(EXECUTION_MODE);
        all.add(FALLBACK_ON_ERROR);
        all.add(MAX_WORKER_THREADS);
        all.add(PROVIDER_TYPE);
        all.add(PROVIDER_TIMEOUT);
        all.add(PROVIDER_FALLBACK_ON_ERROR);
        all.add(PROVIDER_EXECUTION_MODE);
        all.add(PROVIDER_ENDPOINTS);
        all.add(PROVIDER_HTTP_VERSION);
        all.add(PROVIDER_CONNECT_TIMEOUT);
        all.add(PROVIDER_MAX_CONCURRENT_REQUESTS);
        all.add(PROVIDER_AUTH_HEADER);
        all.add(PROVIDER_AUTH_SCHEME);
        all.add(PROVIDER_API_KEY);
        all.add(PROVIDER_TLS_CA_CERT);
        all.add(PROVIDER_SCATTER_GATHER);
        all.add(PROVIDER_ALLOW_PARTIAL_RESULTS);
        for (KnnDriverFactory factory : registry.allFactories()) {
            all.addAll(factory.registerSettings());
        }
        return List.copyOf(all);
    }

    public static List<AffixSetting<?>> getDynamicProviderAffixSettings(DriverRegistry registry) {
        List<AffixSetting<?>> dynamic = new ArrayList<>();
        dynamic.add(PROVIDER_TYPE);
        dynamic.add(PROVIDER_TIMEOUT);
        dynamic.add(PROVIDER_FALLBACK_ON_ERROR);
        dynamic.add(PROVIDER_EXECUTION_MODE);
        dynamic.add(PROVIDER_ENDPOINTS);
        dynamic.add(PROVIDER_HTTP_VERSION);
        dynamic.add(PROVIDER_CONNECT_TIMEOUT);
        dynamic.add(PROVIDER_MAX_CONCURRENT_REQUESTS);
        dynamic.add(PROVIDER_AUTH_HEADER);
        dynamic.add(PROVIDER_AUTH_SCHEME);
        dynamic.add(PROVIDER_SCATTER_GATHER);
        dynamic.add(PROVIDER_ALLOW_PARTIAL_RESULTS);
        for (KnnDriverFactory factory : registry.allFactories()) {
            dynamic.addAll(factory.dynamicAffixSettings());
        }
        return List.copyOf(dynamic);
    }

    public static List<AffixSetting<SecureString>> getSecureProviderAffixSettings(DriverRegistry registry) {
        List<AffixSetting<SecureString>> secure = new ArrayList<>();
        secure.add(PROVIDER_API_KEY);
        secure.add(PROVIDER_TLS_CA_CERT);
        for (KnnDriverFactory factory : registry.allFactories()) {
            secure.addAll(factory.secureAffixSettings());
        }
        return List.copyOf(secure);
    }
}
