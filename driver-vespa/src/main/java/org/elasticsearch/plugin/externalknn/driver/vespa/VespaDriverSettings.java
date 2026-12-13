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

package org.elasticsearch.plugin.externalknn.driver.vespa;

import org.elasticsearch.common.settings.SecureSetting;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnSettings;
import org.elasticsearch.plugin.externalknn.model.ScoreNormalization;

import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Affix-scoped provider settings ({@code external_knn.providers.<name>.*}) for the self-hosted Vespa driver.
 */
public final class VespaDriverSettings {

    public static final int MAX_CONFIGURED_ENDPOINTS = 256;
    private static final String PREFIX = ExternalKnnSettings.PROVIDERS_PREFIX;
    private static final Set<String> RESTRICTED_HTTP_HEADERS = Set.of(
        "connection",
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
     * List of Vespa stateless container HTTP/HTTPS base URLs (e.g. {@code ["http://vespa-01:8080"]}).
     */
    public static final AffixSetting<List<String>> ENDPOINTS = Setting.affixKeySetting(
        PREFIX,
        "endpoints",
        key -> Setting.listSetting(key, List.of("http://127.0.0.1:8080"), spec -> {
            VespaEndpoint.parse(spec);
            return spec.trim();
        }, list -> {
            if (list.isEmpty()) {
                throw new IllegalArgumentException(key + " must contain at least one Vespa endpoint URL");
            }
            if (list.size() > MAX_CONFIGURED_ENDPOINTS) {
                throw new IllegalArgumentException(key + " exceeds maximum size [" + MAX_CONFIGURED_ENDPOINTS + "]");
            }
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<VespaHttpVersion> HTTP_VERSION = Setting.affixKeySetting(
        PREFIX,
        "http_version",
        key -> new Setting<>(
            key,
            VespaHttpVersion.HTTP_2.getValue(),
            VespaHttpVersion::fromString,
            Property.NodeScope,
            Property.Dynamic
        )
    );

    public static final AffixSetting<TimeValue> CONNECT_TIMEOUT = Setting.affixKeySetting(
        PREFIX,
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

    public static final AffixSetting<Integer> MAX_CONCURRENT_REQUESTS = Setting.affixKeySetting(
        PREFIX,
        "max_concurrent_requests",
        key -> Setting.intSetting(key, 256, 1, 4096, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<String> RANKING_PROFILE = Setting.affixKeySetting(
        PREFIX,
        "ranking_profile",
        key -> new Setting<>(key, "", value -> {
            if (value == null || value.isBlank()) {
                return "";
            }
            String trimmed = value.trim();
            VespaQueryOptions.validateVespaIdentifier(key, trimmed);
            return trimmed;
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<String> QUERY_TENSOR = Setting.affixKeySetting(
        PREFIX,
        "query_tensor",
        key -> new Setting<>(key, VespaQueryOptions.DEFAULT_QUERY_TENSOR, value -> {
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(key + " must not be blank");
            }
            String trimmed = value.trim();
            VespaQueryOptions.validateVespaIdentifier(key, trimmed);
            return trimmed;
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<String> SUMMARY = Setting.affixKeySetting(
        PREFIX,
        "summary",
        key -> new Setting<>(key, "", value -> {
            if (value == null || value.isBlank()) {
                return "";
            }
            String trimmed = value.trim();
            VespaQueryOptions.validateVespaIdentifier(key, trimmed);
            return trimmed;
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<Boolean> ALLOW_PARTIAL_COVERAGE = Setting.affixKeySetting(
        PREFIX,
        "allow_partial_coverage",
        key -> Setting.boolSetting(key, true, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<ScoreNormalization> SCORE_MODE = Setting.affixKeySetting(
        PREFIX,
        "score_mode",
        key -> new Setting<>(
            key,
            ScoreNormalization.CLAMP_ZERO.getValue(),
            ScoreNormalization::fromString,
            Property.NodeScope,
            Property.Dynamic
        )
    );

    public static final AffixSetting<VespaVectorEncoding> VECTOR_ENCODING = Setting.affixKeySetting(
        PREFIX,
        "vector_encoding",
        key -> new Setting<>(
            key,
            VespaVectorEncoding.ARRAY.getValue(),
            VespaVectorEncoding::fromString,
            Property.NodeScope,
            Property.Dynamic
        )
    );

    public static final AffixSetting<VespaTargetHitsMode> TARGET_HITS_MODE = Setting.affixKeySetting(
        PREFIX,
        "target_hits_mode",
        key -> new Setting<>(
            key,
            VespaTargetHitsMode.TARGET_HITS.getValue(),
            VespaTargetHitsMode::fromString,
            Property.NodeScope,
            Property.Dynamic
        )
    );

    /**
     * HTTP request header used when {@link #API_KEY} is set in the Elasticsearch keystore
     * (defaults to {@code Authorization}).
     */
    public static final AffixSetting<String> AUTH_HEADER = Setting.affixKeySetting(
        PREFIX,
        "auth_header",
        key -> new Setting<>(key, "Authorization", value -> {
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(key + " must not be blank");
            }
            String trimmed = value.trim();
            validateHttpHeaderName(key, trimmed);
            return trimmed;
        }, Property.NodeScope, Property.Dynamic)
    );

    /**
     * Optional scheme prefix prepended before {@link #API_KEY} (default {@code "Bearer"};
     * set to empty string {@code ""} for raw API-key headers such as {@code X-Api-Key}).
     */
    public static final AffixSetting<String> AUTH_SCHEME = Setting.affixKeySetting(
        PREFIX,
        "auth_scheme",
        key -> new Setting<>(key, "Bearer", value -> {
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

    /**
     * Optional Bearer token or API key stored securely in the Elasticsearch keystore.
     */
    public static final AffixSetting<SecureString> API_KEY = Setting.affixKeySetting(
        PREFIX,
        "api_key",
        key -> SecureSetting.secureString(key, null)
    );

    /**
     * Optional PEM-encoded X.509 CA certificate (or bundle) stored in the Elasticsearch keystore
     * for verifying self-hosted HTTPS Vespa containers without requiring filesystem entitlements.
     */
    public static final AffixSetting<SecureString> TLS_CA_CERT = Setting.affixKeySetting(
        PREFIX,
        "tls.ca_cert",
        key -> SecureSetting.secureString(key, null)
    );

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

    private VespaDriverSettings() {}

    public static List<Setting<?>> allSettings() {
        return List.of(
            ENDPOINTS,
            HTTP_VERSION,
            CONNECT_TIMEOUT,
            MAX_CONCURRENT_REQUESTS,
            RANKING_PROFILE,
            QUERY_TENSOR,
            SUMMARY,
            ALLOW_PARTIAL_COVERAGE,
            SCORE_MODE,
            VECTOR_ENCODING,
            TARGET_HITS_MODE,
            AUTH_HEADER,
            AUTH_SCHEME,
            API_KEY,
            TLS_CA_CERT
        );
    }

    public static List<AffixSetting<?>> dynamicAffixSettings() {
        return List.of(
            ENDPOINTS,
            HTTP_VERSION,
            CONNECT_TIMEOUT,
            MAX_CONCURRENT_REQUESTS,
            RANKING_PROFILE,
            QUERY_TENSOR,
            SUMMARY,
            ALLOW_PARTIAL_COVERAGE,
            SCORE_MODE,
            VECTOR_ENCODING,
            TARGET_HITS_MODE,
            AUTH_HEADER,
            AUTH_SCHEME
        );
    }
}
