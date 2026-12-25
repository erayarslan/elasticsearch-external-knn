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

package org.elasticsearch.plugin.externalknn.rescore.engine;

import org.elasticsearch.common.settings.SecureSetting;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.http.HttpClientSupport;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;
import org.elasticsearch.plugin.externalknn.rescore.model.MissingScorePolicy;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreScoreNormalization;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreDriverFactory;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreDriverRegistry;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Isolated settings namespace for shard-local {@code external_rescore} providers
 * ({@code external_rescore.providers.<name>.*}), kept completely separate from {@code external_knn.*}.
 */
public final class ExternalRescoreSettings {

    public static final String PROVIDERS_PREFIX = "external_rescore.providers.";
    public static final int MAX_PROVIDERS = 32;
    public static final int MAX_ENDPOINTS = 256;

    private static final Set<String> RESTRICTED_GRPC_HEADERS = Set.of(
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
        "date",
        "grpc-timeout",
        "grpc-encoding",
        "grpc-accept-encoding",
        "grpc-status",
        "grpc-message",
        "x-es-index",
        "x-es-shard-id"
    );

    public static final Setting<String> DEFAULT_PROVIDER = new Setting<>("external_rescore.default_provider", "", value -> {
        if (value == null || value.isBlank()) {
            return "";
        }
        String trimmed = value.trim();
        QueryValidation.validateProviderName("external_rescore.default_provider", trimmed);
        return trimmed;
    }, Property.NodeScope, Property.Dynamic);

    public static final Setting<Boolean> FALLBACK_ON_ERROR = Setting.boolSetting(
        "external_rescore.fallback_on_error",
        true,
        Property.NodeScope,
        Property.Dynamic
    );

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

    public static final AffixSetting<List<String>> PROVIDER_ENDPOINTS = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "endpoints",
        key -> Setting.listSetting(key, List.of(), spec -> {
            validateGrpcEndpointUrl(key, spec);
            return spec.trim();
        }, list -> {
            if (list.size() > MAX_ENDPOINTS) {
                throw new IllegalArgumentException(key + " exceeds maximum size [" + MAX_ENDPOINTS + "]");
            }
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<String> PROVIDER_ID_FIELD = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "id_field",
        key -> new Setting<>(key, "", value -> {
            if (value == null || value.isBlank()) {
                return "";
            }
            String trimmed = value.trim();
            validateIdFieldName(key, trimmed);
            return trimmed;
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<TimeValue> PROVIDER_TIMEOUT = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "timeout",
        key -> Setting.timeSetting(
            key,
            TimeValue.timeValueMillis(100),
            TimeValue.timeValueMillis(1),
            TimeValue.timeValueSeconds(60),
            Property.NodeScope,
            Property.Dynamic
        )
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

    public static final AffixSetting<RescoreScoreNormalization> PROVIDER_SCORE_NORMALIZATION = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "score_normalization",
        key -> new Setting<>(
            key,
            RescoreScoreNormalization.COSINE_ES.getValue(),
            RescoreScoreNormalization::fromString,
            Property.NodeScope,
            Property.Dynamic
        )
    );

    public static final AffixSetting<MissingScorePolicy> PROVIDER_MISSING_SCORE_POLICY = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "missing_score_policy",
        key -> new Setting<>(
            key,
            MissingScorePolicy.ZERO.getValue(),
            MissingScorePolicy::fromString,
            Property.NodeScope,
            Property.Dynamic
        )
    );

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

    public static final AffixSetting<String> PROVIDER_AUTH_HEADER = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "auth_header",
        key -> new Setting<>(key, "authorization", value -> {
            if (value == null || value.isBlank()) {
                return "";
            }
            String normalized = value.trim().toLowerCase(Locale.ROOT);
            validateGrpcHeaderName(key, normalized);
            return normalized;
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<String> PROVIDER_AUTH_SCHEME = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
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

    private ExternalRescoreSettings() {}

    public static void validateIdFieldName(String settingName, String fieldName) {
        if (fieldName == null || fieldName.isBlank()) {
            throw new IllegalArgumentException("[" + settingName + "] must not be blank");
        }
        String trimmed = fieldName.trim();
        if ("_id".equals(trimmed)) {
            throw new IllegalArgumentException(
                "[" + settingName + "] does not support [_id]; use a mapped [long] field with [doc_values: true]"
            );
        }
        QueryValidation.validateIdentifier(settingName, trimmed);
    }

    public static void validateGrpcEndpointUrl(String settingName, String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException(settingName + " entry must not be blank");
        }
        String trimmed = raw.trim();
        final URI parsed;
        try {
            parsed = new URI(trimmed);
        } catch (URISyntaxException ex) {
            String safeUrl = HttpClientSupport.redactUrlForError(trimmed);
            if (trimmed.indexOf('@') >= 0) {
                throw new IllegalArgumentException("Invalid URL [" + safeUrl + "] in " + settingName + ": " + ex.getReason());
            }
            throw new IllegalArgumentException("Invalid URL [" + safeUrl + "] in " + settingName + ": " + ex.getReason(), ex);
        }
        if (parsed.getRawUserInfo() != null) {
            throw new IllegalArgumentException(settingName + " URL must not embed credentials; use api_key in keystore");
        }
        String safeUrl = HttpClientSupport.redactUrlForError(trimmed);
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
        String path = parsed.getRawPath();
        if (path != null && path.isEmpty() == false && "/".equals(path) == false) {
            throw new IllegalArgumentException(settingName + " gRPC URL [" + safeUrl + "] must not contain a path prefix");
        }
        if (parsed.getRawQuery() != null || parsed.getRawFragment() != null) {
            throw new IllegalArgumentException(settingName + " URL [" + safeUrl + "] must not contain query or fragment");
        }
    }

    public static void validateGrpcHeaderName(String settingName, String headerName) {
        if (headerName.length() > 128) {
            throw new IllegalArgumentException(settingName + " exceeds max length [128]");
        }
        for (int i = 0; i < headerName.length(); i++) {
            char c = headerName.charAt(i);
            boolean allowed = (c >= 'a' && c <= 'z')
                || (c >= '0' && c <= '9')
                || c == '-'
                || c == '_';
            if (allowed == false) {
                throw new IllegalArgumentException(settingName + " contains invalid HTTP/2 header character [" + c + "]");
            }
        }
        if (RESTRICTED_GRPC_HEADERS.contains(headerName)) {
            throw new IllegalArgumentException(settingName + " must not use restricted gRPC/HTTP2 header [" + headerName + "]");
        }
    }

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

    public static List<Setting<?>> getSettings(RescoreDriverRegistry registry) {
        List<Setting<?>> all = new ArrayList<>();
        all.add(DEFAULT_PROVIDER);
        all.add(FALLBACK_ON_ERROR);
        all.add(PROVIDER_TYPE);
        all.add(PROVIDER_ENDPOINTS);
        all.add(PROVIDER_ID_FIELD);
        all.add(PROVIDER_TIMEOUT);
        all.add(PROVIDER_CONNECT_TIMEOUT);
        all.add(PROVIDER_MAX_CONCURRENT_REQUESTS);
        all.add(PROVIDER_SCORE_NORMALIZATION);
        all.add(PROVIDER_MISSING_SCORE_POLICY);
        all.add(PROVIDER_FALLBACK_ON_ERROR);
        all.add(PROVIDER_AUTH_HEADER);
        all.add(PROVIDER_AUTH_SCHEME);
        all.add(PROVIDER_API_KEY);
        all.add(PROVIDER_TLS_CA_CERT);
        for (RescoreDriverFactory factory : registry.allFactories()) {
            all.addAll(factory.registerSettings());
        }
        return List.copyOf(all);
    }

    public static List<AffixSetting<?>> getDynamicProviderAffixSettings(RescoreDriverRegistry registry) {
        List<AffixSetting<?>> dynamic = new ArrayList<>();
        dynamic.add(PROVIDER_TYPE);
        dynamic.add(PROVIDER_ENDPOINTS);
        dynamic.add(PROVIDER_ID_FIELD);
        dynamic.add(PROVIDER_TIMEOUT);
        dynamic.add(PROVIDER_CONNECT_TIMEOUT);
        dynamic.add(PROVIDER_MAX_CONCURRENT_REQUESTS);
        dynamic.add(PROVIDER_SCORE_NORMALIZATION);
        dynamic.add(PROVIDER_MISSING_SCORE_POLICY);
        dynamic.add(PROVIDER_FALLBACK_ON_ERROR);
        dynamic.add(PROVIDER_AUTH_HEADER);
        dynamic.add(PROVIDER_AUTH_SCHEME);
        for (RescoreDriverFactory factory : registry.allFactories()) {
            dynamic.addAll(factory.dynamicAffixSettings());
        }
        return List.copyOf(dynamic);
    }

    public static List<AffixSetting<SecureString>> getSecureProviderAffixSettings(RescoreDriverRegistry registry) {
        List<AffixSetting<SecureString>> secure = new ArrayList<>();
        secure.add(PROVIDER_API_KEY);
        secure.add(PROVIDER_TLS_CA_CERT);
        for (RescoreDriverFactory factory : registry.allFactories()) {
            secure.addAll(factory.secureAffixSettings());
        }
        return List.copyOf(secure);
    }
}
