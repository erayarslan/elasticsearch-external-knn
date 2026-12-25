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

import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnSettings;
import org.elasticsearch.plugin.externalknn.model.ScoreNormalization;

import java.util.List;

/**
 * Affix-scoped provider settings ({@code external_knn.providers.<name>.*}) for the self-hosted Vespa driver.
 * Shared HTTP transport settings ({@code endpoints}, {@code http_version}, {@code connect_timeout},
 * {@code max_concurrent_requests}, {@code auth_header}, {@code auth_scheme}, {@code api_key},
 * {@code tls.ca_cert}) are registered once by {@link ExternalKnnSettings}.
 */
public final class VespaDriverSettings {

    public static final int MAX_CONFIGURED_ENDPOINTS = ExternalKnnSettings.MAX_HTTP_ENDPOINTS;
    private static final String PREFIX = ExternalKnnSettings.PROVIDERS_PREFIX;
    private static final List<String> DEFAULT_ENDPOINTS = List.of("http://127.0.0.1:8080");

    // Shared HTTP transport setting aliases (registered centrally in ExternalKnnSettings)
    public static final AffixSetting<List<String>> ENDPOINTS = ExternalKnnSettings.PROVIDER_ENDPOINTS;
    public static final AffixSetting<String> HTTP_VERSION = ExternalKnnSettings.PROVIDER_HTTP_VERSION;
    public static final AffixSetting<TimeValue> CONNECT_TIMEOUT = ExternalKnnSettings.PROVIDER_CONNECT_TIMEOUT;
    public static final AffixSetting<Integer> MAX_CONCURRENT_REQUESTS = ExternalKnnSettings.PROVIDER_MAX_CONCURRENT_REQUESTS;
    public static final AffixSetting<String> AUTH_HEADER = ExternalKnnSettings.PROVIDER_AUTH_HEADER;
    public static final AffixSetting<String> AUTH_SCHEME = ExternalKnnSettings.PROVIDER_AUTH_SCHEME;
    public static final AffixSetting<SecureString> API_KEY = ExternalKnnSettings.PROVIDER_API_KEY;
    public static final AffixSetting<SecureString> TLS_CA_CERT = ExternalKnnSettings.PROVIDER_TLS_CA_CERT;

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
            VespaQueryOptions.validateVespaYqlIdentifier(key, trimmed, false);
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

    private VespaDriverSettings() {}

    public static List<String> resolveEndpoints(String providerName, Settings settings) {
        Setting<List<String>> concrete = ENDPOINTS.getConcreteSettingForNamespace(providerName);
        if (concrete.exists(settings) == false) {
            return DEFAULT_ENDPOINTS;
        }
        List<String> configured = concrete.get(settings);
        if (configured.isEmpty()) {
            throw new IllegalArgumentException("Provider [" + providerName + "]: vespa endpoints must not be empty");
        }
        return configured;
    }

    public static VespaHttpVersion resolveHttpVersion(String providerName, Settings settings) {
        return VespaHttpVersion.fromString(HTTP_VERSION.getConcreteSettingForNamespace(providerName).get(settings));
    }

    public static String resolveAuthHeader(String providerName, Settings settings) {
        String configured = AUTH_HEADER.getConcreteSettingForNamespace(providerName).get(settings);
        return configured.isEmpty() ? "Authorization" : configured;
    }

    public static String resolveAuthScheme(String providerName, Settings settings) {
        Setting<String> concrete = AUTH_SCHEME.getConcreteSettingForNamespace(providerName);
        return concrete.exists(settings) ? concrete.get(settings) : "Bearer";
    }

    /**
     * Returns Vespa-specific settings only (shared HTTP transport settings are registered once in {@link ExternalKnnSettings}).
     */
    public static List<Setting<?>> allSettings() {
        return List.of(
            RANKING_PROFILE,
            QUERY_TENSOR,
            SUMMARY,
            ALLOW_PARTIAL_COVERAGE,
            SCORE_MODE,
            VECTOR_ENCODING,
            TARGET_HITS_MODE
        );
    }

    public static List<AffixSetting<?>> dynamicAffixSettings() {
        return List.of(
            RANKING_PROFILE,
            QUERY_TENSOR,
            SUMMARY,
            ALLOW_PARTIAL_COVERAGE,
            SCORE_MODE,
            VECTOR_ENCODING,
            TARGET_HITS_MODE
        );
    }
}
