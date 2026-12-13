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

package org.elasticsearch.plugin.externalknn.driver.qdrant;

import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnSettings;

import java.util.List;

/**
 * Affix-scoped provider settings ({@code external_knn.providers.<name>.*}) for the Qdrant driver.
 * Shared HTTP transport settings ({@code endpoints}, {@code http_version}, {@code connect_timeout},
 * {@code max_concurrent_requests}, {@code auth_header}, {@code auth_scheme}, {@code api_key},
 * {@code tls.ca_cert}) are registered once by {@link ExternalKnnSettings}.
 */
public final class QdrantDriverSettings {

    public static final int MAX_CONFIGURED_ENDPOINTS = ExternalKnnSettings.MAX_HTTP_ENDPOINTS;
    private static final String PREFIX = ExternalKnnSettings.PROVIDERS_PREFIX;
    private static final List<String> DEFAULT_ENDPOINTS = List.of("http://127.0.0.1:6333");

    // Shared HTTP transport setting aliases (registered centrally in ExternalKnnSettings)
    public static final AffixSetting<List<String>> ENDPOINTS = ExternalKnnSettings.PROVIDER_ENDPOINTS;
    public static final AffixSetting<String> HTTP_VERSION = ExternalKnnSettings.PROVIDER_HTTP_VERSION;
    public static final AffixSetting<TimeValue> CONNECT_TIMEOUT = ExternalKnnSettings.PROVIDER_CONNECT_TIMEOUT;
    public static final AffixSetting<Integer> MAX_CONCURRENT_REQUESTS = ExternalKnnSettings.PROVIDER_MAX_CONCURRENT_REQUESTS;
    public static final AffixSetting<String> AUTH_HEADER = ExternalKnnSettings.PROVIDER_AUTH_HEADER;
    public static final AffixSetting<String> AUTH_SCHEME = ExternalKnnSettings.PROVIDER_AUTH_SCHEME;
    public static final AffixSetting<SecureString> API_KEY = ExternalKnnSettings.PROVIDER_API_KEY;
    public static final AffixSetting<SecureString> TLS_CA_CERT = ExternalKnnSettings.PROVIDER_TLS_CA_CERT;
    public static final AffixSetting<Boolean> SCATTER_GATHER = ExternalKnnSettings.PROVIDER_SCATTER_GATHER;
    public static final AffixSetting<Boolean> ALLOW_PARTIAL_RESULTS = ExternalKnnSettings.PROVIDER_ALLOW_PARTIAL_RESULTS;

    public static final AffixSetting<Integer> HNSW_EF = Setting.affixKeySetting(
        PREFIX,
        "hnsw_ef",
        key -> Setting.intSetting(key, 0, 0, QdrantQueryOptions.MAX_HNSW_EF, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<Boolean> EXACT = Setting.affixKeySetting(
        PREFIX,
        "exact",
        key -> Setting.boolSetting(key, false, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<Boolean> INDEXED_ONLY = Setting.affixKeySetting(
        PREFIX,
        "indexed_only",
        key -> Setting.boolSetting(key, false, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<Boolean> ID_FROM_POINT_ID = Setting.affixKeySetting(
        PREFIX,
        "id_from_point_id",
        key -> Setting.boolSetting(key, true, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<String> CONSISTENCY = Setting.affixKeySetting(
        PREFIX,
        "consistency",
        key -> new Setting<>(key, "", value -> {
            String normalized = QdrantQueryOptions.normalizeOptionalConsistency(key, value);
            return normalized != null ? normalized : "";
        }, Property.NodeScope, Property.Dynamic)
    );

    private QdrantDriverSettings() {}

    public static List<String> resolveEndpoints(String providerName, Settings settings) {
        Setting<List<String>> concrete = ENDPOINTS.getConcreteSettingForNamespace(providerName);
        if (concrete.exists(settings) == false) {
            return DEFAULT_ENDPOINTS;
        }
        List<String> configured = concrete.get(settings);
        if (configured.isEmpty()) {
            throw new IllegalArgumentException("Provider [" + providerName + "]: qdrant endpoints must not be empty");
        }
        return configured;
    }

    public static QdrantHttpVersion resolveHttpVersion(String providerName, Settings settings) {
        return QdrantHttpVersion.fromString(HTTP_VERSION.getConcreteSettingForNamespace(providerName).get(settings));
    }

    public static String resolveAuthHeader(String providerName, Settings settings) {
        String configured = AUTH_HEADER.getConcreteSettingForNamespace(providerName).get(settings);
        return configured.isEmpty() ? "api-key" : configured;
    }

    public static String resolveAuthScheme(String providerName, Settings settings) {
        return AUTH_SCHEME.getConcreteSettingForNamespace(providerName).get(settings);
    }

    public static List<Setting<?>> allSettings() {
        return List.of(
            HNSW_EF,
            EXACT,
            INDEXED_ONLY,
            ID_FROM_POINT_ID,
            CONSISTENCY
        );
    }

    public static List<AffixSetting<?>> dynamicAffixSettings() {
        return List.of(
            HNSW_EF,
            EXACT,
            INDEXED_ONLY,
            ID_FROM_POINT_ID,
            CONSISTENCY
        );
    }
}
