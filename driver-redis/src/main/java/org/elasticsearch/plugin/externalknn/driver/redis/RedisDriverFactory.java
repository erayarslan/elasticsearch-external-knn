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

package org.elasticsearch.plugin.externalknn.driver.redis;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnSettings;
import org.elasticsearch.plugin.externalknn.spi.DriverContext;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryOptions;
import org.elasticsearch.plugin.externalknn.spi.KnnDriver;
import org.elasticsearch.plugin.externalknn.spi.KnnDriverFactory;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.List;

/**
 * {@link KnnDriverFactory} for Redis / RediSearch providers ({@code type: "redis"}).
 */
public final class RedisDriverFactory implements KnnDriverFactory {

    @Override
    public String type() {
        return RedisQueryOptions.DRIVER_TYPE;
    }

    @Override
    public List<Setting<?>> registerSettings() {
        return RedisDriverSettings.allSettings();
    }

    @Override
    public List<AffixSetting<?>> dynamicAffixSettings() {
        return RedisDriverSettings.dynamicAffixSettings();
    }

    @Override
    public List<AffixSetting<SecureString>> secureAffixSettings() {
        return List.of(
            RedisDriverSettings.USERNAME,
            RedisDriverSettings.PASSWORD,
            RedisDriverSettings.SENTINEL_USERNAME,
            RedisDriverSettings.SENTINEL_PASSWORD
        );
    }

    @Override
    public void validateProviderSettings(String providerName, Settings providerSettings) {
        List<String> httpEndpoints = ExternalKnnSettings.PROVIDER_ENDPOINTS
            .getConcreteSettingForNamespace(providerName)
            .get(providerSettings);
        if (httpEndpoints != null && httpEndpoints.isEmpty() == false) {
            throw new IllegalArgumentException(
                "Provider ["
                    + providerName
                    + "] (type=redis) does not support [endpoints]; configure [external_knn.providers."
                    + providerName
                    + ".nodes] instead"
            );
        }
        if (ExternalKnnSettings.PROVIDER_ALLOW_PARTIAL_RESULTS.getConcreteSettingForNamespace(providerName).exists(providerSettings)) {
            throw new IllegalArgumentException(
                "Provider ["
                    + providerName
                    + "] (type=redis) does not support [allow_partial_results]; configure [external_knn.providers."
                    + providerName
                    + ".cluster.allow_partial_results] instead"
            );
        }
        if (ExternalKnnSettings.PROVIDER_SCATTER_GATHER.getConcreteSettingForNamespace(providerName).exists(providerSettings)) {
            throw new IllegalArgumentException(
                "Provider ["
                    + providerName
                    + "] (type=redis) does not support [scatter_gather]; use [cluster.enabled], [sentinel.enabled], or [execution_mode] instead"
            );
        }
        rejectUnsupportedSharedSetting(providerName, providerSettings, ExternalKnnSettings.PROVIDER_HTTP_VERSION, "http_version");
        rejectUnsupportedSharedSetting(
            providerName,
            providerSettings,
            ExternalKnnSettings.PROVIDER_CONNECT_TIMEOUT,
            "connect_timeout (use connection_timeout)"
        );
        rejectUnsupportedSharedSetting(
            providerName,
            providerSettings,
            ExternalKnnSettings.PROVIDER_MAX_CONCURRENT_REQUESTS,
            "max_concurrent_requests (use max_in_flight_per_connection)"
        );
        rejectUnsupportedSharedSetting(
            providerName,
            providerSettings,
            ExternalKnnSettings.PROVIDER_AUTH_HEADER,
            "auth_header (use username/password)"
        );
        rejectUnsupportedSharedSetting(
            providerName,
            providerSettings,
            ExternalKnnSettings.PROVIDER_AUTH_SCHEME,
            "auth_scheme (use username/password)"
        );
        boolean clusterEnabled = RedisDriverSettings.CLUSTER_ENABLED.getConcreteSettingForNamespace(providerName).get(providerSettings);
        boolean sentinelEnabled = RedisDriverSettings.SENTINEL_ENABLED.getConcreteSettingForNamespace(providerName).get(providerSettings);
        if (clusterEnabled && sentinelEnabled) {
            throw new IllegalArgumentException(
                "Provider [" + providerName + "]: cluster.enabled and sentinel.enabled cannot both be true"
            );
        }
    }

    private static void rejectUnsupportedSharedSetting(
        String providerName,
        Settings providerSettings,
        Setting.AffixSetting<?> affix,
        String label
    ) {
        if (affix.getConcreteSettingForNamespace(providerName).exists(providerSettings)) {
            throw new IllegalArgumentException(
                "Provider [" + providerName + "] (type=redis) uses RESP2 TCP and does not support [" + label + "]"
            );
        }
    }

    @Override
    public void validateSecureSettings(String providerName, Settings secureSettings) {
        try (
            SecureString tlsCaCert = ExternalKnnSettings.PROVIDER_TLS_CA_CERT
                .getConcreteSettingForNamespace(providerName)
                .get(secureSettings);
            SecureString apiKey = ExternalKnnSettings.PROVIDER_API_KEY
                .getConcreteSettingForNamespace(providerName)
                .get(secureSettings)
        ) {
            if (tlsCaCert != null && tlsCaCert.length() > 0) {
                throw new IllegalArgumentException(
                    "Provider ["
                        + providerName
                        + "] (type=redis) uses plaintext RESP2 TCP and does not support [tls.ca_cert]; "
                        + "remove tls.ca_cert or front Redis with a TLS proxy/tunnel"
                );
            }
            if (apiKey != null && apiKey.length() > 0) {
                throw new IllegalArgumentException(
                    "Provider ["
                        + providerName
                        + "] (type=redis) does not support [api_key]; configure [password] (and optional [username]) instead"
                );
            }
        }
        try (
            SecureString username = RedisDriverSettings.USERNAME.getConcreteSettingForNamespace(providerName).get(secureSettings);
            SecureString password = RedisDriverSettings.PASSWORD.getConcreteSettingForNamespace(providerName).get(secureSettings);
            SecureString sentinelUsername = RedisDriverSettings.SENTINEL_USERNAME.getConcreteSettingForNamespace(providerName)
                .get(secureSettings);
            SecureString sentinelPassword = RedisDriverSettings.SENTINEL_PASSWORD.getConcreteSettingForNamespace(providerName)
                .get(secureSettings)
        ) {
            AsyncRedisKnnClient.validateCredentials(username, password, sentinelUsername, sentinelPassword);
        }
    }

    @Override
    public KnnDriver create(
        String providerName,
        Settings nodeSettings,
        Settings dynamicSettings,
        Settings secureSettings,
        DriverContext context
    ) {
        return new RedisKnnDriver(providerName, nodeSettings, dynamicSettings, secureSettings, context);
    }

    @Override
    public DriverQueryOptions parseQueryOptions(XContentParser parser) throws IOException {
        return RedisQueryOptions.fromXContent(parser);
    }

    @Override
    public DriverQueryOptions readQueryOptions(StreamInput in) throws IOException {
        return RedisQueryOptions.readFrom(in);
    }
}
