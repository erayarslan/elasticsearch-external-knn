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

package org.elasticsearch.plugin.externalknn.driver.rescore.grpc;

import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.http.HttpClientSupport;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreSettings;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * gRPC-specific provider settings and endpoint parsing for {@code external_rescore.providers.<name>.*}.
 */
public final class GrpcRescoreSettings {

    public static final AffixSetting<Integer> PROVIDER_CONNECTIONS_PER_ENDPOINT = Setting.affixKeySetting(
        ExternalRescoreSettings.PROVIDERS_PREFIX,
        "connections_per_endpoint",
        key -> Setting.intSetting(key, 2, 1, 16, Property.NodeScope)
    );

    public record GrpcEndpoint(String scheme, String host, int port, boolean tls, String authority) {
        public static GrpcEndpoint parse(String rawUrl) {
            ExternalRescoreSettings.validateGrpcEndpointUrl("endpoints", rawUrl);
            URI uri = URI.create(rawUrl.trim());
            String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
            boolean tls = "https".equals(scheme);
            String host = uri.getHost();
            int port = uri.getPort();
            if (port < 0) {
                port = tls ? 443 : 80;
            }
            String formattedHost = host.indexOf(':') >= 0 && host.startsWith("[") == false ? "[" + host + "]" : host;
            boolean defaultPort = (tls && port == 443) || (!tls && port == 80);
            String authority = defaultPort ? formattedHost : formattedHost + ":" + port;
            return new GrpcEndpoint(scheme, host, port, tls, authority);
        }
    }

    private GrpcRescoreSettings() {}

    public static List<GrpcEndpoint> parseAndValidateEndpoints(String providerName, Settings providerSettings) {
        List<String> raw = ExternalRescoreSettings.PROVIDER_ENDPOINTS.getConcreteSettingForNamespace(providerName).get(providerSettings);
        if (raw == null || raw.isEmpty()) {
            throw new IllegalArgumentException(
                "external_rescore gRPC provider ["
                    + providerName
                    + "] requires at least one remote endpoint in ["
                    + ExternalRescoreSettings.PROVIDERS_PREFIX
                    + providerName
                    + ".endpoints]"
            );
        }
        List<GrpcEndpoint> parsed = new ArrayList<>(raw.size());
        for (String url : raw) {
            parsed.add(GrpcEndpoint.parse(url));
        }
        return List.copyOf(parsed);
    }

    public static void validateApiKey(String providerName, String apiKey) {
        String keySetting = ExternalRescoreSettings.PROVIDERS_PREFIX + providerName + ".api_key";
        for (int i = 0; i < apiKey.length(); i++) {
            char c = apiKey.charAt(i);
            if (c < 0x20 || c > 0x7E) {
                throw new IllegalArgumentException(
                    "[" + keySetting + "] must contain printable ASCII characters only (no CR/LF/control/non-ASCII)"
                );
            }
        }
    }

    public static void validateSecureSettings(String providerName, Settings secureSettings) {
        if (secureSettings == null) {
            return;
        }
        try (
            SecureString secret = ExternalRescoreSettings.PROVIDER_API_KEY
                .getConcreteSettingForNamespace(providerName)
                .get(secureSettings)
        ) {
            if (secret != null && secret.length() > 0) {
                String trimmed = secret.toString().trim();
                if (trimmed.isEmpty() == false) {
                    validateApiKey(providerName, trimmed);
                }
            }
        }
        byte[] caPem = HttpClientSupport.extractOptionalPemBytes(
            secureSettings,
            ExternalRescoreSettings.PROVIDER_TLS_CA_CERT,
            providerName
        );
        if (caPem != null) {
            try {
                HttpClientSupport.buildSslContextFromPem(
                    caPem,
                    ExternalRescoreSettings.PROVIDERS_PREFIX + providerName + ".tls.ca_cert"
                );
            } finally {
                java.util.Arrays.fill(caPem, (byte) 0);
            }
        }
    }
}
