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

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.spi.DriverContext;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryOptions;
import org.elasticsearch.plugin.externalknn.spi.KnnDriver;
import org.elasticsearch.plugin.externalknn.spi.KnnDriverFactory;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.List;

/**
 * {@link KnnDriverFactory} for Milvus providers ({@code type: "milvus"}).
 */
public final class MilvusDriverFactory implements KnnDriverFactory {

    @Override
    public String type() {
        return MilvusQueryOptions.DRIVER_TYPE;
    }

    @Override
    public List<Setting<?>> registerSettings() {
        return MilvusDriverSettings.allSettings();
    }

    @Override
    public List<AffixSetting<?>> dynamicAffixSettings() {
        return MilvusDriverSettings.dynamicAffixSettings();
    }

    @Override
    public void validateProviderSettings(String providerName, Settings providerSettings) {
        List<String> endpoints = MilvusDriverSettings.resolveEndpoints(providerName, providerSettings);
        List<MilvusEndpoint> parsed = MilvusEndpoint.parseList(endpoints);
        boolean scatterGather = MilvusDriverSettings.SCATTER_GATHER.getConcreteSettingForNamespace(providerName).get(providerSettings);
        int maxConcurrent = MilvusDriverSettings.MAX_CONCURRENT_REQUESTS.getConcreteSettingForNamespace(providerName)
            .get(providerSettings);
        if (scatterGather && parsed.size() > maxConcurrent) {
            throw new IllegalArgumentException(
                "Milvus provider ["
                    + providerName
                    + "] max_concurrent_requests ["
                    + maxConcurrent
                    + "] must be >= endpoint count ["
                    + parsed.size()
                    + "] when scatter_gather is enabled"
            );
        }
    }

    @Override
    public void validateSecureSettings(String providerName, Settings secureSettings) {
        try (
            SecureString apiKey = MilvusDriverSettings.API_KEY.getConcreteSettingForNamespace(providerName).get(secureSettings);
            SecureString caCert = MilvusDriverSettings.TLS_CA_CERT.getConcreteSettingForNamespace(providerName).get(secureSettings)
        ) {
            AsyncMilvusClient.validateCredentials(apiKey, caCert);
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
        return new MilvusKnnDriver(providerName, dynamicSettings, secureSettings, context);
    }

    @Override
    public DriverQueryOptions parseQueryOptions(XContentParser parser) throws IOException {
        return MilvusQueryOptions.fromXContent(parser);
    }

    @Override
    public DriverQueryOptions readQueryOptions(StreamInput in) throws IOException {
        return MilvusQueryOptions.readFrom(in);
    }
}
