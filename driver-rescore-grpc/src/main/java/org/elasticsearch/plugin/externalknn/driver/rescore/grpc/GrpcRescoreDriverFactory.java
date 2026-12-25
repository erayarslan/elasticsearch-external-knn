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

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreDriver;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreDriverFactory;
import org.elasticsearch.plugin.externalknn.spi.DriverContext;

import java.util.List;

/**
 * {@link RescoreDriverFactory} for {@code type: "grpc"} shard-local external rescore providers.
 */
public final class GrpcRescoreDriverFactory implements RescoreDriverFactory {

    @Override
    public String type() {
        return GrpcRescoreDriver.TYPE;
    }

    @Override
    public List<Setting<?>> registerSettings() {
        return List.of(GrpcRescoreSettings.PROVIDER_CONNECTIONS_PER_ENDPOINT);
    }

    @Override
    public void validateProviderSettings(String providerName, Settings providerSettings) {
        GrpcRescoreSettings.parseAndValidateEndpoints(providerName, providerSettings);
    }

    @Override
    public void validateSecureSettings(String providerName, Settings secureSettings) {
        GrpcRescoreSettings.validateSecureSettings(providerName, secureSettings);
    }

    @Override
    public int selectorSlotsRequired(String providerName, Settings providerSettings) {
        return selectorSlotsRequired(providerName, providerSettings, providerSettings);
    }

    @Override
    public int selectorSlotsRequired(String providerName, Settings nodeSettings, Settings providerSettings) {
        List<GrpcRescoreSettings.GrpcEndpoint> endpoints = GrpcRescoreSettings.parseAndValidateEndpoints(providerName, providerSettings);
        var connsSetting = GrpcRescoreSettings.PROVIDER_CONNECTIONS_PER_ENDPOINT.getConcreteSettingForNamespace(providerName);
        int connsPerEp = connsSetting.exists(nodeSettings) ? connsSetting.get(nodeSettings) : connsSetting.get(providerSettings);
        long totalConns = (long) endpoints.size() * connsPerEp;
        return (int) Math.max(1L, Math.min(4L, totalConns));
    }

    @Override
    public RescoreDriver create(
        String providerName,
        Settings nodeSettings,
        Settings providerSettings,
        Settings secureSettings,
        DriverContext context
    ) {
        return new GrpcRescoreDriver(providerName, nodeSettings, providerSettings, secureSettings, context);
    }
}
