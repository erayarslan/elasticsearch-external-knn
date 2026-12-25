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

package org.elasticsearch.plugin.externalknn.rescore.spi;

import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.spi.DriverContext;

import java.util.List;

/**
 * Factory for a named {@link RescoreDriver} backend type (e.g., {@code grpc}).
 */
public interface RescoreDriverFactory {

    String type();

    default List<Setting<?>> registerSettings() {
        return List.of();
    }

    default List<AffixSetting<?>> dynamicAffixSettings() {
        return List.of();
    }

    default List<AffixSetting<SecureString>> secureAffixSettings() {
        return List.of();
    }

    void validateProviderSettings(String providerName, Settings providerSettings);

    default void validateSecureSettings(String providerName, Settings secureSettings) {}

    /**
     * Number of dedicated NIO selector threads required by a provider with the given settings.
     * Used by {@code ExternalRescoreService} to enforce bounded selector-pool capacity at cluster
     * settings validation time (with 2x headroom for live reloads/hot-swaps).
     */
    default int selectorSlotsRequired(String providerName, Settings providerSettings) {
        return 0;
    }

    /**
     * Number of dedicated NIO selector threads required by a provider, with access to both static
     * {@code nodeSettings} (e.g. {@code NodeScope}-only tuning like {@code connections_per_endpoint})
     * and merged dynamic {@code providerSettings}.
     */
    default int selectorSlotsRequired(String providerName, Settings nodeSettings, Settings providerSettings) {
        return selectorSlotsRequired(providerName, providerSettings);
    }

    RescoreDriver create(
        String providerName,
        Settings nodeSettings,
        Settings providerSettings,
        Settings secureSettings,
        DriverContext context
    );
}
