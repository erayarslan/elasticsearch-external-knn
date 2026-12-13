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

package org.elasticsearch.plugin.externalknn.spi;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.List;

/**
 * Service Provider Interface (SPI) implemented by each external KNN backend module
 * (for example, {@code driver-redis} and {@code driver-vespa}).
 */
public interface KnnDriverFactory {

    /**
     * Unique lowercase driver type identifier (e.g. {@code "redis"}, {@code "vespa"}).
     */
    String type();

    /**
     * Top-level XContent object field name under {@code external_knn} for driver-specific query options.
     */
    default String queryOptionFieldName() {
        return type();
    }

    /**
     * All node/dynamic/secure {@link Setting.AffixSetting} definitions registered by this driver
     * under {@code external_knn.providers.<name>.*}.
     */
    List<Setting<?>> registerSettings();

    /**
     * Subset of {@link #registerSettings()} that are dynamic affix settings watched via
     * {@code ClusterSettings}.
     */
    List<Setting.AffixSetting<?>> dynamicAffixSettings();

    /**
     * Subset of {@link #registerSettings()} that are keystore {@link SecureString} affix settings
     * snapshotted by {@code ExternalKnnService} before Elasticsearch closes its {@code KeyStoreWrapper}.
     */
    default List<Setting.AffixSetting<SecureString>> secureAffixSettings() {
        return List.of();
    }

    /**
     * Validates cross-setting invariants for a provider namespace before startup or dynamic update.
     */
    void validateProviderSettings(String providerName, Settings providerSettings);

    /**
     * Validates keystore/secure settings for a provider namespace before dynamic creation or
     * live credential reload so malformed secrets/certificates fail fast without poisoning state.
     */
    default void validateSecureSettings(String providerName, Settings secureSettings) {}

    /**
     * Instantiates a live {@link KnnDriver} for the named provider.
     */
    KnnDriver create(
        String providerName,
        Settings nodeSettings,
        Settings dynamicSettings,
        Settings secureSettings,
        DriverContext context
    );

    /**
     * Parses this driver's typed query options from an {@link XContentParser} positioned at
     * {@code START_OBJECT}.
     */
    DriverQueryOptions parseQueryOptions(XContentParser parser) throws IOException;

    /**
     * Reads this driver's typed query options from binary transport {@link StreamInput}.
     */
    DriverQueryOptions readQueryOptions(StreamInput in) throws IOException;
}
