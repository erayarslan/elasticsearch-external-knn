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

import org.elasticsearch.common.settings.SecureSetting;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnSettings;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;

/**
 * Affix-scoped provider settings ({@code external_knn.providers.<name>.*}) for the Redis driver.
 */
public final class RedisDriverSettings {

    public static final int MAX_CONFIGURED_NODES = 256;
    private static final String PREFIX = ExternalKnnSettings.PROVIDERS_PREFIX;

    public static final AffixSetting<String> HOST = Setting.affixKeySetting(
        PREFIX,
        "host",
        key -> new Setting<>(key, "127.0.0.1", value -> {
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(key + " must not be blank");
            }
            String trimmed = value.trim();
            for (int i = 0; i < trimmed.length(); i++) {
                char c = trimmed.charAt(i);
                if (c <= 0x20 || c == 0x7f || c == '[' || c == ']') {
                    throw new IllegalArgumentException(
                        key + " must not contain whitespace, control characters, or brackets (use bare IPv6 host without [])"
                    );
                }
            }
            return trimmed;
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<Integer> PORT = Setting.affixKeySetting(
        PREFIX,
        "port",
        key -> Setting.intSetting(key, 6379, 1, 65535, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<List<String>> NODES = Setting.affixKeySetting(
        PREFIX,
        "nodes",
        key -> Setting.listSetting(key, Collections.emptyList(), spec -> {
            RedisEndpoint.parse(spec);
            return spec.trim();
        }, list -> {
            if (list.size() > MAX_CONFIGURED_NODES) {
                throw new IllegalArgumentException(key + " exceeds maximum size [" + MAX_CONFIGURED_NODES + "]");
            }
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<SecureString> USERNAME = Setting.affixKeySetting(
        PREFIX,
        "username",
        key -> SecureSetting.secureString(key, null)
    );

    public static final AffixSetting<SecureString> PASSWORD = Setting.affixKeySetting(
        PREFIX,
        "password",
        key -> SecureSetting.secureString(key, null)
    );

    public static final AffixSetting<Integer> MAX_CONNECTIONS = Setting.affixKeySetting(
        PREFIX,
        "max_connections",
        key -> Setting.intSetting(key, 16, 1, 1024, Property.NodeScope)
    );

    public static final AffixSetting<Integer> CHANNELS_PER_NODE = Setting.affixKeySetting(
        PREFIX,
        "channels_per_node",
        key -> Setting.intSetting(key, 2, 1, 32, Property.NodeScope)
    );

    public static final AffixSetting<Integer> MAX_IN_FLIGHT_PER_CHANNEL = Setting.affixKeySetting(
        PREFIX,
        "max_in_flight_per_channel",
        key -> Setting.intSetting(key, 128, 1, 4096, Property.NodeScope)
    );

    public static final AffixSetting<Boolean> CLUSTER_ENABLED = Setting.affixKeySetting(
        PREFIX,
        "cluster.enabled",
        key -> Setting.boolSetting(key, false, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<TimeValue> CLUSTER_TOPOLOGY_REFRESH_INTERVAL = Setting.affixKeySetting(
        PREFIX,
        "cluster.topology_refresh_interval",
        key -> Setting.timeSetting(
            key,
            TimeValue.timeValueSeconds(30),
            TimeValue.timeValueMillis(100),
            TimeValue.timeValueHours(24),
            Property.NodeScope,
            Property.Dynamic
        )
    );

    public static final AffixSetting<Boolean> CLUSTER_ALLOW_PARTIAL_RESULTS = Setting.affixKeySetting(
        PREFIX,
        "cluster.allow_partial_results",
        key -> Setting.boolSetting(key, true, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<RedisReadFrom> CLUSTER_READ_FROM = Setting.affixKeySetting(
        PREFIX,
        "cluster.read_from",
        key -> new Setting<>(
            key,
            RedisReadFrom.MASTER.getValue(),
            RedisReadFrom::fromString,
            Property.NodeScope,
            Property.Dynamic
        )
    );

    public static final AffixSetting<Boolean> SENTINEL_ENABLED = Setting.affixKeySetting(
        PREFIX,
        "sentinel.enabled",
        key -> Setting.boolSetting(key, false, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<String> SENTINEL_MASTER = Setting.affixKeySetting(
        PREFIX,
        "sentinel.master",
        key -> new Setting<>(key, "", value -> {
            if (value == null) {
                return "";
            }
            String trimmed = value.trim();
            if (trimmed.isEmpty() == false) {
                validateSentinelMasterName(key, trimmed);
            }
            return trimmed;
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<List<String>> SENTINEL_MASTERS = Setting.affixKeySetting(
        PREFIX,
        "sentinel.masters",
        key -> Setting.listSetting(key, Collections.emptyList(), name -> {
            String trimmed = name.trim();
            if (trimmed.isEmpty()) {
                throw new IllegalArgumentException(key + " entries must not be blank");
            }
            validateSentinelMasterName(key, trimmed);
            return trimmed;
        }, list -> {
            if (list.size() > MAX_CONFIGURED_NODES) {
                throw new IllegalArgumentException(key + " exceeds maximum size [" + MAX_CONFIGURED_NODES + "]");
            }
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<List<String>> SENTINEL_NODES = Setting.affixKeySetting(
        PREFIX,
        "sentinel.nodes",
        key -> Setting.listSetting(key, Collections.emptyList(), spec -> {
            RedisEndpoint.parse(spec);
            return spec.trim();
        }, list -> {
            if (list.size() > MAX_CONFIGURED_NODES) {
                throw new IllegalArgumentException(key + " exceeds maximum size [" + MAX_CONFIGURED_NODES + "]");
            }
        }, Property.NodeScope, Property.Dynamic)
    );

    public static final AffixSetting<SecureString> SENTINEL_USERNAME = Setting.affixKeySetting(
        PREFIX,
        "sentinel.username",
        key -> SecureSetting.secureString(key, null)
    );

    public static final AffixSetting<SecureString> SENTINEL_PASSWORD = Setting.affixKeySetting(
        PREFIX,
        "sentinel.password",
        key -> SecureSetting.secureString(key, null)
    );

    private static void validateSentinelMasterName(String settingName, String name) {
        if (name.length() > QueryValidation.MAX_IDENTIFIER_LENGTH) {
            throw new IllegalArgumentException(
                settingName + " exceeds max length [" + QueryValidation.MAX_IDENTIFIER_LENGTH + "]"
            );
        }
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (c <= 0x20 || c == 0x7f) {
                throw new IllegalArgumentException(settingName + " must not contain whitespace or control characters");
            }
        }
    }

    private RedisDriverSettings() {}

    public static List<Setting<?>> allSettings() {
        return List.of(
            HOST,
            PORT,
            NODES,
            USERNAME,
            PASSWORD,
            MAX_CONNECTIONS,
            CHANNELS_PER_NODE,
            MAX_IN_FLIGHT_PER_CHANNEL,
            CLUSTER_ENABLED,
            CLUSTER_TOPOLOGY_REFRESH_INTERVAL,
            CLUSTER_ALLOW_PARTIAL_RESULTS,
            CLUSTER_READ_FROM,
            SENTINEL_ENABLED,
            SENTINEL_MASTER,
            SENTINEL_MASTERS,
            SENTINEL_NODES,
            SENTINEL_USERNAME,
            SENTINEL_PASSWORD
        );
    }

    public static List<AffixSetting<?>> dynamicAffixSettings() {
        return List.of(
            HOST,
            PORT,
            NODES,
            CLUSTER_ENABLED,
            CLUSTER_TOPOLOGY_REFRESH_INTERVAL,
            CLUSTER_ALLOW_PARTIAL_RESULTS,
            CLUSTER_READ_FROM,
            SENTINEL_ENABLED,
            SENTINEL_MASTER,
            SENTINEL_MASTERS,
            SENTINEL_NODES
        );
    }

    public static List<RedisEndpoint> resolveConfiguredEndpoints(List<String> nodes, String host, int port) {
        if (nodes != null && nodes.isEmpty() == false) {
            return RedisEndpoint.parseList(nodes);
        }
        return List.of(new RedisEndpoint(host, port));
    }

    public static List<RedisEndpoint> resolveSentinelEndpoints(List<String> sentinelNodes, List<String> nodes, String host, int port) {
        if (sentinelNodes != null && sentinelNodes.isEmpty() == false) {
            return RedisEndpoint.parseList(sentinelNodes);
        }
        return resolveConfiguredEndpoints(nodes, host, port);
    }

    public static List<String> resolveSentinelMasterNames(String singleMaster, List<String> multiMasters) {
        if (multiMasters != null && multiMasters.isEmpty() == false) {
            LinkedHashSet<String> unique = new LinkedHashSet<>(multiMasters.size());
            for (String m : multiMasters) {
                if (m != null && m.isBlank() == false) {
                    unique.add(m.trim());
                }
            }
            return List.copyOf(new ArrayList<>(unique));
        }
        if (singleMaster != null && singleMaster.isBlank() == false) {
            return List.of(singleMaster.trim());
        }
        return List.of();
    }
}
