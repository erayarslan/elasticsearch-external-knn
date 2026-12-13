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

package org.elasticsearch.plugin.externalknn.engine;

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.AffixSetting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.model.ExecutionMode;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;
import org.elasticsearch.plugin.externalknn.spi.DriverRegistry;
import org.elasticsearch.plugin.externalknn.spi.KnnDriverFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Node and dynamic cluster settings for {@code external_knn}, supporting multiple named providers
 * under {@code external_knn.providers.<name>.*}.
 */
public final class ExternalKnnSettings {

    public static final String PROVIDERS_PREFIX = "external_knn.providers.";
    public static final int MAX_PROVIDERS = 32;

    /**
     * Optional default provider name used when an {@code external_knn} query omits {@code provider}.
     * When blank and exactly one provider is configured, that sole provider is automatically selected.
     */
    public static final Setting<String> DEFAULT_PROVIDER = new Setting<>("external_knn.default_provider", "", value -> {
        if (value == null || value.isBlank()) {
            return "";
        }
        String trimmed = value.trim();
        QueryValidation.validateProviderName("external_knn.default_provider", trimmed);
        return trimmed;
    }, Property.NodeScope, Property.Dynamic);

    /**
     * Global default execution placement mode ({@code coordinator} or {@code shard}).
     * Can be overridden per provider ({@code external_knn.providers.<name>.execution_mode}) or per query.
     */
    public static final Setting<ExecutionMode> EXECUTION_MODE = new Setting<>(
        "external_knn.execution_mode",
        ExecutionMode.COORDINATOR.getValue(),
        ExecutionMode::fromString,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Global default error fallback policy ({@code true} degrades to {@code match_none} with RFC 7234
     * {@code Warning} and {@code X-External-Knn-Degraded} headers; {@code false} fails the search).
     * Can be overridden per provider or per query.
     */
    public static final Setting<Boolean> FALLBACK_ON_ERROR = Setting.boolSetting(
        "external_knn.fallback_on_error",
        true,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Maximum threads for the shared {@code external_knn} scaling executor pool across all providers.
     */
    public static final Setting<Integer> MAX_WORKER_THREADS = Setting.intSetting(
        "external_knn.max_worker_threads",
        64,
        4,
        1025,
        Property.NodeScope
    );

    // --- Common provider-scoped affix settings (external_knn.providers.<name>.*) ---

    /**
     * Backend driver type for provider {@code <name>} (e.g. {@code redis}, {@code vespa}).
     */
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

    /**
     * Per-request backend timeout for provider {@code <name>}.
     */
    public static final AffixSetting<TimeValue> PROVIDER_TIMEOUT = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "timeout",
        key -> Setting.timeSetting(
            key,
            TimeValue.timeValueMillis(50),
            TimeValue.timeValueMillis(1),
            TimeValue.timeValueSeconds(60),
            Property.NodeScope,
            Property.Dynamic
        )
    );

    /**
     * Optional per-provider override for {@link #FALLBACK_ON_ERROR} ({@code ""}, {@code "true"}, or {@code "false"}).
     */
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

    /**
     * Optional per-provider override for {@link #EXECUTION_MODE} ({@code ""}, {@code "coordinator"}, or {@code "shard"}).
     */
    public static final AffixSetting<String> PROVIDER_EXECUTION_MODE = Setting.affixKeySetting(
        PROVIDERS_PREFIX,
        "execution_mode",
        key -> new Setting<>(key, "", value -> {
            if (value == null || value.isBlank()) {
                return "";
            }
            return ExecutionMode.fromString(value).getValue();
        }, Property.NodeScope, Property.Dynamic)
    );

    private ExternalKnnSettings() {}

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

    @Nullable
    public static ExecutionMode parseOptionalExecutionMode(@Nullable String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        return ExecutionMode.fromString(raw);
    }

    public static List<Setting<?>> getSettings(DriverRegistry registry) {
        List<Setting<?>> all = new ArrayList<>();
        all.add(DEFAULT_PROVIDER);
        all.add(EXECUTION_MODE);
        all.add(FALLBACK_ON_ERROR);
        all.add(MAX_WORKER_THREADS);
        all.add(PROVIDER_TYPE);
        all.add(PROVIDER_TIMEOUT);
        all.add(PROVIDER_FALLBACK_ON_ERROR);
        all.add(PROVIDER_EXECUTION_MODE);
        for (KnnDriverFactory factory : registry.allFactories()) {
            all.addAll(factory.registerSettings());
        }
        return List.copyOf(all);
    }

    public static List<AffixSetting<?>> getDynamicProviderAffixSettings(DriverRegistry registry) {
        List<AffixSetting<?>> dynamic = new ArrayList<>();
        dynamic.add(PROVIDER_TYPE);
        dynamic.add(PROVIDER_TIMEOUT);
        dynamic.add(PROVIDER_FALLBACK_ON_ERROR);
        dynamic.add(PROVIDER_EXECUTION_MODE);
        for (KnnDriverFactory factory : registry.allFactories()) {
            dynamic.addAll(factory.dynamicAffixSettings());
        }
        return List.copyOf(dynamic);
    }
}
