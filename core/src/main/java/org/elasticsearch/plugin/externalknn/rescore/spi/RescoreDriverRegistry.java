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

import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable registry of {@link RescoreDriverFactory} implementations keyed by normalized driver type.
 */
public final class RescoreDriverRegistry {

    private final Map<String, RescoreDriverFactory> factoriesByType;

    public RescoreDriverRegistry(List<RescoreDriverFactory> factories) {
        Objects.requireNonNull(factories, "factories must not be null");
        Map<String, RescoreDriverFactory> map = new LinkedHashMap<>();
        for (RescoreDriverFactory factory : factories) {
            Objects.requireNonNull(factory, "rescore driver factory must not be null");
            String normalized = normalizeType(factory.type());
            QueryValidation.validateProviderName("rescore_driver.type", normalized);
            RescoreDriverFactory prev = map.put(normalized, factory);
            if (prev != null) {
                throw new IllegalArgumentException("Duplicate rescore driver type [" + normalized + "]");
            }
        }
        this.factoriesByType = Collections.unmodifiableMap(map);
    }

    public Collection<RescoreDriverFactory> allFactories() {
        return factoriesByType.values();
    }

    public Set<String> supportedTypes() {
        return factoriesByType.keySet();
    }

    @Nullable
    public RescoreDriverFactory findFactory(String type) {
        if (type == null || type.isBlank()) {
            return null;
        }
        return factoriesByType.get(normalizeType(type));
    }

    public RescoreDriverFactory requireFactory(String type) {
        RescoreDriverFactory factory = findFactory(type);
        if (factory == null) {
            throw new IllegalArgumentException(
                "Unsupported external_rescore driver type [" + type + "] (supported: " + factoriesByType.keySet() + ")"
            );
        }
        return factory;
    }

    private static String normalizeType(String type) {
        if (type == null || type.isBlank()) {
            throw new IllegalArgumentException("Rescore driver type must not be blank");
        }
        return type.trim().toLowerCase(Locale.ROOT);
    }
}
