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
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable registry of available {@link KnnDriverFactory} implementations.
 */
public final class DriverRegistry {

    private final Map<String, KnnDriverFactory> factoriesByType;
    private final Map<String, KnnDriverFactory> factoriesByQueryField;

    public DriverRegistry(List<KnnDriverFactory> factories) {
        Objects.requireNonNull(factories, "factories must not be null");
        Map<String, KnnDriverFactory> byType = new LinkedHashMap<>();
        Map<String, KnnDriverFactory> byField = new LinkedHashMap<>();
        for (KnnDriverFactory factory : factories) {
            Objects.requireNonNull(factory, "factory must not be null");
            String type = normalizeType(factory.type());
            if (byType.putIfAbsent(type, factory) != null) {
                throw new IllegalArgumentException("Duplicate external_knn driver type [" + type + "]");
            }
            String field = normalizeType(factory.queryOptionFieldName());
            if (byField.putIfAbsent(field, factory) != null) {
                throw new IllegalArgumentException("Duplicate external_knn query option field [" + field + "]");
            }
        }
        this.factoriesByType = Collections.unmodifiableMap(byType);
        this.factoriesByQueryField = Collections.unmodifiableMap(byField);
    }

    public static DriverRegistry empty() {
        return new DriverRegistry(List.of());
    }

    private static String normalizeType(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("driver type must not be blank");
        }
        return raw.trim().toLowerCase(Locale.ROOT);
    }

    public boolean supportsType(String type) {
        return type != null && factoriesByType.containsKey(type.trim().toLowerCase(Locale.ROOT));
    }

    public KnnDriverFactory requireFactory(String type) {
        if (type == null || type.isBlank()) {
            throw new IllegalArgumentException("provider type must not be blank");
        }
        KnnDriverFactory factory = factoriesByType.get(type.trim().toLowerCase(Locale.ROOT));
        if (factory == null) {
            throw new IllegalArgumentException(
                "Unsupported external_knn provider type [" + type + "]; supported types: " + factoriesByType.keySet()
            );
        }
        return factory;
    }

    @Nullable
    public KnnDriverFactory factoryForQueryField(String fieldName) {
        if (fieldName == null) {
            return null;
        }
        return factoriesByQueryField.get(fieldName.toLowerCase(Locale.ROOT));
    }

    public Collection<KnnDriverFactory> allFactories() {
        return factoriesByType.values();
    }

    public Set<String> supportedTypes() {
        return factoriesByType.keySet();
    }

    public DriverQueryOptions parseQueryOptions(String fieldName, XContentParser parser) throws IOException {
        KnnDriverFactory factory = factoryForQueryField(fieldName);
        if (factory == null) {
            throw new IllegalArgumentException("Unknown external_knn driver option block [" + fieldName + "]");
        }
        DriverQueryOptions options = factory.parseQueryOptions(parser);
        if (options == null || factory.type().equalsIgnoreCase(options.driverType()) == false) {
            throw new IllegalStateException("Driver factory [" + factory.type() + "] returned mismatched options");
        }
        return options;
    }

    public DriverQueryOptions readQueryOptions(StreamInput in) throws IOException {
        String driverType = in.readString();
        KnnDriverFactory factory = requireFactory(driverType);
        DriverQueryOptions options = factory.readQueryOptions(in);
        if (options == null || factory.type().equalsIgnoreCase(options.driverType()) == false) {
            throw new IOException("Driver factory [" + factory.type() + "] read mismatched options");
        }
        return options;
    }
}
