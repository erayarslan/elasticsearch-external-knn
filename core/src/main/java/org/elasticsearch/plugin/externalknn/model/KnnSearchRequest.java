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

package org.elasticsearch.plugin.externalknn.model;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryOptions;

import java.util.Objects;

/**
 * Backend-agnostic KNN search request passed from the Elasticsearch execution layer to a
 * {@link org.elasticsearch.plugin.externalknn.spi.KnnDriver}.
 */
public final class KnnSearchRequest {

    private final String index;
    private final String vectorField;
    private final float[] vector;
    private final String idField;
    private final int k;
    @Nullable
    private final String filter;
    @Nullable
    private final DistanceMetric distanceMetric;
    @Nullable
    private final DriverQueryOptions driverOptions;

    public KnnSearchRequest(
        String index,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String filter,
        @Nullable DistanceMetric distanceMetric,
        @Nullable DriverQueryOptions driverOptions
    ) {
        this.index = Objects.requireNonNull(index, "index must not be null");
        this.vectorField = Objects.requireNonNull(vectorField, "vectorField must not be null");
        this.vector = Objects.requireNonNull(vector, "vector must not be null");
        this.idField = Objects.requireNonNull(idField, "idField must not be null");
        this.k = k;
        this.filter = filter;
        this.distanceMetric = distanceMetric;
        this.driverOptions = driverOptions;
    }

    public String index() {
        return index;
    }

    public String vectorField() {
        return vectorField;
    }

    public float[] vector() {
        return vector;
    }

    public String idField() {
        return idField;
    }

    public int k() {
        return k;
    }

    @Nullable
    public String filter() {
        return filter;
    }

    @Nullable
    public DistanceMetric distanceMetric() {
        return distanceMetric;
    }

    @Nullable
    public DriverQueryOptions driverOptions() {
        return driverOptions;
    }

    public KnnSearchRequest withResolvedIndexAndFilter(String resolvedIndex, @Nullable String resolvedFilter) {
        return new KnnSearchRequest(
            resolvedIndex,
            vectorField,
            vector,
            idField,
            k,
            resolvedFilter,
            distanceMetric,
            driverOptions
        );
    }
}
