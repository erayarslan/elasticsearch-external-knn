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

package org.elasticsearch.plugin.externalknn.es;

import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryOptions;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.Function;

/**
 * Lazy shard-local Lucene {@link Query} returned by {@link ExternalKnnQueryBuilder#doToQuery} when
 * {@link org.elasticsearch.plugin.externalknn.model.ExecutionMode#SHARD} is active.
 * <p>
 * Mirrors Lucene's {@code AbstractKnnVectorQuery}: deferring the targeted single-shard backend
 * call into {@link #rewrite(IndexSearcher)} guarantees that Elasticsearch's {@code FetchPhase}
 * (which calls {@code parseSource} / {@code doToQuery} when loading {@code _source} without
 * rewriting the query) never triggers duplicate external backend calls.
 */
final class ExternalShardKnnQuery extends Query {

    private final String resolvedField;
    @Nullable
    private final String provider;
    private final int shardId;
    private final String resolvedIndex;
    private final String vectorField;
    private final float[] vector;
    private final String idField;
    private final int k;
    @Nullable
    private final String resolvedFilter;
    @Nullable
    private final DistanceMetric distanceMetric;
    private final boolean allowFallback;
    @Nullable
    private final DriverQueryOptions driverOptions;
    private final Function<IndexSearcher, Query> executor;

    ExternalShardKnnQuery(
        String resolvedField,
        @Nullable String provider,
        int shardId,
        String resolvedIndex,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        @Nullable String resolvedFilter,
        @Nullable DistanceMetric distanceMetric,
        boolean allowFallback,
        @Nullable DriverQueryOptions driverOptions,
        Function<IndexSearcher, Query> executor
    ) {
        this.resolvedField = Objects.requireNonNull(resolvedField, "resolvedField must not be null");
        this.provider = provider;
        this.shardId = shardId;
        this.resolvedIndex = Objects.requireNonNull(resolvedIndex, "resolvedIndex must not be null");
        this.vectorField = Objects.requireNonNull(vectorField, "vectorField must not be null");
        this.vector = Objects.requireNonNull(vector, "vector must not be null");
        this.idField = Objects.requireNonNull(idField, "idField must not be null");
        this.k = k;
        this.resolvedFilter = resolvedFilter;
        this.distanceMetric = distanceMetric;
        this.allowFallback = allowFallback;
        this.driverOptions = driverOptions;
        this.executor = Objects.requireNonNull(executor, "executor must not be null");
    }

    @Override
    public Query rewrite(IndexSearcher indexSearcher) throws IOException {
        Query rewritten = executor.apply(indexSearcher);
        return rewritten != null ? rewritten : new MatchNoDocsQuery("empty external_knn shard [" + shardId + "] result");
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
        return rewrite(searcher).createWeight(searcher, scoreMode, boost);
    }

    @Override
    public void visit(QueryVisitor visitor) {
        if (visitor.acceptField(resolvedField)) {
            visitor.visitLeaf(this);
        }
    }

    @Override
    public String toString(String field) {
        return "ExternalShardKnnQuery(provider="
            + (provider != null ? provider : "<default>")
            + ", field="
            + resolvedField
            + ", shard="
            + shardId
            + ", index="
            + resolvedIndex
            + ", k="
            + k
            + ")";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ExternalShardKnnQuery other)) {
            return false;
        }
        return shardId == other.shardId
            && k == other.k
            && allowFallback == other.allowFallback
            && distanceMetric == other.distanceMetric
            && Objects.equals(resolvedField, other.resolvedField)
            && Objects.equals(provider, other.provider)
            && Objects.equals(resolvedIndex, other.resolvedIndex)
            && Objects.equals(vectorField, other.vectorField)
            && Objects.equals(idField, other.idField)
            && Objects.equals(resolvedFilter, other.resolvedFilter)
            && Objects.equals(driverOptions, other.driverOptions)
            && Arrays.equals(vector, other.vector);
    }

    @Override
    public int hashCode() {
        int h = Objects.hash(
            resolvedField,
            provider,
            shardId,
            resolvedIndex,
            vectorField,
            idField,
            k,
            resolvedFilter,
            distanceMetric,
            allowFallback,
            driverOptions
        );
        return 31 * h + Arrays.hashCode(vector);
    }
}
