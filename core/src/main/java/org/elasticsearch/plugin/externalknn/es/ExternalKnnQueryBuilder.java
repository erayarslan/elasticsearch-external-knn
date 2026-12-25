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
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.AbstractQueryBuilder;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.ExecutionMode;
import org.elasticsearch.plugin.externalknn.model.KnnSearchRequest;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;
import org.elasticsearch.plugin.externalknn.model.ShardContext;
import org.elasticsearch.plugin.externalknn.spi.BackendProtocolException;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;
import org.elasticsearch.plugin.externalknn.spi.DriverCapabilities;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryOptions;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryValidationException;
import org.elasticsearch.plugin.externalknn.spi.DriverRegistry;
import org.elasticsearch.plugin.externalknn.spi.KnnDriverFactory;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.net.http.HttpTimeoutException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * User-facing {@code external_knn} query builder supporting pluggable external vector backends
 * (such as Redis and Vespa) and two execution modes:
 * <ul>
 *   <li>{@link ExecutionMode#COORDINATOR} (default): offloads HNSW search asynchronously on the
 *       coordinator during {@link #doRewrite(QueryRewriteContext)} and rewrites into
 *       {@link ExternalScoreQueryBuilder} (or {@link MatchNoneQueryBuilder} on empty results or
 *       transient backend failure when {@code fallback_on_error} is enabled), attaching RFC 7234
 *       {@code Warning} and {@code X-External-Knn-Degraded} headers on degradation.</li>
 *   <li>{@link ExecutionMode#SHARD}: skips coordinator backend I/O and executes 1-hop shard-locally
 *       lazily inside {@link ExternalShardKnnQuery#rewrite(org.apache.lucene.search.IndexSearcher)}
 *       with support for deterministic shard-to-endpoint routing and {@code {shard_id}} templates.</li>
 * </ul>
 */
public final class ExternalKnnQueryBuilder extends AbstractQueryBuilder<ExternalKnnQueryBuilder> {

    private static final Logger logger = LogManager.getLogger(ExternalKnnQueryBuilder.class);

    public static final String NAME = "external_knn";
    public static final String DEFAULT_ID_FIELD = "ext_id";

    public static final ParseField PROVIDER_FIELD = new ParseField("provider");
    public static final ParseField INDEX_FIELD = new ParseField("index");
    public static final ParseField FIELD_FIELD = new ParseField("field");
    public static final ParseField VECTOR_FIELD = new ParseField("vector");
    public static final ParseField ID_FIELD_FIELD = new ParseField("id_field");
    public static final ParseField K_FIELD = new ParseField("k");
    public static final ParseField TARGET_INDEX_FIELD = new ParseField("target_index");
    public static final ParseField FILTER_FIELD = new ParseField("filter");
    public static final ParseField METRIC_FIELD = new ParseField("metric");
    public static final ParseField FALLBACK_ON_ERROR_FIELD = new ParseField("fallback_on_error");
    public static final ParseField EXECUTION_MODE_FIELD = new ParseField("execution_mode");

    private static final int REWRITE_STATE_STRIPES = 64;

    private static final class RewriteStripe extends WeakHashMap<QueryRewriteContext, RequestRewriteState> {}

    private static final class ShardExecStripe extends WeakHashMap<SearchExecutionContext, ShardExecutionState> {}

    private static final RewriteStripe[] REQUEST_REWRITE_STRIPES = new RewriteStripe[REWRITE_STATE_STRIPES];
    private static final ShardExecStripe[] SHARD_EXEC_STRIPES = new ShardExecStripe[REWRITE_STATE_STRIPES];

    static {
        for (int i = 0; i < REWRITE_STATE_STRIPES; i++) {
            REQUEST_REWRITE_STRIPES[i] = new RewriteStripe();
            SHARD_EXEC_STRIPES[i] = new ShardExecStripe();
        }
    }

    private static RequestRewriteState getOrCreateRewriteState(QueryRewriteContext context) {
        RewriteStripe stripe = REQUEST_REWRITE_STRIPES[System.identityHashCode(context) & (REWRITE_STATE_STRIPES - 1)];
        synchronized (stripe) {
            RequestRewriteState existing = stripe.get(context);
            if (existing == null) {
                existing = new RequestRewriteState();
                stripe.put(context, existing);
            }
            return existing;
        }
    }

    private static ShardExecutionState getOrCreateShardExecutionState(SearchExecutionContext context) {
        ShardExecStripe stripe = SHARD_EXEC_STRIPES[System.identityHashCode(context) & (REWRITE_STATE_STRIPES - 1)];
        synchronized (stripe) {
            ShardExecutionState existing = stripe.get(context);
            if (existing == null) {
                existing = new ShardExecutionState();
                stripe.put(context, existing);
            }
            return existing;
        }
    }

    private static final class RequestRewriteState {
        private final Map<QueryDedupKey, SetOnce<RewrittenResult>> holders = new HashMap<>();
        private final Set<QueryDedupKey> shardClauses = new HashSet<>();
        private final Map<String, ExecutionMode> latchedModesByProvider = new HashMap<>();

        synchronized ExecutionMode resolveDefaultExecutionMode(
            @Nullable ExternalKnnService service,
            @Nullable ExternalKnnService.ManagedProvider provider
        ) {
            String key = provider != null ? provider.name() : "";
            ExecutionMode existing = latchedModesByProvider.get(key);
            if (existing == null) {
                existing = service != null ? service.resolveDefaultExecutionMode(provider) : ExecutionMode.COORDINATOR;
                latchedModesByProvider.put(key, existing);
            }
            return existing;
        }

        synchronized DedupLookup getOrCreate(QueryDedupKey key) {
            SetOnce<RewrittenResult> existing = holders.get(key);
            if (existing != null) {
                return new DedupLookup(existing, false);
            }
            if (holders.size() + shardClauses.size() >= QueryValidation.MAX_CLAUSES_PER_REQUEST) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] exceeded maximum distinct clauses per search request [" + QueryValidation.MAX_CLAUSES_PER_REQUEST + "]"
                );
            }
            SetOnce<RewrittenResult> created = new SetOnce<>();
            holders.put(key, created);
            return new DedupLookup(created, true);
        }

        synchronized void registerShardClause(QueryDedupKey key) {
            if (shardClauses.contains(key)) {
                return;
            }
            if (holders.size() + shardClauses.size() >= QueryValidation.MAX_CLAUSES_PER_REQUEST) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] exceeded maximum distinct clauses per search request [" + QueryValidation.MAX_CLAUSES_PER_REQUEST + "]"
                );
            }
            shardClauses.add(key);
        }
    }

    private record ShardReservation(CompletableFuture<ShardPartitioner.PartitionedHits> future, boolean owner) {}

    private static final class ShardExecutionState {
        private final Map<QueryDedupKey, CompletableFuture<ShardPartitioner.PartitionedHits>> slots = new HashMap<>();

        synchronized ShardReservation reserveOrJoin(QueryDedupKey key) {
            CompletableFuture<ShardPartitioner.PartitionedHits> existing = slots.get(key);
            if (existing != null) {
                return new ShardReservation(existing, false);
            }
            if (slots.size() >= QueryValidation.MAX_CLAUSES_PER_REQUEST) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] exceeded maximum distinct clauses per search request [" + QueryValidation.MAX_CLAUSES_PER_REQUEST + "]"
                );
            }
            CompletableFuture<ShardPartitioner.PartitionedHits> created = new CompletableFuture<>();
            slots.put(key, created);
            return new ShardReservation(created, true);
        }

        synchronized void removeIfSame(QueryDedupKey key, CompletableFuture<ShardPartitioner.PartitionedHits> slot) {
            if (slots.get(key) == slot) {
                slots.remove(key);
            }
        }
    }

    private record DedupLookup(SetOnce<RewrittenResult> holder, boolean isNew) {}

    private record RewrittenResult(
        ExternalScoreQueryBuilder scoreQuery,
        @Nullable String degradationWarning,
        AtomicBoolean warningRecorded
    ) {
        RewrittenResult(ExternalScoreQueryBuilder scoreQuery, @Nullable String degradationWarning) {
            this(scoreQuery, degradationWarning, new AtomicBoolean(false));
        }
    }

    private static final class QueryDedupKey {
        @Nullable
        private final String provider;
        private final String index;
        private final String vectorField;
        private final float[] vector;
        private final String idField;
        private final int k;
        @Nullable
        private final String targetIndex;
        @Nullable
        private final String filter;
        @Nullable
        private final DistanceMetric distanceMetric;
        @Nullable
        private final Boolean fallbackOnError;
        @Nullable
        private final DriverQueryOptions driverOptions;
        private final ExecutionMode effectiveExecutionMode;
        private final int hashCode;

        QueryDedupKey(ExternalKnnQueryBuilder qb, @Nullable String resolvedProvider, ExecutionMode effectiveExecutionMode) {
            this.provider = resolvedProvider;
            this.index = qb.index;
            this.vectorField = qb.vectorField;
            this.vector = qb.vector;
            this.idField = qb.idField;
            this.k = qb.k;
            this.targetIndex = qb.targetIndex;
            this.filter = qb.filter;
            this.distanceMetric = qb.distanceMetric;
            this.fallbackOnError = qb.fallbackOnError;
            this.driverOptions = qb.driverOptions;
            this.effectiveExecutionMode = effectiveExecutionMode;
            int h = Objects.hash(
                provider,
                index,
                vectorField,
                idField,
                k,
                targetIndex,
                filter,
                distanceMetric,
                fallbackOnError,
                driverOptions,
                effectiveExecutionMode
            );
            this.hashCode = 31 * h + Arrays.hashCode(vector);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof QueryDedupKey other)) {
                return false;
            }
            return k == other.k
                && distanceMetric == other.distanceMetric
                && effectiveExecutionMode == other.effectiveExecutionMode
                && Objects.equals(provider, other.provider)
                && Objects.equals(index, other.index)
                && Objects.equals(vectorField, other.vectorField)
                && Objects.equals(idField, other.idField)
                && Objects.equals(targetIndex, other.targetIndex)
                && Objects.equals(filter, other.filter)
                && Objects.equals(fallbackOnError, other.fallbackOnError)
                && Objects.equals(driverOptions, other.driverOptions)
                && Arrays.equals(vector, other.vector);
        }

        @Override
        public int hashCode() {
            return hashCode;
        }
    }

    @Nullable
    private final String provider;
    private final String index;
    private final String vectorField;
    private final float[] vector;
    private final String idField;
    private final int k;
    @Nullable
    private final String targetIndex;
    @Nullable
    private final String filter;
    @Nullable
    private final DistanceMetric distanceMetric;
    @Nullable
    private final Boolean fallbackOnError;
    @Nullable
    private final ExecutionMode executionMode;
    @Nullable
    private final DriverQueryOptions driverOptions;
    @Nullable
    private final Supplier<ExternalKnnService> serviceSupplier;
    @Nullable
    private final SetOnce<RewrittenResult> rewrittenHolder;

    public ExternalKnnQueryBuilder(
        @Nullable String provider,
        String index,
        String vectorField,
        float[] vector,
        @Nullable String idField,
        int k,
        @Nullable String targetIndex,
        @Nullable String filter,
        @Nullable DistanceMetric distanceMetric,
        @Nullable Boolean fallbackOnError,
        @Nullable ExecutionMode executionMode,
        @Nullable DriverQueryOptions driverOptions,
        @Nullable Supplier<ExternalKnnService> serviceSupplier
    ) {
        this(
            provider,
            index,
            vectorField,
            vector,
            idField,
            k,
            targetIndex,
            filter,
            distanceMetric,
            fallbackOnError,
            executionMode,
            driverOptions,
            serviceSupplier,
            null,
            true
        );
    }

    private ExternalKnnQueryBuilder(
        @Nullable String provider,
        String index,
        String vectorField,
        float[] vector,
        @Nullable String idField,
        int k,
        @Nullable String targetIndex,
        @Nullable String filter,
        @Nullable DistanceMetric distanceMetric,
        @Nullable Boolean fallbackOnError,
        @Nullable ExecutionMode executionMode,
        @Nullable DriverQueryOptions driverOptions,
        @Nullable Supplier<ExternalKnnService> serviceSupplier,
        @Nullable SetOnce<RewrittenResult> rewrittenHolder,
        boolean defensiveCopy
    ) {
        String normalizedProvider = (provider != null && provider.isBlank() == false) ? provider.trim() : null;
        if (normalizedProvider != null) {
            QueryValidation.validateProviderName("provider", normalizedProvider);
        }
        QueryValidation.validateIndexTemplate("index", index);
        QueryValidation.validateIdentifier("field", vectorField);
        QueryValidation.validateVector(vector);

        String resolvedIdField;
        if (idField == null) {
            resolvedIdField = DEFAULT_ID_FIELD;
        } else {
            QueryValidation.validateIdentifier("id_field", idField);
            resolvedIdField = idField;
        }

        if (k < QueryValidation.MIN_K || k > QueryValidation.MAX_K) {
            throw new IllegalArgumentException(
                "[" + NAME + "] [k] must be between " + QueryValidation.MIN_K + " and " + QueryValidation.MAX_K + ", got [" + k + "]"
            );
        }
        String normalizedTargetIndex = (targetIndex != null && targetIndex.isBlank() == false) ? targetIndex : null;
        if (normalizedTargetIndex != null) {
            QueryValidation.validateOptionalBoundedString("target_index", normalizedTargetIndex);
        }
        String normalizedFilter = (filter != null && filter.isBlank() == false) ? filter.trim() : null;
        if (normalizedFilter != null) {
            QueryValidation.validateBasicFilter("filter", normalizedFilter);
        }
        if (executionMode == ExecutionMode.COORDINATOR) {
            if (QueryValidation.hasShardIdPlaceholder(index)) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] index placeholder [" + QueryValidation.SHARD_ID_PLACEHOLDER + "] requires [execution_mode=shard]"
                );
            }
            if (QueryValidation.hasShardIdPlaceholder(normalizedFilter)) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] filter placeholder [" + QueryValidation.SHARD_ID_PLACEHOLDER + "] requires [execution_mode=shard]"
                );
            }
        }

        this.provider = normalizedProvider;
        this.index = index;
        this.vectorField = vectorField;
        this.vector = defensiveCopy ? vector.clone() : vector;
        this.idField = resolvedIdField;
        this.k = k;
        this.targetIndex = normalizedTargetIndex;
        this.filter = normalizedFilter;
        this.distanceMetric = distanceMetric;
        this.fallbackOnError = fallbackOnError;
        this.executionMode = executionMode;
        this.driverOptions = driverOptions;
        this.serviceSupplier = serviceSupplier;
        this.rewrittenHolder = rewrittenHolder;
    }

    public ExternalKnnQueryBuilder(
        StreamInput in,
        DriverRegistry driverRegistry,
        @Nullable Supplier<ExternalKnnService> serviceSupplier
    ) throws IOException {
        super(in);
        if (Float.isFinite(this.boost) == false) {
            throw new IllegalArgumentException("[" + NAME + "] boost must be finite, got [" + this.boost + "]");
        }
        String rawProvider = in.readOptionalString();
        this.provider = (rawProvider != null && rawProvider.isBlank() == false) ? rawProvider.trim() : null;
        if (this.provider != null) {
            QueryValidation.validateProviderName("provider", this.provider);
        }
        this.index = in.readString();
        QueryValidation.validateIndexTemplate("index", this.index);
        this.vectorField = in.readString();
        QueryValidation.validateIdentifier("field", this.vectorField);
        int dims = in.readVInt();
        if (dims < 1 || dims > QueryValidation.MAX_VECTOR_DIMS) {
            throw new IllegalArgumentException(
                "[" + NAME + "] vector dimensions [" + dims + "] must be between 1 and " + QueryValidation.MAX_VECTOR_DIMS
            );
        }
        float[] vec = new float[dims];
        for (int i = 0; i < dims; i++) {
            float v = in.readFloat();
            if (Float.isFinite(v) == false) {
                throw new IllegalArgumentException("[" + NAME + "] vector contains non-finite value at index [" + i + "]");
            }
            vec[i] = v;
        }
        this.vector = vec;
        this.idField = in.readString();
        QueryValidation.validateIdentifier("id_field", this.idField);
        this.k = in.readVInt();
        if (this.k < QueryValidation.MIN_K || this.k > QueryValidation.MAX_K) {
            throw new IllegalArgumentException(
                "[" + NAME + "] [k] must be between " + QueryValidation.MIN_K + " and " + QueryValidation.MAX_K + ", got [" + this.k + "]"
            );
        }
        String rawTargetIndex = in.readOptionalString();
        this.targetIndex = (rawTargetIndex != null && rawTargetIndex.isBlank() == false) ? rawTargetIndex : null;
        if (this.targetIndex != null) {
            QueryValidation.validateOptionalBoundedString("target_index", this.targetIndex);
        }
        String rawFilter = in.readOptionalString();
        this.filter = (rawFilter != null && rawFilter.isBlank() == false) ? rawFilter.trim() : null;
        if (this.filter != null) {
            QueryValidation.validateBasicFilter("filter", this.filter);
        }
        this.distanceMetric = in.readBoolean() ? DistanceMetric.readFrom(in) : null;
        this.fallbackOnError = in.readOptionalBoolean();
        this.executionMode = in.readBoolean() ? ExecutionMode.readFrom(in) : null;
        if (this.executionMode == ExecutionMode.COORDINATOR) {
            if (QueryValidation.hasShardIdPlaceholder(this.index)) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] index placeholder [" + QueryValidation.SHARD_ID_PLACEHOLDER + "] requires [execution_mode=shard]"
                );
            }
            if (QueryValidation.hasShardIdPlaceholder(this.filter)) {
                throw new IllegalArgumentException(
                    "[" + NAME + "] filter placeholder [" + QueryValidation.SHARD_ID_PLACEHOLDER + "] requires [execution_mode=shard]"
                );
            }
        }
        this.driverOptions = in.readBoolean() ? driverRegistry.readQueryOptions(in) : null;
        this.serviceSupplier = serviceSupplier;
        this.rewrittenHolder = null;
    }

    @Override
    protected void doWriteTo(StreamOutput out) throws IOException {
        out.writeOptionalString(provider);
        out.writeString(index);
        out.writeString(vectorField);
        out.writeVInt(vector.length);
        for (float v : vector) {
            out.writeFloat(v);
        }
        out.writeString(idField);
        out.writeVInt(k);
        out.writeOptionalString(targetIndex);
        out.writeOptionalString(filter);
        out.writeBoolean(distanceMetric != null);
        if (distanceMetric != null) {
            distanceMetric.writeTo(out);
        }
        out.writeOptionalBoolean(fallbackOnError);
        out.writeBoolean(executionMode != null);
        if (executionMode != null) {
            executionMode.writeTo(out);
        }
        out.writeBoolean(driverOptions != null);
        if (driverOptions != null) {
            out.writeString(driverOptions.driverType());
            driverOptions.writeTo(out);
        }
    }

    @Nullable
    public String provider() {
        return provider;
    }

    public String index() {
        return index;
    }

    public String vectorField() {
        return vectorField;
    }

    public float[] vector() {
        return vector.clone();
    }

    public String idField() {
        return idField;
    }

    public int k() {
        return k;
    }

    @Nullable
    public String targetIndex() {
        return targetIndex;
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
    public Boolean fallbackOnError() {
        return fallbackOnError;
    }

    @Nullable
    public ExecutionMode executionMode() {
        return executionMode;
    }

    @Nullable
    public DriverQueryOptions driverOptions() {
        return driverOptions;
    }

    @Override
    protected void doXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(NAME);
        if (provider != null) {
            builder.field(PROVIDER_FIELD.getPreferredName(), provider);
        }
        builder.field(INDEX_FIELD.getPreferredName(), index);
        builder.field(FIELD_FIELD.getPreferredName(), vectorField);
        builder.array(VECTOR_FIELD.getPreferredName(), vector);
        builder.field(ID_FIELD_FIELD.getPreferredName(), idField);
        builder.field(K_FIELD.getPreferredName(), k);
        if (targetIndex != null) {
            builder.field(TARGET_INDEX_FIELD.getPreferredName(), targetIndex);
        }
        if (filter != null) {
            builder.field(FILTER_FIELD.getPreferredName(), filter);
        }
        if (distanceMetric != null) {
            builder.field(METRIC_FIELD.getPreferredName(), distanceMetric.getValue());
        }
        if (fallbackOnError != null) {
            builder.field(FALLBACK_ON_ERROR_FIELD.getPreferredName(), fallbackOnError);
        }
        if (executionMode != null) {
            builder.field(EXECUTION_MODE_FIELD.getPreferredName(), executionMode.getValue());
        }
        if (driverOptions != null) {
            builder.startObject(driverOptions.queryOptionFieldName());
            driverOptions.writeXContentFields(builder, params);
            builder.endObject();
        }
        boostAndQueryNameToXContent(builder);
        builder.endObject();
    }

    public static ExternalKnnQueryBuilder fromXContent(
        XContentParser parser,
        DriverRegistry driverRegistry,
        @Nullable Supplier<ExternalKnnService> serviceSupplier
    ) throws IOException {
        String provider = null;
        String index = null;
        String vectorField = null;
        float[] vector = null;
        String idField = DEFAULT_ID_FIELD;
        int k = QueryValidation.DEFAULT_K;
        String targetIndex = null;
        String filter = null;
        DistanceMetric distanceMetric = null;
        Boolean fallbackOnError = null;
        ExecutionMode executionMode = null;
        DriverQueryOptions driverOptions = null;
        float boost = DEFAULT_BOOST;
        String queryName = null;

        XContentParser.Token token;
        String currentFieldName = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            } else if (token == XContentParser.Token.START_ARRAY) {
                if (VECTOR_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    float[] buf = new float[64];
                    int count = 0;
                    while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_ARRAY) {
                        if (token != XContentParser.Token.VALUE_NUMBER) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [vector] elements must be numbers, got [" + token + "]"
                            );
                        }
                        if (count >= QueryValidation.MAX_VECTOR_DIMS) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [vector] exceeds maximum dimensions [" + QueryValidation.MAX_VECTOR_DIMS + "]"
                            );
                        }
                        if (count == buf.length) {
                            buf = Arrays.copyOf(buf, Math.min(buf.length * 2, QueryValidation.MAX_VECTOR_DIMS));
                        }
                        float val = parser.floatValue();
                        if (Float.isFinite(val) == false) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + NAME + "] [vector] contains non-finite value at index [" + count + "]"
                            );
                        }
                        buf[count++] = val;
                    }
                    vector = count == buf.length ? buf : Arrays.copyOf(buf, count);
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + NAME + "] query does not support array field [" + currentFieldName + "]"
                    );
                }
            } else if (token == XContentParser.Token.START_OBJECT) {
                KnnDriverFactory factory = driverRegistry.factoryForQueryField(currentFieldName);
                if (factory == null) {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + NAME + "] unknown driver option block [" + currentFieldName + "]; supported: " + driverRegistry.supportedTypes()
                    );
                }
                if (driverOptions != null) {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + NAME + "] cannot specify multiple driver option blocks (already set [" + driverOptions.driverType() + "])"
                    );
                }
                driverOptions = driverRegistry.parseQueryOptions(currentFieldName, parser);
            } else if (token == XContentParser.Token.VALUE_NULL) {
                if (PROVIDER_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    provider = null;
                } else if (TARGET_INDEX_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    targetIndex = null;
                } else if (FILTER_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    filter = null;
                } else if (METRIC_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    distanceMetric = null;
                } else if (FALLBACK_ON_ERROR_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    fallbackOnError = null;
                } else if (EXECUTION_MODE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    executionMode = null;
                } else if (NAME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    queryName = null;
                } else if (driverRegistry.factoryForQueryField(currentFieldName) != null) {
                    if (driverOptions != null && driverOptions.queryOptionFieldName().equalsIgnoreCase(currentFieldName)) {
                        driverOptions = null;
                    }
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + NAME + "] field [" + currentFieldName + "] must not be null"
                    );
                }
            } else if (token.isValue()) {
                if (PROVIDER_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    provider = requireStringToken(parser, token, currentFieldName);
                } else if (INDEX_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    index = requireStringToken(parser, token, currentFieldName);
                } else if (FIELD_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    vectorField = requireStringToken(parser, token, currentFieldName);
                } else if (ID_FIELD_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    idField = requireStringToken(parser, token, currentFieldName);
                } else if (K_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token != XContentParser.Token.VALUE_NUMBER || parser.numberType() != XContentParser.NumberType.INT) {
                        throw new ParsingException(parser.getTokenLocation(), "[" + NAME + "] [k] must be an integer");
                    }
                    k = parser.intValue(false);
                } else if (TARGET_INDEX_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    targetIndex = requireStringToken(parser, token, currentFieldName);
                } else if (FILTER_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    filter = requireStringToken(parser, token, currentFieldName);
                } else if (METRIC_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    String rawMetric = requireStringToken(parser, token, currentFieldName);
                    try {
                        distanceMetric = DistanceMetric.fromString(rawMetric);
                    } catch (IllegalArgumentException ex) {
                        throw new ParsingException(parser.getTokenLocation(), "[" + NAME + "] " + ex.getMessage(), ex);
                    }
                } else if (FALLBACK_ON_ERROR_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token != XContentParser.Token.VALUE_BOOLEAN) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[" + NAME + "] field [" + currentFieldName + "] must be a boolean, got [" + token + "]"
                        );
                    }
                    fallbackOnError = parser.booleanValue();
                } else if (EXECUTION_MODE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    String rawMode = requireStringToken(parser, token, currentFieldName);
                    try {
                        executionMode = ExecutionMode.fromString(rawMode);
                    } catch (IllegalArgumentException ex) {
                        throw new ParsingException(parser.getTokenLocation(), "[" + NAME + "] " + ex.getMessage(), ex);
                    }
                } else if (BOOST_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    requireNumberToken(parser, token, currentFieldName);
                    boost = parser.floatValue();
                    if (Float.isFinite(boost) == false) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[" + NAME + "] [boost] must be finite, got [" + boost + "]"
                        );
                    }
                } else if (NAME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    queryName = requireStringToken(parser, token, currentFieldName);
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + NAME + "] query does not support [" + currentFieldName + "]"
                    );
                }
            } else {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    "[" + NAME + "] unexpected token [" + token + "] for field [" + currentFieldName + "]"
                );
            }
        }

        if (index == null) {
            throw new ParsingException(parser.getTokenLocation(), "[" + NAME + "] requires [index]");
        }
        if (vectorField == null) {
            throw new ParsingException(parser.getTokenLocation(), "[" + NAME + "] requires [field]");
        }
        if (vector == null || vector.length == 0) {
            throw new ParsingException(parser.getTokenLocation(), "[" + NAME + "] requires non-empty [vector]");
        }

        return new ExternalKnnQueryBuilder(
            provider,
            index,
            vectorField,
            vector,
            idField,
            k,
            targetIndex,
            filter,
            distanceMetric,
            fallbackOnError,
            executionMode,
            driverOptions,
            serviceSupplier,
            null,
            false
        ).boost(boost).queryName(queryName);
    }

    @Override
    protected QueryBuilder doRewrite(QueryRewriteContext context) {
        // Never trigger outbound backend connections on data shards, inner-hits, or sync-only rewrite contexts.
        if (context == null
            || context.convertToSearchExecutionContext() != null
            || context.convertToInnerHitsRewriteContext() != null
            || context.convertToDataRewriteContext() != null
            || context.convertToCoordinatorRewriteContext() != null
            || context.convertToIndexMetadataContext() != null) {
            return this;
        }

        ExternalKnnService resolvedService = serviceSupplier != null ? serviceSupplier.get() : null;

        // Pass 2: async coordinator search already registered in Pass 1; always complete rewrite
        // even if dynamic settings flipped execution_mode to SHARD mid-flight.
        if (rewrittenHolder != null) {
            RewrittenResult rewritten = rewrittenHolder.get();
            if (rewritten == null) {
                return this;
            }
            if (rewritten.degradationWarning() != null
                && resolvedService != null
                && rewritten.warningRecorded().compareAndSet(false, true)) {
                resolvedService.recordDegradationWarning(rewritten.degradationWarning());
            }
            ExternalScoreQueryBuilder scoreQuery = rewritten.scoreQuery();
            if (scoreQuery.isEmpty()) {
                return new MatchNoneQueryBuilder();
            }
            return scoreQuery.shallowCopy();
        }

        // Resolve provider synchronously when service is present so client typos/mismatches fail fast (HTTP 400),
        // while stopped/closing services flow cleanly into the async/fallback error path rather than HTTP 400.
        ExternalKnnService.ManagedProvider managedProvider = null;
        if (resolvedService != null && resolvedService.isStopped() == false) {
            try {
                managedProvider = resolvedService.resolveProvider(this.provider);
            } catch (ClientClosedException ignored) {
                managedProvider = null;
            }
        }
        String resolvedProviderName = managedProvider != null ? managedProvider.name() : this.provider;

        RequestRewriteState rewriteState = getOrCreateRewriteState(context);
        ExecutionMode effectiveMode = this.executionMode != null
            ? this.executionMode
            : rewriteState.resolveDefaultExecutionMode(resolvedService, managedProvider);

        KnnSearchRequest baseRequest = toSearchRequest(index, filter);
        if (managedProvider != null) {
            validateProviderAndRequest(managedProvider, baseRequest, effectiveMode == ExecutionMode.SHARD);
        }

        if (effectiveMode == ExecutionMode.SHARD) {
            rewriteState.registerShardClause(new QueryDedupKey(this, resolvedProviderName, ExecutionMode.SHARD));
            if (this.executionMode == ExecutionMode.SHARD && Objects.equals(this.provider, resolvedProviderName)) {
                return this;
            }
            // Stamp both explicit SHARD mode and concrete resolved provider name so all data shards
            // execute consistently even if default_provider or execution_mode flips mid-flight.
            return new ExternalKnnQueryBuilder(
                resolvedProviderName,
                index,
                vectorField,
                vector,
                idField,
                k,
                targetIndex,
                filter,
                distanceMetric,
                fallbackOnError,
                ExecutionMode.SHARD,
                driverOptions,
                serviceSupplier,
                null,
                false
            ).boost(boost).queryName(queryName);
        }

        if (QueryValidation.hasShardIdPlaceholder(index)) {
            throw new DriverQueryValidationException(
                "[" + NAME + "] index placeholder [" + QueryValidation.SHARD_ID_PLACEHOLDER + "] requires [execution_mode=shard]"
            );
        }
        if (QueryValidation.hasShardIdPlaceholder(filter)) {
            throw new DriverQueryValidationException(
                "[" + NAME + "] filter placeholder [" + QueryValidation.SHARD_ID_PLACEHOLDER + "] requires [execution_mode=shard]"
            );
        }

        DedupLookup lookup = rewriteState.getOrCreate(new QueryDedupKey(this, resolvedProviderName, ExecutionMode.COORDINATOR));
        final SetOnce<RewrittenResult> holder = lookup.holder();
        if (lookup.isNew()) {
            context.registerAsyncAction((client, listener) -> {
                ExternalKnnService service = serviceSupplier != null ? serviceSupplier.get() : null;
                AtomicBoolean completed = new AtomicBoolean(false);
                if (service == null) {
                    if (completed.compareAndSet(false, true)) {
                        boolean allowFallback = resolveFallbackOnError(null, null);
                        Exception unavailable = new ElasticsearchException("ExternalKnnService unavailable for index [{}]", index);
                        handleError(holder, listener, allowFallback, resolvedProviderName, unavailable);
                    }
                    return;
                }
                final ExternalKnnService.ManagedProvider execProvider;
                try {
                    execProvider = service.resolveProvider(resolvedProviderName);
                    validateProviderAndRequest(execProvider, baseRequest, false);
                } catch (DriverQueryValidationException | TaskCancelledException ex) {
                    if (completed.compareAndSet(false, true)) {
                        listener.onFailure(ex);
                    }
                    return;
                } catch (Exception ex) {
                    if (completed.compareAndSet(false, true)) {
                        boolean allowFallback = resolveFallbackOnError(service, null);
                        handleError(holder, listener, allowFallback, resolvedProviderName, ex);
                    }
                    return;
                }
                boolean allowFallback = resolveFallbackOnError(service, execProvider);
                try {
                    service.searchAndPartitionWithDiagnostics(
                        execProvider,
                        baseRequest,
                        targetIndex,
                        new ActionListener<>() {
                            @Override
                            public void onResponse(ExternalKnnService.PartitionResult result) {
                                if (completed.compareAndSet(false, true) == false) {
                                    return;
                                }
                                try {
                                    String partialWarning = null;
                                    if (result != null && result.partialFailureMessage() != null) {
                                        logger.warn(
                                            "external_knn provider [{}] partial degradation for index [{}], field [{}]: {}",
                                            execProvider.name(),
                                            index,
                                            vectorField,
                                            result.partialFailureMessage()
                                        );
                                        partialWarning = "external_knn provider ["
                                            + execProvider.name()
                                            + "] partial degradation for index ["
                                            + index
                                            + "], field ["
                                            + vectorField
                                            + "]: partial backend coverage";
                                    }
                                    ExternalScoreQueryBuilder scoreQuery = result != null && result.scoreQuery() != null
                                        ? result.scoreQuery()
                                        : ExternalScoreQueryBuilder.empty(idField);
                                    holder.set(new RewrittenResult(scoreQuery, partialWarning));
                                } catch (Exception ex) {
                                    handleError(holder, listener, allowFallback, execProvider.name(), ex);
                                    return;
                                }
                                listener.onResponse(null);
                            }

                            @Override
                            public void onFailure(Exception ex) {
                                if (completed.compareAndSet(false, true)) {
                                    if (ex instanceof DriverQueryValidationException || ex instanceof TaskCancelledException) {
                                        listener.onFailure(ex);
                                        return;
                                    }
                                    if (ex instanceof InterruptedIOException && (ex instanceof SocketTimeoutException) == false) {
                                        listener.onFailure(
                                            new TaskCancelledException(
                                                "Interrupted waiting for external_knn provider [" + execProvider.name() + "] search"
                                            )
                                        );
                                        return;
                                    }
                                    handleError(holder, listener, allowFallback, execProvider.name(), ex);
                                }
                            }
                        }
                    );
                } catch (DriverQueryValidationException | TaskCancelledException ex) {
                    if (completed.compareAndSet(false, true)) {
                        listener.onFailure(ex);
                    }
                } catch (Exception ex) {
                    if (completed.compareAndSet(false, true)) {
                        handleError(holder, listener, allowFallback, execProvider.name(), ex);
                    }
                }
            });
        }

        return new ExternalKnnQueryBuilder(
            resolvedProviderName,
            index,
            vectorField,
            vector,
            idField,
            k,
            targetIndex,
            filter,
            distanceMetric,
            fallbackOnError,
            ExecutionMode.COORDINATOR,
            driverOptions,
            serviceSupplier,
            holder,
            false
        ).boost(boost).queryName(queryName);
    }

    private void validateProviderAndRequest(
        ExternalKnnService.ManagedProvider managedProvider,
        KnnSearchRequest request,
        boolean shardMode
    ) {
        if (driverOptions != null && driverOptions.driverType().equals(managedProvider.type()) == false) {
            throw new DriverQueryValidationException(
                "["
                    + NAME
                    + "] driver options block ["
                    + driverOptions.driverType()
                    + "] does not match provider ["
                    + managedProvider.name()
                    + "] type ["
                    + managedProvider.type()
                    + "]"
            );
        }
        DriverCapabilities caps = managedProvider.driver().capabilities();
        if (shardMode) {
            if (caps.supportsShardLocalRouting() == false) {
                throw new DriverQueryValidationException(
                    "[" + NAME + "] provider [" + managedProvider.name() + "] type [" + managedProvider.type() + "] does not support execution_mode=shard"
                );
            }
            if (QueryValidation.hasShardIdPlaceholder(request.index()) && caps.supportsIndexTemplate() == false) {
                throw new DriverQueryValidationException(
                    "[" + NAME + "] driver [" + managedProvider.type() + "] does not support {shard_id} placeholder in [index]"
                );
            }
            if (QueryValidation.hasShardIdPlaceholder(request.filter()) && caps.supportsFilterTemplate() == false) {
                throw new DriverQueryValidationException(
                    "[" + NAME + "] driver [" + managedProvider.type() + "] does not support {shard_id} placeholder in [filter]"
                );
            }
        }
        managedProvider.driver().validateRequest(request, shardMode);
    }

    private KnnSearchRequest toSearchRequest(String resolvedIndex, @Nullable String resolvedFilter) {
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

    private boolean resolveFallbackOnError(
        @Nullable ExternalKnnService service,
        @Nullable ExternalKnnService.ManagedProvider provider
    ) {
        if (this.fallbackOnError != null) {
            return this.fallbackOnError;
        }
        return service != null ? service.resolveDefaultFallbackOnError(provider) : true;
    }

    private void handleError(
        SetOnce<RewrittenResult> holder,
        ActionListener<?> listener,
        boolean allowFallback,
        @Nullable String providerName,
        Exception cause
    ) {
        String detail = cause.getMessage() != null ? cause.getMessage() : cause.getClass().getSimpleName();
        String sanitizedCategory = classifySanitizedError(cause);
        String provLabel = providerName != null ? providerName : "<default>";
        if (allowFallback) {
            logger.warn(
                "external_knn provider [{}] search failed for index [{}], field [{}]; degrading to match_none: {}",
                provLabel,
                index,
                vectorField,
                detail
            );
            String warning = "external_knn provider ["
                + provLabel
                + "] degraded for index ["
                + index
                + "], field ["
                + vectorField
                + "]: "
                + sanitizedCategory;
            holder.set(new RewrittenResult(ExternalScoreQueryBuilder.empty(idField), warning));
            listener.onResponse(null);
        } else {
            logger.warn(
                "external_knn provider [{}] search failed (fallback_on_error=false) for index [{}], field [{}]: {}",
                provLabel,
                index,
                vectorField,
                detail
            );
            ElasticsearchException wrapped = new ElasticsearchException(
                "external_knn failed for provider [{}], index [{}], field [{}]: {}",
                provLabel,
                index,
                vectorField,
                sanitizedCategory
            );
            listener.onFailure(wrapped);
        }
    }

    private static String classifySanitizedError(Exception cause) {
        if (cause instanceof TimeoutException
            || cause instanceof SocketTimeoutException
            || cause instanceof HttpTimeoutException) {
            return "backend timeout";
        }
        if (cause instanceof BackendProtocolException) {
            return "backend protocol error";
        }
        if (cause instanceof ClientClosedException) {
            return "external_knn client closed";
        }
        if (cause instanceof IOException) {
            return "backend connection error";
        }
        if (cause instanceof ElasticsearchException) {
            return "external_knn service unavailable";
        }
        return "external_knn execution error";
    }

    @Override
    protected Query doToQuery(SearchExecutionContext context) {
        if (context == null) {
            throw new IllegalStateException("[" + NAME + "] SearchExecutionContext must not be null");
        }
        ExternalKnnService service = serviceSupplier != null ? serviceSupplier.get() : null;
        ExternalKnnService.ManagedProvider managedProvider = null;
        if (service != null && service.isStopped() == false) {
            try {
                managedProvider = service.resolveProvider(this.provider);
            } catch (ClientClosedException ignored) {
                managedProvider = null;
            }
        }
        ExecutionMode effectiveMode = this.executionMode != null
            ? this.executionMode
            : (service != null ? service.resolveDefaultExecutionMode(managedProvider) : ExecutionMode.COORDINATOR);
        if (effectiveMode != ExecutionMode.SHARD) {
            throw new QueryShardException(context, "[" + NAME + "] query must be rewritten on the coordinator node before shard execution");
        }

        // Disable shard request cache (size=0 / request_cache=true) because external backend state
        // and transient fallback degradations change independently of Elasticsearch shard refreshes.
        context.disableCache();

        ExternalScoreQueryBuilder.ResolvedIdField resolvedField = ExternalScoreQueryBuilder.resolveIdField(context, idField, NAME);
        if (resolvedField == null) {
            return new MatchNoDocsQuery("unmapped id_field [" + idField + "]");
        }

        int shardId = context.getShardId();
        if (shardId < 0) {
            throw new QueryShardException(context, "[" + NAME + "] invalid shard id [" + shardId + "] for execution_mode=shard");
        }

        String resolvedIndex = QueryValidation.resolveShardIdTemplate(index, shardId);
        String resolvedFilter = filter != null ? QueryValidation.resolveShardIdTemplate(filter, shardId) : null;
        KnnSearchRequest shardRequest = toSearchRequest(resolvedIndex, resolvedFilter);
        if (managedProvider != null) {
            validateProviderAndRequest(managedProvider, shardRequest, true);
        }

        String resolvedProviderName = managedProvider != null ? managedProvider.name() : this.provider;
        boolean allowFallback = resolveFallbackOnError(service, managedProvider);
        ShardContext shardContext = new ShardContext(
            shardId,
            context.getIndexSettings().getIndex().getName(),
            context.getIndexSettings().getIndexMetadata().getIndexUUID()
        );

        return new ExternalShardKnnQuery(
            resolvedField.fieldName(),
            resolvedProviderName,
            shardId,
            resolvedIndex,
            vectorField,
            vector,
            idField,
            k,
            resolvedFilter,
            distanceMetric,
            allowFallback,
            driverOptions,
            indexSearcher -> executeShardQuery(context, indexSearcher, resolvedField, resolvedProviderName, shardContext, shardRequest)
        );
    }

    private Query executeShardQuery(
        SearchExecutionContext context,
        @Nullable IndexSearcher indexSearcher,
        ExternalScoreQueryBuilder.ResolvedIdField resolvedField,
        @Nullable String resolvedProviderName,
        ShardContext shardContext,
        KnnSearchRequest shardRequest
    ) {
        ExternalKnnService service = serviceSupplier != null ? serviceSupplier.get() : null;
        ShardCancellationContext cancelCtx = service != null ? ShardCancellationContext.fromThreadContext(service.threadContext()) : null;
        Runnable cancellationChecker = (cancelCtx != null || indexSearcher instanceof ContextIndexSearcher)
            ? () -> {
                if (cancelCtx != null) {
                    cancelCtx.checkCancelledOrTimedOut(indexSearcher);
                } else if (indexSearcher instanceof ContextIndexSearcher cis && cis.timeExceeded()) {
                    cis.throwTimeExceededException();
                }
            }
            : null;
        if (cancellationChecker != null) {
            cancellationChecker.run();
        }

        ShardExecutionState execState = getOrCreateShardExecutionState(context);
        QueryDedupKey dedupKey = new QueryDedupKey(this, resolvedProviderName, ExecutionMode.SHARD);
        ShardReservation reservation = execState.reserveOrJoin(dedupKey);
        CompletableFuture<ShardPartitioner.PartitionedHits> slot = reservation.future();
        final ShardPartitioner.PartitionedHits hits;
        if (reservation.owner() == false) {
            try {
                hits = awaitShardSlot(slot, cancellationChecker);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new TaskCancelledException(
                    "Interrupted waiting for external_knn shard [" + shardContext.shardId() + "] search"
                );
            } catch (ExecutionException ee) {
                Throwable cause = ee.getCause();
                if (cause instanceof RuntimeException re) {
                    throw re;
                }
                if (cause instanceof Error err) {
                    throw err;
                }
                throw new ElasticsearchException("external_knn shard search failed", cause);
            }
        } else {
            ShardPartitioner.PartitionedHits computed = null;
            Throwable failure = null;
            boolean removeSlotOnFailure = false;
            try {
                if (service == null) {
                    boolean allowFallback = resolveFallbackOnError(null, null);
                    Exception unavailable = new ElasticsearchException("ExternalKnnService unavailable for index [{}]", shardRequest.index());
                    Query fallbackQuery = handleShardError(
                        null,
                        resolvedProviderName,
                        shardRequest.index(),
                        shardContext.shardId(),
                        allowFallback,
                        unavailable
                    );
                    computed = ShardPartitioner.PartitionedHits.EMPTY;
                    slot.complete(computed);
                    return fallbackQuery;
                }
                ExternalKnnService.ManagedProvider execProvider;
                try {
                    execProvider = service.resolveProvider(resolvedProviderName);
                    validateProviderAndRequest(execProvider, shardRequest, true);
                } catch (DriverQueryValidationException ex) {
                    removeSlotOnFailure = true;
                    throw ex;
                } catch (Exception ex) {
                    boolean allowFallback = resolveFallbackOnError(service, null);
                    Query fallbackQuery = handleShardError(
                        service,
                        resolvedProviderName,
                        shardRequest.index(),
                        shardContext.shardId(),
                        allowFallback,
                        ex
                    );
                    computed = ShardPartitioner.PartitionedHits.EMPTY;
                    slot.complete(computed);
                    return fallbackQuery;
                }
                boolean allowFallback = resolveFallbackOnError(service, execProvider);
                try {
                    computed = service.searchShardBlocking(execProvider, shardContext, shardRequest, cancellationChecker, cancelCtx);
                    slot.complete(computed);
                } catch (DriverQueryValidationException | TaskCancelledException | ContextIndexSearcher.TimeExceededException ex) {
                    removeSlotOnFailure = true;
                    throw ex;
                } catch (SocketTimeoutException ex) {
                    Query fallbackQuery = handleShardError(
                        service,
                        execProvider.name(),
                        shardRequest.index(),
                        shardContext.shardId(),
                        allowFallback,
                        ex
                    );
                    computed = ShardPartitioner.PartitionedHits.EMPTY;
                    slot.complete(computed);
                    return fallbackQuery;
                } catch (InterruptedIOException ex) {
                    removeSlotOnFailure = true;
                    throw new TaskCancelledException(
                        "Interrupted waiting for external_knn provider ["
                            + execProvider.name()
                            + "] shard ["
                            + shardContext.shardId()
                            + "] search"
                    );
                } catch (Exception ex) {
                    Query fallbackQuery = handleShardError(
                        service,
                        execProvider.name(),
                        shardRequest.index(),
                        shardContext.shardId(),
                        allowFallback,
                        ex
                    );
                    computed = ShardPartitioner.PartitionedHits.EMPTY;
                    slot.complete(computed);
                    return fallbackQuery;
                }
            } catch (Throwable t) {
                failure = t;
                throw t;
            } finally {
                if (slot.isDone() == false) {
                    Throwable terminal = failure != null ? failure : new IllegalStateException("external_knn shard search terminated");
                    slot.completeExceptionally(terminal);
                }
                if (removeSlotOnFailure) {
                    execState.removeIfSame(dedupKey, slot);
                }
            }
            hits = computed;
        }

        if (hits == null || hits.isEmpty()) {
            return new MatchNoDocsQuery("empty external_knn shard [" + shardContext.shardId() + "] result");
        }
        return ExternalSliceQuery.createTrusted(resolvedField, hits.ids(), hits.scores(), 0, hits.ids().length);
    }

    private static ShardPartitioner.PartitionedHits awaitShardSlot(
        CompletableFuture<ShardPartitioner.PartitionedHits> slot,
        @Nullable Runnable cancellationChecker
    ) throws InterruptedException, ExecutionException {
        if (cancellationChecker == null) {
            return slot.get();
        }
        while (true) {
            cancellationChecker.run();
            try {
                return slot.get(25, TimeUnit.MILLISECONDS);
            } catch (TimeoutException ignored) {
                // Loop and re-check task cancellation / search timeout
            }
        }
    }

    private Query handleShardError(
        @Nullable ExternalKnnService service,
        @Nullable String providerName,
        String resolvedIndex,
        int shardId,
        boolean allowFallback,
        Exception cause
    ) {
        String detail = cause.getMessage() != null ? cause.getMessage() : cause.getClass().getSimpleName();
        String sanitizedCategory = classifySanitizedError(cause);
        String provLabel = providerName != null ? providerName : "<default>";
        if (allowFallback) {
            logger.warn(
                "external_knn provider [{}] shard-local search failed for index [{}], shard [{}], field [{}]; degrading to match_no_docs: {}",
                provLabel,
                resolvedIndex,
                shardId,
                vectorField,
                detail
            );
            if (service != null) {
                service.recordDegradationWarning(
                    "external_knn provider ["
                        + provLabel
                        + "] shard ["
                        + shardId
                        + "] degraded for index ["
                        + resolvedIndex
                        + "], field ["
                        + vectorField
                        + "]: "
                        + sanitizedCategory
                );
            }
            return new MatchNoDocsQuery("external_knn shard fallback on error: " + sanitizedCategory);
        }
        logger.warn(
            "external_knn provider [{}] shard-local search failed (fallback_on_error=false) for index [{}], shard [{}], field [{}]: {}",
            provLabel,
            resolvedIndex,
            shardId,
            vectorField,
            detail
        );
        throw new ElasticsearchException(
            "external_knn failed for provider [{}], index [{}], shard [{}], field [{}]: {}",
            provLabel,
            resolvedIndex,
            shardId,
            vectorField,
            sanitizedCategory
        );
    }

    private static void requireNumberToken(XContentParser parser, XContentParser.Token token, String fieldName) throws ParsingException {
        if (token != XContentParser.Token.VALUE_NUMBER) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[" + NAME + "] field [" + fieldName + "] must be a number, got [" + token + "]"
            );
        }
    }

    private static String requireStringToken(XContentParser parser, XContentParser.Token token, String fieldName) throws IOException {
        if (token != XContentParser.Token.VALUE_STRING) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[" + NAME + "] field [" + fieldName + "] must be a string, got [" + token + "]"
            );
        }
        return parser.text();
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return TransportVersion.minimumCompatible();
    }

    @Override
    protected boolean doEquals(ExternalKnnQueryBuilder other) {
        return Objects.equals(provider, other.provider)
            && Objects.equals(index, other.index)
            && Objects.equals(vectorField, other.vectorField)
            && Arrays.equals(vector, other.vector)
            && Objects.equals(idField, other.idField)
            && k == other.k
            && Objects.equals(targetIndex, other.targetIndex)
            && Objects.equals(filter, other.filter)
            && distanceMetric == other.distanceMetric
            && Objects.equals(fallbackOnError, other.fallbackOnError)
            && executionMode == other.executionMode
            && Objects.equals(driverOptions, other.driverOptions);
    }

    @Override
    protected int doHashCode() {
        int h = Objects.hash(
            provider,
            index,
            vectorField,
            idField,
            k,
            targetIndex,
            filter,
            distanceMetric,
            fallbackOnError,
            executionMode,
            driverOptions
        );
        return 31 * h + Arrays.hashCode(vector);
    }
}
