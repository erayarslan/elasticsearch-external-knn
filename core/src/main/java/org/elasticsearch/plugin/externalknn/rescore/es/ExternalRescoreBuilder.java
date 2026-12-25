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

package org.elasticsearch.plugin.externalknn.rescore.es;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ValidateActions;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreService;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreService.ManagedRescoreProvider;
import org.elasticsearch.plugin.externalknn.rescore.engine.ExternalRescoreSettings;
import org.elasticsearch.plugin.externalknn.rescore.model.MissingScorePolicy;
import org.elasticsearch.plugin.externalknn.rescore.model.ParamValue;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreScoreMode;
import org.elasticsearch.plugin.externalknn.rescore.model.RescoreScoreNormalization;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreDriver;
import org.elasticsearch.plugin.externalknn.rescore.spi.RescoreValidationException;
import org.elasticsearch.plugin.externalknn.spi.ClientClosedException;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.rescore.RescoreContext;
import org.elasticsearch.search.rescore.RescorerBuilder;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * {@link RescorerBuilder} for shard-local {@code external_rescore}.
 */
public final class ExternalRescoreBuilder extends RescorerBuilder<ExternalRescoreBuilder> {

    public static final String NAME = "external_rescore";
    public static final int MAX_WINDOW_SIZE = 10_000;

    private static final String PROVIDER_FIELD = "provider";
    private static final String ID_FIELD_NAME = "id_field";
    private static final String VECTOR_FIELD = "vector";
    private static final String INCLUDE_SCORES_FIELD = "include_scores";
    private static final String PARAMS_FIELD = "params";
    private static final String SCORE_NORMALIZATION_FIELD = "score_normalization";
    private static final String SCORE_MODE_FIELD = "score_mode";
    private static final String QUERY_WEIGHT_FIELD = "query_weight";
    private static final String RESCORE_QUERY_WEIGHT_FIELD = "rescore_query_weight";
    private static final String MISSING_SCORE_POLICY_FIELD = "missing_score_policy";
    private static final String FALLBACK_ON_ERROR_FIELD = "fallback_on_error";

    private final Supplier<ExternalRescoreService> serviceSupplier;
    @Nullable
    private String provider;
    @Nullable
    private String idField;
    @Nullable
    private float[] vector;
    private boolean includeScores;
    private Map<String, ParamValue> params = Map.of();
    @Nullable
    private RescoreScoreNormalization scoreNormalization;
    private RescoreScoreMode scoreMode = RescoreScoreMode.REPLACE;
    private float queryWeight = 1.0f;
    private float rescoreQueryWeight = 1.0f;
    private record PreparedDriverContext(String driverType, @Nullable Object payload) {}

    @Nullable
    private MissingScorePolicy missingScorePolicy;
    @Nullable
    private Boolean fallbackOnError;
    @Nullable
    private transient volatile PreparedDriverContext preparedDriverContext;

    public ExternalRescoreBuilder(Supplier<ExternalRescoreService> serviceSupplier) {
        this.serviceSupplier = Objects.requireNonNull(serviceSupplier, "serviceSupplier must not be null");
    }

    public ExternalRescoreBuilder(StreamInput in, Supplier<ExternalRescoreService> serviceSupplier) throws IOException {
        super(in);
        this.serviceSupplier = Objects.requireNonNull(serviceSupplier, "serviceSupplier must not be null");
        this.provider = in.readOptionalString();
        this.idField = in.readOptionalString();
        this.vector = in.readBoolean() ? in.readFloatArray() : null;
        this.includeScores = in.readBoolean();
        int paramCount = in.readVInt();
        if (paramCount > ParamValue.MAX_PARAMS_COUNT) {
            throw new IOException("external_rescore params count [" + paramCount + "] exceeds maximum [" + ParamValue.MAX_PARAMS_COUNT + "]");
        }
        if (paramCount > 0) {
            Map<String, ParamValue> map = new LinkedHashMap<>(paramCount * 2);
            for (int i = 0; i < paramCount; i++) {
                String k = in.readString();
                ParamValue.validateParamKey(k);
                map.put(k, ParamValue.readFrom(in));
            }
            this.params = Collections.unmodifiableMap(map);
        } else {
            this.params = Map.of();
        }
        this.scoreNormalization = in.readBoolean() ? RescoreScoreNormalization.readFrom(in) : null;
        this.scoreMode = RescoreScoreMode.readFrom(in);
        this.queryWeight = in.readFloat();
        this.rescoreQueryWeight = in.readFloat();
        this.missingScorePolicy = in.readBoolean() ? MissingScorePolicy.readFrom(in) : null;
        this.fallbackOnError = in.readOptionalBoolean();
    }

    private ExternalRescoreBuilder copyWithResolved(@Nullable String resolvedProvider, @Nullable String resolvedIdField) {
        ExternalRescoreBuilder copy = new ExternalRescoreBuilder(this.serviceSupplier);
        if (this.windowSize != null) {
            copy.windowSize(this.windowSize);
        }
        copy.provider = resolvedProvider;
        copy.idField = resolvedIdField;
        copy.vector = this.vector;
        copy.includeScores = this.includeScores;
        copy.params = this.params;
        copy.scoreNormalization = this.scoreNormalization;
        copy.scoreMode = this.scoreMode;
        copy.queryWeight = this.queryWeight;
        copy.rescoreQueryWeight = this.rescoreQueryWeight;
        copy.missingScorePolicy = this.missingScorePolicy;
        copy.fallbackOnError = this.fallbackOnError;
        copy.preparedDriverContext = this.preparedDriverContext;
        return copy;
    }

    public ExternalRescoreBuilder provider(@Nullable String provider) {
        if (provider != null && provider.isBlank() == false) {
            String trimmed = provider.trim();
            QueryValidation.validateProviderName(PROVIDER_FIELD, trimmed);
            this.provider = trimmed;
        } else {
            this.provider = null;
        }
        return this;
    }

    public ExternalRescoreBuilder idField(@Nullable String idField) {
        if (idField != null && idField.isBlank() == false) {
            String trimmed = idField.trim();
            ExternalRescoreSettings.validateIdFieldName(ID_FIELD_NAME, trimmed);
            this.idField = trimmed;
        } else {
            this.idField = null;
        }
        return this;
    }

    public ExternalRescoreBuilder vector(@Nullable float[] vector) {
        if (vector != null) {
            QueryValidation.validateVector(vector);
            this.vector = vector.clone();
        } else {
            this.vector = null;
        }
        this.preparedDriverContext = null;
        return this;
    }

    public ExternalRescoreBuilder includeScores(boolean includeScores) {
        this.includeScores = includeScores;
        return this;
    }

    public ExternalRescoreBuilder params(Map<String, ParamValue> params) {
        if (params == null || params.isEmpty()) {
            this.params = Map.of();
            this.preparedDriverContext = null;
            return this;
        }
        if (params.size() > ParamValue.MAX_PARAMS_COUNT) {
            throw new IllegalArgumentException(
                "[params] size [" + params.size() + "] exceeds maximum [" + ParamValue.MAX_PARAMS_COUNT + "]"
            );
        }
        Map<String, ParamValue> validated = new LinkedHashMap<>(params.size() * 2);
        for (Map.Entry<String, ParamValue> e : params.entrySet()) {
            ParamValue.validateParamKey(e.getKey());
            validated.put(e.getKey(), Objects.requireNonNull(e.getValue(), "[params." + e.getKey() + "] must not be null"));
        }
        this.params = Collections.unmodifiableMap(validated);
        this.preparedDriverContext = null;
        return this;
    }

    public ExternalRescoreBuilder scoreNormalization(@Nullable RescoreScoreNormalization scoreNormalization) {
        this.scoreNormalization = scoreNormalization;
        return this;
    }

    public ExternalRescoreBuilder scoreMode(RescoreScoreMode scoreMode) {
        this.scoreMode = Objects.requireNonNull(scoreMode, "score_mode must not be null");
        return this;
    }

    public ExternalRescoreBuilder queryWeight(float queryWeight) {
        if (Float.isFinite(queryWeight) == false || queryWeight < 0.0f) {
            throw new IllegalArgumentException("[query_weight] must be finite and >= 0, got [" + queryWeight + "]");
        }
        this.queryWeight = queryWeight;
        return this;
    }

    public ExternalRescoreBuilder rescoreQueryWeight(float rescoreQueryWeight) {
        if (Float.isFinite(rescoreQueryWeight) == false || rescoreQueryWeight < 0.0f) {
            throw new IllegalArgumentException("[rescore_query_weight] must be finite and >= 0, got [" + rescoreQueryWeight + "]");
        }
        this.rescoreQueryWeight = rescoreQueryWeight;
        return this;
    }

    public ExternalRescoreBuilder missingScorePolicy(@Nullable MissingScorePolicy missingScorePolicy) {
        this.missingScorePolicy = missingScorePolicy;
        return this;
    }

    public ExternalRescoreBuilder fallbackOnError(@Nullable Boolean fallbackOnError) {
        this.fallbackOnError = fallbackOnError;
        return this;
    }

    @Nullable
    public String provider() {
        return provider;
    }

    @Nullable
    public String idField() {
        return idField;
    }

    @Nullable
    public float[] vector() {
        return vector != null ? vector.clone() : null;
    }

    public boolean includeScores() {
        return includeScores;
    }

    public Map<String, ParamValue> params() {
        return params;
    }

    @Nullable
    public RescoreScoreNormalization scoreNormalization() {
        return scoreNormalization;
    }

    public RescoreScoreMode scoreMode() {
        return scoreMode;
    }

    public float queryWeight() {
        return queryWeight;
    }

    public float rescoreQueryWeight() {
        return rescoreQueryWeight;
    }

    @Nullable
    public MissingScorePolicy missingScorePolicy() {
        return missingScorePolicy;
    }

    @Nullable
    public Boolean fallbackOnError() {
        return fallbackOnError;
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
    public ActionRequestValidationException validate(SearchSourceBuilder source, ActionRequestValidationException validationException) {
        if (this.windowSize != null && (this.windowSize < 1 || this.windowSize > MAX_WINDOW_SIZE)) {
            validationException = ValidateActions.addValidationError(
                "external_rescore [window_size] must be in [1, " + MAX_WINDOW_SIZE + "], got [" + this.windowSize + "]",
                validationException
            );
        }
        return validationException;
    }

    @Override
    public RescorerBuilder<ExternalRescoreBuilder> rewrite(QueryRewriteContext rewriteContext) throws IOException {
        ExternalRescoreService service = serviceSupplier.get();
        if (service == null) {
            return this;
        }
        final ManagedRescoreProvider resolvedProvider;
        try {
            resolvedProvider = service.resolveProvider(this.provider);
        } catch (ClientClosedException ex) {
            return this;
        }
        String resolvedIdField = resolveEffectiveIdField(resolvedProvider);
        resolvedProvider.driver().validateRequest(this.vector, this.params);
        if (Objects.equals(this.provider, resolvedProvider.name()) && Objects.equals(this.idField, resolvedIdField)) {
            return this;
        }
        return copyWithResolved(resolvedProvider.name(), resolvedIdField);
    }

    @Override
    protected RescoreContext innerBuildContext(int windowSize, SearchExecutionContext context) throws IOException {
        if (windowSize < 1 || windowSize > MAX_WINDOW_SIZE) {
            throw new IllegalArgumentException(
                "external_rescore [window_size] must be in [1, " + MAX_WINDOW_SIZE + "], got [" + windowSize + "]"
            );
        }
        // Always disable shard request cache because external rescore state mutates outside Lucene.
        context.disableCache();

        ExternalRescoreService service = serviceSupplier.get();
        if (service == null) {
            throw new IllegalStateException("ExternalRescoreService is not initialized");
        }
        final ManagedRescoreProvider resolvedProvider;
        try {
            resolvedProvider = service.resolveProvider(this.provider);
        } catch (ClientClosedException ex) {
            throw new IllegalStateException(ex.getMessage(), ex);
        }
        String resolvedIdField = resolveEffectiveIdField(resolvedProvider);
        String concreteIdField = validateMappedLongDocValuesField(context, resolvedIdField);
        resolvedProvider.driver().validateRequest(this.vector, this.params);

        RescoreScoreNormalization effectiveNorm = this.scoreNormalization != null
            ? this.scoreNormalization
            : resolvedProvider.defaultNormalization();
        MissingScorePolicy effectiveMissing = this.missingScorePolicy != null
            ? this.missingScorePolicy
            : resolvedProvider.defaultMissingScorePolicy();
        boolean effectiveFallback = this.fallbackOnError != null
            ? this.fallbackOnError
            : service.resolveDefaultFallbackOnError(resolvedProvider);

        Object preparedContext = getOrPrepareDriverContext(resolvedProvider.driver());
        return new ExternalRescorer.ExternalRescoreContext(
            windowSize,
            this,
            service,
            resolvedProvider,
            concreteIdField,
            this.vector,
            this.includeScores,
            this.params,
            effectiveNorm,
            this.scoreMode,
            this.queryWeight,
            this.rescoreQueryWeight,
            effectiveMissing,
            effectiveFallback,
            context.index().getName(),
            context.getShardId(),
            preparedContext
        );
    }

    @Nullable
    private Object getOrPrepareDriverContext(RescoreDriver driver) {
        String type = driver.type();
        PreparedDriverContext cached = this.preparedDriverContext;
        if (cached != null && type.equals(cached.driverType())) {
            return cached.payload();
        }
        Object prepared = driver.prepareQueryContext(this.vector, this.params);
        this.preparedDriverContext = new PreparedDriverContext(type, prepared);
        return prepared;
    }

    private String resolveEffectiveIdField(ManagedRescoreProvider resolvedProvider) {
        String effective = (this.idField != null && this.idField.isBlank() == false)
            ? this.idField
            : resolvedProvider.defaultIdField();
        if (effective == null || effective.isBlank()) {
            throw new RescoreValidationException(
                "external_rescore requires [id_field] (set in query or via external_rescore.providers."
                    + resolvedProvider.name()
                    + ".id_field)"
            );
        }
        ExternalRescoreSettings.validateIdFieldName(ID_FIELD_NAME, effective);
        return effective;
    }

    private static String validateMappedLongDocValuesField(SearchExecutionContext context, String fieldName) {
        MappedFieldType fieldType = context.getFieldType(fieldName);
        if (fieldType == null) {
            throw new RescoreValidationException(
                "external_rescore id_field [" + fieldName + "] is not mapped on index [" + context.index().getName() + "]"
            );
        }
        if (!(fieldType instanceof NumberFieldMapper.NumberFieldType nft) || "long".equals(nft.typeName()) == false) {
            throw new RescoreValidationException(
                "external_rescore id_field ["
                    + fieldName
                    + "] must be mapped as [long] with [doc_values: true], got ["
                    + fieldType.typeName()
                    + "]"
            );
        }
        if (fieldType.hasDocValues() == false) {
            throw new RescoreValidationException(
                "external_rescore id_field [" + fieldName + "] must have [doc_values: true]"
            );
        }
        // Return the resolved concrete Lucene field name so field aliases map to the underlying doc_values.
        return fieldType.name();
    }

    @Override
    protected void doWriteTo(StreamOutput out) throws IOException {
        out.writeOptionalString(provider);
        out.writeOptionalString(idField);
        if (vector != null) {
            out.writeBoolean(true);
            out.writeFloatArray(vector);
        } else {
            out.writeBoolean(false);
        }
        out.writeBoolean(includeScores);
        out.writeVInt(params.size());
        for (Map.Entry<String, ParamValue> e : params.entrySet()) {
            out.writeString(e.getKey());
            e.getValue().writeTo(out);
        }
        if (scoreNormalization != null) {
            out.writeBoolean(true);
            scoreNormalization.writeTo(out);
        } else {
            out.writeBoolean(false);
        }
        scoreMode.writeTo(out);
        out.writeFloat(queryWeight);
        out.writeFloat(rescoreQueryWeight);
        if (missingScorePolicy != null) {
            out.writeBoolean(true);
            missingScorePolicy.writeTo(out);
        } else {
            out.writeBoolean(false);
        }
        out.writeOptionalBoolean(fallbackOnError);
    }

    @Override
    protected void doXContent(XContentBuilder builder, Params xParams) throws IOException {
        builder.startObject(NAME);
        if (provider != null) {
            builder.field(PROVIDER_FIELD, provider);
        }
        if (idField != null) {
            builder.field(ID_FIELD_NAME, idField);
        }
        if (vector != null) {
            builder.startArray(VECTOR_FIELD);
            for (float v : vector) {
                builder.value(v);
            }
            builder.endArray();
        }
        if (includeScores) {
            builder.field(INCLUDE_SCORES_FIELD, true);
        }
        if (params.isEmpty() == false) {
            builder.startObject(PARAMS_FIELD);
            for (Map.Entry<String, ParamValue> e : params.entrySet()) {
                e.getValue().writeField(builder, e.getKey());
            }
            builder.endObject();
        }
        if (scoreNormalization != null) {
            builder.field(SCORE_NORMALIZATION_FIELD, scoreNormalization.getValue());
        }
        if (scoreMode != RescoreScoreMode.REPLACE) {
            builder.field(SCORE_MODE_FIELD, scoreMode.getValue());
        }
        if (Float.compare(queryWeight, 1.0f) != 0) {
            builder.field(QUERY_WEIGHT_FIELD, queryWeight);
        }
        if (Float.compare(rescoreQueryWeight, 1.0f) != 0) {
            builder.field(RESCORE_QUERY_WEIGHT_FIELD, rescoreQueryWeight);
        }
        if (missingScorePolicy != null) {
            builder.field(MISSING_SCORE_POLICY_FIELD, missingScorePolicy.getValue());
        }
        if (fallbackOnError != null) {
            builder.field(FALLBACK_ON_ERROR_FIELD, fallbackOnError);
        }
        builder.endObject();
    }

    public static ExternalRescoreBuilder fromXContent(XContentParser parser, Supplier<ExternalRescoreService> serviceSupplier)
        throws IOException {
        if (parser.currentToken() != XContentParser.Token.START_OBJECT) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[" + NAME + "] expected START_OBJECT, got [" + parser.currentToken() + "]"
            );
        }
        ExternalRescoreBuilder builder = new ExternalRescoreBuilder(serviceSupplier);
        XContentParser.Token token;
        String currentFieldName = null;
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            } else if (VECTOR_FIELD.equals(currentFieldName)) {
                if (token != XContentParser.Token.START_ARRAY) {
                    throw new ParsingException(parser.getTokenLocation(), "[" + VECTOR_FIELD + "] must be an array of floats");
                }
                float[] buf = new float[64];
                int len = 0;
                while ((token = parser.nextToken()) != XContentParser.Token.END_ARRAY) {
                    if (token != XContentParser.Token.VALUE_NUMBER) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[" + VECTOR_FIELD + "] elements must be numeric, got [" + token + "]"
                        );
                    }
                    if (len >= QueryValidation.MAX_VECTOR_DIMS) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[" + VECTOR_FIELD + "] exceeds maximum dimensions [" + QueryValidation.MAX_VECTOR_DIMS + "]"
                        );
                    }
                    if (len == buf.length) {
                        buf = Arrays.copyOf(buf, Math.min(QueryValidation.MAX_VECTOR_DIMS, buf.length * 2));
                    }
                    float v = parser.floatValue();
                    if (Float.isFinite(v) == false) {
                        throw new ParsingException(parser.getTokenLocation(), "[" + VECTOR_FIELD + "] contains non-finite value");
                    }
                    buf[len++] = v;
                }
                if (len == 0) {
                    throw new ParsingException(parser.getTokenLocation(), "[" + VECTOR_FIELD + "] must not be empty");
                }
                builder.vector = Arrays.copyOf(buf, len);
            } else if (PARAMS_FIELD.equals(currentFieldName)) {
                if (token != XContentParser.Token.START_OBJECT) {
                    throw new ParsingException(parser.getTokenLocation(), "[" + PARAMS_FIELD + "] must be a JSON object");
                }
                Map<String, ParamValue> parsedParams = new LinkedHashMap<>();
                String paramKey = null;
                while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
                    if (token == XContentParser.Token.FIELD_NAME) {
                        paramKey = parser.currentName();
                    } else {
                        if (parsedParams.size() >= ParamValue.MAX_PARAMS_COUNT) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[" + PARAMS_FIELD + "] exceeds maximum entries [" + ParamValue.MAX_PARAMS_COUNT + "]"
                            );
                        }
                        try {
                            ParamValue.validateParamKey(paramKey);
                            parsedParams.put(paramKey, ParamValue.parseCurrentToken(parser, paramKey));
                        } catch (IllegalArgumentException ex) {
                            throw new ParsingException(parser.getTokenLocation(), ex.getMessage(), ex);
                        }
                    }
                }
                builder.params = parsedParams.isEmpty() ? Map.of() : Collections.unmodifiableMap(parsedParams);
            } else if (token == XContentParser.Token.VALUE_NULL) {
                switch (currentFieldName) {
                    case PROVIDER_FIELD -> builder.provider(null);
                    case ID_FIELD_NAME -> builder.idField(null);
                    case SCORE_NORMALIZATION_FIELD -> builder.scoreNormalization(null);
                    case MISSING_SCORE_POLICY_FIELD -> builder.missingScorePolicy(null);
                    case FALLBACK_ON_ERROR_FIELD -> builder.fallbackOnError(null);
                    case INCLUDE_SCORES_FIELD, SCORE_MODE_FIELD, QUERY_WEIGHT_FIELD, RESCORE_QUERY_WEIGHT_FIELD ->
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[" + NAME + "] field [" + currentFieldName + "] must not be null"
                        );
                    default -> throw new ParsingException(
                        parser.getTokenLocation(),
                        "[" + NAME + "] unknown field [" + currentFieldName + "]"
                    );
                }
            } else if (token.isValue()) {
                try {
                    switch (currentFieldName) {
                        case PROVIDER_FIELD -> builder.provider(parser.text());
                        case ID_FIELD_NAME -> builder.idField(parser.text());
                        case INCLUDE_SCORES_FIELD -> builder.includeScores(parser.booleanValue());
                        case SCORE_NORMALIZATION_FIELD -> builder.scoreNormalization(RescoreScoreNormalization.fromString(parser.text()));
                        case SCORE_MODE_FIELD -> builder.scoreMode(RescoreScoreMode.fromString(parser.text()));
                        case QUERY_WEIGHT_FIELD -> builder.queryWeight(parser.floatValue());
                        case RESCORE_QUERY_WEIGHT_FIELD -> builder.rescoreQueryWeight(parser.floatValue());
                        case MISSING_SCORE_POLICY_FIELD -> builder.missingScorePolicy(MissingScorePolicy.fromString(parser.text()));
                        case FALLBACK_ON_ERROR_FIELD -> builder.fallbackOnError(parser.booleanValue());
                        default -> throw new ParsingException(
                            parser.getTokenLocation(),
                            "[" + NAME + "] unknown field [" + currentFieldName + "]"
                        );
                    }
                } catch (IllegalArgumentException ex) {
                    throw new ParsingException(parser.getTokenLocation(), ex.getMessage(), ex);
                }
            } else {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    "[" + NAME + "] unexpected token [" + token + "] for field [" + currentFieldName + "]"
                );
            }
        }
        return builder;
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            super.hashCode(),
            provider,
            idField,
            Arrays.hashCode(vector),
            includeScores,
            params,
            scoreNormalization,
            scoreMode,
            Float.floatToIntBits(queryWeight),
            Float.floatToIntBits(rescoreQueryWeight),
            missingScorePolicy,
            fallbackOnError
        );
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (super.equals(obj) == false || !(obj instanceof ExternalRescoreBuilder other)) {
            return false;
        }
        return includeScores == other.includeScores
            && Float.compare(queryWeight, other.queryWeight) == 0
            && Float.compare(rescoreQueryWeight, other.rescoreQueryWeight) == 0
            && Objects.equals(provider, other.provider)
            && Objects.equals(idField, other.idField)
            && Arrays.equals(vector, other.vector)
            && Objects.equals(params, other.params)
            && scoreNormalization == other.scoreNormalization
            && scoreMode == other.scoreMode
            && missingScorePolicy == other.missingScorePolicy
            && Objects.equals(fallbackOnError, other.fallbackOnError);
    }
}
