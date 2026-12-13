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

package org.elasticsearch.plugin.externalknn.driver.qdrant;

import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryOptions;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.Locale;
import java.util.Objects;

/**
 * Strongly-typed Qdrant-specific query options parsed from {@code "qdrant": { ... }} inside {@code external_knn}.
 */
public final class QdrantQueryOptions implements DriverQueryOptions {

    public static final String DRIVER_TYPE = "qdrant";
    public static final int MAX_HNSW_EF = 100_000;
    public static final int MAX_FILTER_JSON_DEPTH = 16;
    public static final int MAX_FILTER_JSON_TOKENS = 2048;

    public static final ParseField HNSW_EF_FIELD = new ParseField("hnsw_ef");
    public static final ParseField EXACT_FIELD = new ParseField("exact");
    public static final ParseField INDEXED_ONLY_FIELD = new ParseField("indexed_only");
    public static final ParseField SCORE_THRESHOLD_FIELD = new ParseField("score_threshold");
    public static final ParseField SHARD_KEY_FIELD = new ParseField("shard_key");
    public static final ParseField ID_FROM_POINT_ID_FIELD = new ParseField("id_from_point_id");
    public static final ParseField USING_DEFAULT_VECTOR_FIELD = new ParseField("using_default_vector");
    public static final ParseField CONSISTENCY_FIELD = new ParseField("consistency");

    public static final QdrantQueryOptions EMPTY = new QdrantQueryOptions(null, null, null, null, null, null, null, null);

    @Nullable
    private final Integer hnswEf;
    @Nullable
    private final Boolean exact;
    @Nullable
    private final Boolean indexedOnly;
    @Nullable
    private final Float scoreThreshold;
    @Nullable
    private final String shardKey;
    @Nullable
    private final Boolean idFromPointId;
    @Nullable
    private final Boolean usingDefaultVector;
    @Nullable
    private final String consistency;

    public QdrantQueryOptions(
        @Nullable Integer hnswEf,
        @Nullable Boolean exact,
        @Nullable Boolean indexedOnly,
        @Nullable Float scoreThreshold,
        @Nullable String shardKey,
        @Nullable Boolean idFromPointId,
        @Nullable Boolean usingDefaultVector,
        @Nullable String consistency
    ) {
        if (hnswEf != null && (hnswEf < 1 || hnswEf > MAX_HNSW_EF)) {
            throw new IllegalArgumentException(
                "[qdrant.hnsw_ef] must be between [1] and [" + MAX_HNSW_EF + "], got [" + hnswEf + "]"
            );
        }
        if (scoreThreshold != null && Float.isFinite(scoreThreshold) == false) {
            throw new IllegalArgumentException("[qdrant.score_threshold] must be finite, got [" + scoreThreshold + "]");
        }
        String normalizedShardKey = normalizeOptionalShardKey(shardKey);
        String normalizedConsistency = normalizeOptionalConsistency("qdrant.consistency", consistency);

        this.hnswEf = hnswEf;
        this.exact = exact;
        this.indexedOnly = indexedOnly;
        this.scoreThreshold = scoreThreshold;
        this.shardKey = normalizedShardKey;
        this.idFromPointId = idFromPointId;
        this.usingDefaultVector = usingDefaultVector;
        this.consistency = normalizedConsistency;
    }

    public static QdrantQueryOptions readFrom(StreamInput in) throws IOException {
        Integer hnswEf = in.readOptionalVInt();
        Boolean exact = in.readOptionalBoolean();
        Boolean indexedOnly = in.readOptionalBoolean();
        Float scoreThreshold = in.readOptionalFloat();
        String shardKey = in.readOptionalString();
        Boolean idFromPointId = in.readOptionalBoolean();
        Boolean usingDefaultVector = in.readOptionalBoolean();
        String consistency = in.readOptionalString();
        return new QdrantQueryOptions(hnswEf, exact, indexedOnly, scoreThreshold, shardKey, idFromPointId, usingDefaultVector, consistency);
    }

    public static QdrantQueryOptions fromXContent(XContentParser parser) throws IOException {
        Integer hnswEf = null;
        Boolean exact = null;
        Boolean indexedOnly = null;
        Float scoreThreshold = null;
        String shardKey = null;
        Boolean idFromPointId = null;
        Boolean usingDefaultVector = null;
        String consistency = null;

        XContentParser.Token token;
        String currentFieldName = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            } else if (token == XContentParser.Token.VALUE_NULL) {
                if (HNSW_EF_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    hnswEf = null;
                } else if (EXACT_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    exact = null;
                } else if (INDEXED_ONLY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    indexedOnly = null;
                } else if (SCORE_THRESHOLD_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    scoreThreshold = null;
                } else if (SHARD_KEY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    shardKey = null;
                } else if (ID_FROM_POINT_ID_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    idFromPointId = null;
                } else if (USING_DEFAULT_VECTOR_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    usingDefaultVector = null;
                } else if (CONSISTENCY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    consistency = null;
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[external_knn.qdrant] unknown field [" + currentFieldName + "]"
                    );
                }
            } else if (token.isValue()) {
                if (HNSW_EF_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token != XContentParser.Token.VALUE_NUMBER
                        || parser.numberType() != XContentParser.NumberType.INT) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[external_knn.qdrant] [hnsw_ef] must be an integer, got [" + token + "]"
                        );
                    }
                    try {
                        hnswEf = parser.intValue(false);
                    } catch (IllegalArgumentException | IOException ex) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[external_knn.qdrant] [hnsw_ef] must be an integer",
                            ex
                        );
                    }
                } else if (EXACT_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    exact = requireBoolean(parser, token, currentFieldName);
                } else if (INDEXED_ONLY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    indexedOnly = requireBoolean(parser, token, currentFieldName);
                } else if (SCORE_THRESHOLD_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token != XContentParser.Token.VALUE_NUMBER) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[external_knn.qdrant] [score_threshold] must be a number, got [" + token + "]"
                        );
                    }
                    scoreThreshold = parser.floatValue();
                } else if (SHARD_KEY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    shardKey = requireString(parser, token, currentFieldName);
                } else if (ID_FROM_POINT_ID_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    idFromPointId = requireBoolean(parser, token, currentFieldName);
                } else if (USING_DEFAULT_VECTOR_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    usingDefaultVector = requireBoolean(parser, token, currentFieldName);
                } else if (CONSISTENCY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token == XContentParser.Token.VALUE_STRING || token == XContentParser.Token.VALUE_NUMBER) {
                        consistency = parser.text();
                    } else {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[external_knn.qdrant] [consistency] must be a string or integer, got [" + token + "]"
                        );
                    }
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[external_knn.qdrant] unknown field [" + currentFieldName + "]"
                    );
                }
            } else {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    "[external_knn.qdrant] unexpected token [" + token + "] for field [" + currentFieldName + "]"
                );
            }
        }

        try {
            return new QdrantQueryOptions(hnswEf, exact, indexedOnly, scoreThreshold, shardKey, idFromPointId, usingDefaultVector, consistency);
        } catch (IllegalArgumentException ex) {
            throw new ParsingException(parser.getTokenLocation(), ex.getMessage(), ex);
        }
    }

    private static String requireString(XContentParser parser, XContentParser.Token token, String field) throws IOException {
        if (token != XContentParser.Token.VALUE_STRING) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[external_knn.qdrant] [" + field + "] must be a string, got [" + token + "]"
            );
        }
        return parser.text();
    }

    private static boolean requireBoolean(XContentParser parser, XContentParser.Token token, String field) throws IOException {
        if (token != XContentParser.Token.VALUE_BOOLEAN) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[external_knn.qdrant] [" + field + "] must be a boolean, got [" + token + "]"
            );
        }
        return parser.booleanValue();
    }

    @Nullable
    private static String normalizeOptionalShardKey(@Nullable String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim();
        QueryValidation.validateIndexTemplate("qdrant.shard_key", trimmed);
        return trimmed;
    }

    @Nullable
    public static String normalizeOptionalConsistency(String fieldName, @Nullable String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim().toLowerCase(Locale.ROOT);
        if ("majority".equals(trimmed) || "quorum".equals(trimmed) || "all".equals(trimmed)) {
            return trimmed;
        }
        try {
            int factor = Integer.parseInt(trimmed);
            if (factor < 1 || factor > 100) {
                throw new IllegalArgumentException(
                    "[" + fieldName + "] numeric consistency must be between 1 and 100, got [" + factor + "]"
                );
            }
            return Integer.toString(factor);
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException(
                "[" + fieldName + "] must be one of [majority, quorum, all] or an integer [1..100], got [" + value + "]"
            );
        }
    }

    public static void validateCollectionName(String fieldName, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("[" + fieldName + "] must not be null or blank");
        }
        if (value.length() > QueryValidation.MAX_IDENTIFIER_LENGTH) {
            throw new IllegalArgumentException(
                "[" + fieldName + "] exceeds max length [" + QueryValidation.MAX_IDENTIFIER_LENGTH + "]"
            );
        }
        if (".".equals(value) || "..".equals(value)) {
            throw new IllegalArgumentException("[" + fieldName + "] contains invalid collection name [" + value + "]");
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean allowed = (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9')
                || c == '_'
                || c == '-'
                || c == '.';
            if (allowed == false) {
                throw new IllegalArgumentException(
                    "[" + fieldName + "] contains invalid Qdrant identifier character [" + c + "]"
                );
            }
        }
    }

    /**
     * Validates that a Qdrant filter string is a well-formed JSON object with bounded depth
     * ({@value #MAX_FILTER_JSON_DEPTH}) and token count ({@value #MAX_FILTER_JSON_TOKENS}) and no
     * trailing tokens, preventing JSON injection into Qdrant search requests.
     */
    public static void validateFilterJson(String filter) {
        if (filter == null || filter.isBlank()) {
            throw new IllegalArgumentException("[external_knn] Qdrant [filter] must not be blank");
        }
        if (filter.length() > QueryValidation.MAX_FILTER_LENGTH) {
            throw new IllegalArgumentException(
                "[external_knn] Qdrant [filter] exceeds max length [" + QueryValidation.MAX_FILTER_LENGTH + "]"
            );
        }
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, filter)) {
            XContentParser.Token first = parser.nextToken();
            if (first != XContentParser.Token.START_OBJECT) {
                throw new IllegalArgumentException(
                    "[external_knn] Qdrant [filter] must be a valid JSON object (e.g. {\"must\":[...]}), got [" + first + "]"
                );
            }
            int depth = 1;
            int tokens = 1;
            XContentParser.Token token;
            while (depth > 0 && (token = parser.nextToken()) != null) {
                tokens++;
                if (tokens > MAX_FILTER_JSON_TOKENS) {
                    throw new IllegalArgumentException(
                        "[external_knn] Qdrant [filter] exceeds maximum JSON token count [" + MAX_FILTER_JSON_TOKENS + "]"
                    );
                }
                if (token == XContentParser.Token.START_OBJECT || token == XContentParser.Token.START_ARRAY) {
                    depth++;
                    if (depth > MAX_FILTER_JSON_DEPTH) {
                        throw new IllegalArgumentException(
                            "[external_knn] Qdrant [filter] exceeds maximum JSON nesting depth [" + MAX_FILTER_JSON_DEPTH + "]"
                        );
                    }
                } else if (token == XContentParser.Token.END_OBJECT || token == XContentParser.Token.END_ARRAY) {
                    depth--;
                } else if (token == XContentParser.Token.VALUE_NUMBER) {
                    double num = parser.doubleValue();
                    if (Double.isFinite(num) == false) {
                        throw new IllegalArgumentException("[external_knn] Qdrant [filter] contains non-finite numeric literal");
                    }
                }
            }
            if (depth != 0) {
                throw new IllegalArgumentException("[external_knn] Qdrant [filter] has unclosed JSON structure");
            }
            if (parser.nextToken() != null) {
                throw new IllegalArgumentException("[external_knn] Qdrant [filter] contains unexpected trailing JSON content");
            }
        } catch (IOException | ParsingException | XContentParseException ex) {
            throw new IllegalArgumentException("[external_knn] Qdrant [filter] is not valid JSON: " + ex.getMessage(), ex);
        }
    }

    @Override
    public String driverType() {
        return DRIVER_TYPE;
    }

    @Nullable
    public Integer hnswEf() {
        return hnswEf;
    }

    @Nullable
    public Boolean exact() {
        return exact;
    }

    @Nullable
    public Boolean indexedOnly() {
        return indexedOnly;
    }

    @Nullable
    public Float scoreThreshold() {
        return scoreThreshold;
    }

    @Nullable
    public String shardKey() {
        return shardKey;
    }

    @Nullable
    public Boolean idFromPointId() {
        return idFromPointId;
    }

    @Nullable
    public Boolean usingDefaultVector() {
        return usingDefaultVector;
    }

    @Nullable
    public String consistency() {
        return consistency;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalVInt(hnswEf);
        out.writeOptionalBoolean(exact);
        out.writeOptionalBoolean(indexedOnly);
        out.writeOptionalFloat(scoreThreshold);
        out.writeOptionalString(shardKey);
        out.writeOptionalBoolean(idFromPointId);
        out.writeOptionalBoolean(usingDefaultVector);
        out.writeOptionalString(consistency);
    }

    @Override
    public void writeXContentFields(XContentBuilder builder, ToXContent.Params params) throws IOException {
        if (hnswEf != null) {
            builder.field(HNSW_EF_FIELD.getPreferredName(), hnswEf);
        }
        if (exact != null) {
            builder.field(EXACT_FIELD.getPreferredName(), exact);
        }
        if (indexedOnly != null) {
            builder.field(INDEXED_ONLY_FIELD.getPreferredName(), indexedOnly);
        }
        if (scoreThreshold != null) {
            builder.field(SCORE_THRESHOLD_FIELD.getPreferredName(), scoreThreshold);
        }
        if (shardKey != null) {
            builder.field(SHARD_KEY_FIELD.getPreferredName(), shardKey);
        }
        if (idFromPointId != null) {
            builder.field(ID_FROM_POINT_ID_FIELD.getPreferredName(), idFromPointId);
        }
        if (usingDefaultVector != null) {
            builder.field(USING_DEFAULT_VECTOR_FIELD.getPreferredName(), usingDefaultVector);
        }
        if (consistency != null) {
            builder.field(CONSISTENCY_FIELD.getPreferredName(), consistency);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof QdrantQueryOptions other)) {
            return false;
        }
        return Objects.equals(hnswEf, other.hnswEf)
            && Objects.equals(exact, other.exact)
            && Objects.equals(indexedOnly, other.indexedOnly)
            && Objects.equals(scoreThreshold, other.scoreThreshold)
            && Objects.equals(shardKey, other.shardKey)
            && Objects.equals(idFromPointId, other.idFromPointId)
            && Objects.equals(usingDefaultVector, other.usingDefaultVector)
            && Objects.equals(consistency, other.consistency);
    }

    @Override
    public int hashCode() {
        return Objects.hash(hnswEf, exact, indexedOnly, scoreThreshold, shardKey, idFromPointId, usingDefaultVector, consistency);
    }
}
