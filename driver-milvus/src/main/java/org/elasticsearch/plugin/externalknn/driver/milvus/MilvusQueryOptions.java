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

package org.elasticsearch.plugin.externalknn.driver.milvus;

import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryOptions;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * Strongly-typed Milvus-specific query options parsed from {@code "milvus": { ... }} inside {@code external_knn}.
 */
public final class MilvusQueryOptions implements DriverQueryOptions {

    public static final String DRIVER_TYPE = "milvus";
    public static final int MAX_EF = 100_000;
    public static final int MAX_NPROBE = 100_000;
    public static final int MAX_PARTITIONS = 64;
    public static final int MAX_FILTER_LENGTH = 4096;
    public static final int MAX_FILTER_NESTING = 16;

    public static final ParseField DB_NAME_FIELD = new ParseField("db_name");
    public static final ParseField EF_FIELD = new ParseField("ef");
    public static final ParseField NPROBE_FIELD = new ParseField("nprobe");
    public static final ParseField RADIUS_FIELD = new ParseField("radius");
    public static final ParseField RANGE_FILTER_FIELD = new ParseField("range_filter");
    public static final ParseField PARTITION_NAMES_FIELD = new ParseField("partition_names");
    public static final ParseField CONSISTENCY_LEVEL_FIELD = new ParseField("consistency_level");
    public static final ParseField ID_FROM_PRIMARY_KEY_FIELD = new ParseField("id_from_primary_key");

    public static final MilvusQueryOptions EMPTY = new MilvusQueryOptions(null, null, null, null, null, null, null, null);

    @Nullable
    private final String dbName;
    @Nullable
    private final Integer ef;
    @Nullable
    private final Integer nprobe;
    @Nullable
    private final Float radius;
    @Nullable
    private final Float rangeFilter;
    @Nullable
    private final List<String> partitionNames;
    @Nullable
    private final String consistencyLevel;
    @Nullable
    private final Boolean idFromPrimaryKey;

    public MilvusQueryOptions(
        @Nullable String dbName,
        @Nullable Integer ef,
        @Nullable Integer nprobe,
        @Nullable Float radius,
        @Nullable Float rangeFilter,
        @Nullable List<String> partitionNames,
        @Nullable String consistencyLevel,
        @Nullable Boolean idFromPrimaryKey
    ) {
        String normalizedDb = normalizeOptionalIdentifier("milvus.db_name", dbName);
        if (ef != null && (ef < 1 || ef > MAX_EF)) {
            throw new IllegalArgumentException("[milvus.ef] must be between [1] and [" + MAX_EF + "], got [" + ef + "]");
        }
        if (nprobe != null && (nprobe < 1 || nprobe > MAX_NPROBE)) {
            throw new IllegalArgumentException("[milvus.nprobe] must be between [1] and [" + MAX_NPROBE + "], got [" + nprobe + "]");
        }
        if (radius != null && Float.isFinite(radius) == false) {
            throw new IllegalArgumentException("[milvus.radius] must be finite, got [" + radius + "]");
        }
        if (rangeFilter != null && Float.isFinite(rangeFilter) == false) {
            throw new IllegalArgumentException("[milvus.range_filter] must be finite, got [" + rangeFilter + "]");
        }
        List<String> normalizedPartitions = normalizeOptionalPartitions(partitionNames);
        String normalizedConsistency = normalizeOptionalConsistencyLevel("milvus.consistency_level", consistencyLevel);

        this.dbName = normalizedDb;
        this.ef = ef;
        this.nprobe = nprobe;
        this.radius = radius;
        this.rangeFilter = rangeFilter;
        this.partitionNames = normalizedPartitions;
        this.consistencyLevel = normalizedConsistency;
        this.idFromPrimaryKey = idFromPrimaryKey;
    }

    public static MilvusQueryOptions readFrom(StreamInput in) throws IOException {
        String dbName = in.readOptionalString();
        Integer ef = in.readOptionalVInt();
        Integer nprobe = in.readOptionalVInt();
        Float radius = in.readOptionalFloat();
        Float rangeFilter = in.readOptionalFloat();
        List<String> partitionNames = in.readBoolean() ? in.readStringCollectionAsList() : null;
        String consistencyLevel = in.readOptionalString();
        Boolean idFromPrimaryKey = in.readOptionalBoolean();
        return new MilvusQueryOptions(dbName, ef, nprobe, radius, rangeFilter, partitionNames, consistencyLevel, idFromPrimaryKey);
    }

    public static MilvusQueryOptions fromXContent(XContentParser parser) throws IOException {
        String dbName = null;
        Integer ef = null;
        Integer nprobe = null;
        Float radius = null;
        Float rangeFilter = null;
        List<String> partitionNames = null;
        String consistencyLevel = null;
        Boolean idFromPrimaryKey = null;

        XContentParser.Token token;
        String currentFieldName = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            } else if (token == XContentParser.Token.VALUE_NULL) {
                if (DB_NAME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    dbName = null;
                } else if (EF_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    ef = null;
                } else if (NPROBE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    nprobe = null;
                } else if (RADIUS_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    radius = null;
                } else if (RANGE_FILTER_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    rangeFilter = null;
                } else if (PARTITION_NAMES_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    partitionNames = null;
                } else if (CONSISTENCY_LEVEL_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    consistencyLevel = null;
                } else if (ID_FROM_PRIMARY_KEY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    idFromPrimaryKey = null;
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[external_knn.milvus] unknown field [" + currentFieldName + "]"
                    );
                }
            } else if (token == XContentParser.Token.START_ARRAY) {
                if (PARTITION_NAMES_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    List<String> list = new ArrayList<>();
                    while ((token = parser.nextToken()) != XContentParser.Token.END_ARRAY) {
                        if (token != XContentParser.Token.VALUE_STRING) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[external_knn.milvus] [partition_names] entries must be strings, got [" + token + "]"
                            );
                        }
                        if (list.size() >= MAX_PARTITIONS) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                "[external_knn.milvus] [partition_names] exceeds max entries [" + MAX_PARTITIONS + "]"
                            );
                        }
                        list.add(parser.text());
                    }
                    partitionNames = list;
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[external_knn.milvus] unexpected array for field [" + currentFieldName + "]"
                    );
                }
            } else if (token.isValue()) {
                if (DB_NAME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    dbName = requireString(parser, token, currentFieldName);
                } else if (EF_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    ef = requireInt(parser, token, currentFieldName);
                } else if (NPROBE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    nprobe = requireInt(parser, token, currentFieldName);
                } else if (RADIUS_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    radius = requireFloat(parser, token, currentFieldName);
                } else if (RANGE_FILTER_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    rangeFilter = requireFloat(parser, token, currentFieldName);
                } else if (CONSISTENCY_LEVEL_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    consistencyLevel = requireString(parser, token, currentFieldName);
                } else if (ID_FROM_PRIMARY_KEY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    idFromPrimaryKey = requireBoolean(parser, token, currentFieldName);
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[external_knn.milvus] unknown field [" + currentFieldName + "]"
                    );
                }
            } else {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    "[external_knn.milvus] unexpected token [" + token + "] for field [" + currentFieldName + "]"
                );
            }
        }

        try {
            return new MilvusQueryOptions(dbName, ef, nprobe, radius, rangeFilter, partitionNames, consistencyLevel, idFromPrimaryKey);
        } catch (IllegalArgumentException ex) {
            throw new ParsingException(parser.getTokenLocation(), ex.getMessage(), ex);
        }
    }

    private static String requireString(XContentParser parser, XContentParser.Token token, String field) throws IOException {
        if (token != XContentParser.Token.VALUE_STRING) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[external_knn.milvus] [" + field + "] must be a string, got [" + token + "]"
            );
        }
        return parser.text();
    }

    private static int requireInt(XContentParser parser, XContentParser.Token token, String field) throws IOException {
        if (token != XContentParser.Token.VALUE_NUMBER || parser.numberType() != XContentParser.NumberType.INT) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[external_knn.milvus] [" + field + "] must be an integer, got [" + token + "]"
            );
        }
        try {
            return parser.intValue(false);
        } catch (IllegalArgumentException | IOException ex) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[external_knn.milvus] [" + field + "] must be an integer",
                ex
            );
        }
    }

    private static float requireFloat(XContentParser parser, XContentParser.Token token, String field) throws IOException {
        if (token != XContentParser.Token.VALUE_NUMBER) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[external_knn.milvus] [" + field + "] must be a number, got [" + token + "]"
            );
        }
        return parser.floatValue();
    }

    private static boolean requireBoolean(XContentParser parser, XContentParser.Token token, String field) throws IOException {
        if (token != XContentParser.Token.VALUE_BOOLEAN) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[external_knn.milvus] [" + field + "] must be a boolean, got [" + token + "]"
            );
        }
        return parser.booleanValue();
    }

    @Nullable
    public static String normalizeOptionalIdentifier(String fieldName, @Nullable String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim();
        validateIdentifier(fieldName, trimmed);
        return trimmed;
    }

    public static void validateIdentifier(String fieldName, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("[" + fieldName + "] must not be blank");
        }
        if (value.length() > 255) {
            throw new IllegalArgumentException("[" + fieldName + "] exceeds max length [255]");
        }
        char first = value.charAt(0);
        boolean firstOk = (first >= 'a' && first <= 'z') || (first >= 'A' && first <= 'Z') || first == '_';
        if (firstOk == false) {
            throw new IllegalArgumentException(
                "[" + fieldName + "] must start with an ASCII letter or underscore, got [" + first + "]"
            );
        }
        for (int i = 1; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean ok = (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9')
                || c == '_';
            if (ok == false) {
                throw new IllegalArgumentException("[" + fieldName + "] contains invalid Milvus identifier character [" + c + "]");
            }
        }
    }

    @Nullable
    private static List<String> normalizeOptionalPartitions(@Nullable List<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return null;
        }
        if (raw.size() > MAX_PARTITIONS) {
            throw new IllegalArgumentException("[milvus.partition_names] exceeds max entries [" + MAX_PARTITIONS + "]");
        }
        List<String> out = new ArrayList<>(raw.size());
        for (String p : raw) {
            if (p == null || p.isBlank()) {
                throw new IllegalArgumentException("[milvus.partition_names] entries must not be blank");
            }
            String trimmed = p.trim();
            QueryValidation.validateIndexTemplate("milvus.partition_names", trimmed);
            out.add(trimmed);
        }
        return List.copyOf(out);
    }

    @Nullable
    public static String normalizeOptionalConsistencyLevel(String fieldName, @Nullable String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "strong" -> "Strong";
            case "bounded" -> "Bounded";
            case "session" -> "Session";
            case "eventually" -> "Eventually";
            default -> throw new IllegalArgumentException(
                "Unsupported [" + fieldName + "] value [" + value + "] (supported: Strong, Bounded, Session, Eventually)"
            );
        };
    }

    /**
     * Strictly validates a Milvus boolean filter expression (e.g. {@code category == "cat_0" and price < 100}).
     */
    public static void validateFilterExpression(String filter) {
        if (filter == null || filter.isBlank()) {
            return;
        }
        if (filter.length() > MAX_FILTER_LENGTH) {
            throw new IllegalArgumentException("[filter] exceeds max length [" + MAX_FILTER_LENGTH + "]");
        }
        boolean inSingle = false;
        boolean inDouble = false;
        boolean escaped = false;
        char[] nestingStack = new char[MAX_FILTER_NESTING];
        int depth = 0;
        for (int i = 0; i < filter.length(); i++) {
            char c = filter.charAt(i);
            if (c < 0x20 || c == 0x7F) {
                throw new IllegalArgumentException("[filter] must not contain control characters");
            }
            if (inSingle || inDouble) {
                if (escaped) {
                    escaped = false;
                } else if (c == '\\') {
                    escaped = true;
                } else if (inSingle && c == '\'') {
                    inSingle = false;
                } else if (inDouble && c == '"') {
                    inDouble = false;
                }
                continue;
            }
            if (c == '\'') {
                inSingle = true;
            } else if (c == '"') {
                inDouble = true;
            } else if (c == ';') {
                throw new IllegalArgumentException("[filter] must not contain statement terminator [;]");
            } else if (c == '(' || c == '[') {
                if (depth >= MAX_FILTER_NESTING) {
                    throw new IllegalArgumentException("[filter] exceeds max nesting depth [" + MAX_FILTER_NESTING + "]");
                }
                nestingStack[depth++] = c;
            } else if (c == ')') {
                if (depth == 0 || nestingStack[depth - 1] != '(') {
                    throw new IllegalArgumentException("[filter] has mismatched or unbalanced closing parenthesis");
                }
                depth--;
            } else if (c == ']') {
                if (depth == 0 || nestingStack[depth - 1] != '[') {
                    throw new IllegalArgumentException("[filter] has mismatched or unbalanced closing bracket");
                }
                depth--;
            }
        }
        if (inSingle || inDouble) {
            throw new IllegalArgumentException("[filter] has unterminated string literal");
        }
        if (depth != 0) {
            throw new IllegalArgumentException("[filter] has unbalanced parentheses or brackets");
        }
    }

    @Override
    public String driverType() {
        return DRIVER_TYPE;
    }

    @Nullable
    public String dbName() {
        return dbName;
    }

    @Nullable
    public Integer ef() {
        return ef;
    }

    @Nullable
    public Integer nprobe() {
        return nprobe;
    }

    @Nullable
    public Float radius() {
        return radius;
    }

    @Nullable
    public Float rangeFilter() {
        return rangeFilter;
    }

    @Nullable
    public List<String> partitionNames() {
        return partitionNames;
    }

    @Nullable
    public String consistencyLevel() {
        return consistencyLevel;
    }

    @Nullable
    public Boolean idFromPrimaryKey() {
        return idFromPrimaryKey;
    }

    public boolean isEmpty() {
        return dbName == null
            && ef == null
            && nprobe == null
            && radius == null
            && rangeFilter == null
            && (partitionNames == null || partitionNames.isEmpty())
            && consistencyLevel == null
            && idFromPrimaryKey == null;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalString(dbName);
        out.writeOptionalVInt(ef);
        out.writeOptionalVInt(nprobe);
        out.writeOptionalFloat(radius);
        out.writeOptionalFloat(rangeFilter);
        if (partitionNames != null) {
            out.writeBoolean(true);
            out.writeStringCollection(partitionNames);
        } else {
            out.writeBoolean(false);
        }
        out.writeOptionalString(consistencyLevel);
        out.writeOptionalBoolean(idFromPrimaryKey);
    }

    @Override
    public void writeXContentFields(XContentBuilder builder, ToXContent.Params params) throws IOException {
        if (dbName != null) {
            builder.field(DB_NAME_FIELD.getPreferredName(), dbName);
        }
        if (ef != null) {
            builder.field(EF_FIELD.getPreferredName(), ef);
        }
        if (nprobe != null) {
            builder.field(NPROBE_FIELD.getPreferredName(), nprobe);
        }
        if (radius != null) {
            builder.field(RADIUS_FIELD.getPreferredName(), radius);
        }
        if (rangeFilter != null) {
            builder.field(RANGE_FILTER_FIELD.getPreferredName(), rangeFilter);
        }
        if (partitionNames != null) {
            builder.stringListField(PARTITION_NAMES_FIELD.getPreferredName(), partitionNames);
        }
        if (consistencyLevel != null) {
            builder.field(CONSISTENCY_LEVEL_FIELD.getPreferredName(), consistencyLevel);
        }
        if (idFromPrimaryKey != null) {
            builder.field(ID_FROM_PRIMARY_KEY_FIELD.getPreferredName(), idFromPrimaryKey);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MilvusQueryOptions other)) {
            return false;
        }
        return Objects.equals(dbName, other.dbName)
            && Objects.equals(ef, other.ef)
            && Objects.equals(nprobe, other.nprobe)
            && Objects.equals(radius, other.radius)
            && Objects.equals(rangeFilter, other.rangeFilter)
            && Objects.equals(partitionNames, other.partitionNames)
            && Objects.equals(consistencyLevel, other.consistencyLevel)
            && Objects.equals(idFromPrimaryKey, other.idFromPrimaryKey);
    }

    @Override
    public int hashCode() {
        return Objects.hash(dbName, ef, nprobe, radius, rangeFilter, partitionNames, consistencyLevel, idFromPrimaryKey);
    }
}
