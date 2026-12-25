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

package org.elasticsearch.plugin.externalknn.driver.vespa;

import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugin.externalknn.model.QueryValidation;
import org.elasticsearch.plugin.externalknn.model.ScoreNormalization;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryOptions;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.Locale;
import java.util.Objects;

/**
 * Strongly-typed Vespa-specific query options parsed from {@code "vespa": { ... }} inside {@code external_knn}.
 */
public final class VespaQueryOptions implements DriverQueryOptions {

    public static final String DRIVER_TYPE = "vespa";
    public static final String DEFAULT_QUERY_TENSOR = "q";
    public static final int MAX_EXPLORE_ADDITIONAL_HITS = 100_000;
    public static final int MAX_FILTER_PAREN_DEPTH = 16;

    public static final ParseField RANKING_PROFILE_FIELD = new ParseField("ranking_profile");
    public static final ParseField QUERY_TENSOR_FIELD = new ParseField("query_tensor");
    public static final ParseField EXPLORE_ADDITIONAL_HITS_FIELD = new ParseField("explore_additional_hits");
    public static final ParseField APPROXIMATE_FIELD = new ParseField("approximate");
    public static final ParseField SUMMARY_FIELD = new ParseField("summary");
    public static final ParseField ID_FIELD_FIELD = new ParseField("id_field");
    public static final ParseField ID_FROM_DOCUMENT_ID_FIELD = new ParseField("id_from_document_id");
    public static final ParseField ID_FROM_MATCH_FEATURES_FIELD = new ParseField("id_from_match_features");
    public static final ParseField TARGET_HITS_MODE_FIELD = new ParseField("target_hits_mode");
    public static final ParseField SCORE_MODE_FIELD = new ParseField("score_mode");
    public static final ParseField VECTOR_ENCODING_FIELD = new ParseField("vector_encoding");
    public static final ParseField SOFT_TIMEOUT_FIELD = new ParseField("soft_timeout");

    public static final VespaQueryOptions EMPTY = new VespaQueryOptions(null, null, null, null, null, null, null, null, null, null, null, null);

    @Nullable
    private final String rankingProfile;
    @Nullable
    private final String queryTensor;
    @Nullable
    private final Integer exploreAdditionalHits;
    @Nullable
    private final Boolean approximate;
    @Nullable
    private final String summary;
    @Nullable
    private final String idField;
    @Nullable
    private final Boolean idFromDocumentId;
    @Nullable
    private final Boolean idFromMatchFeatures;
    @Nullable
    private final VespaTargetHitsMode targetHitsMode;
    @Nullable
    private final ScoreNormalization scoreMode;
    @Nullable
    private final VespaVectorEncoding vectorEncoding;
    @Nullable
    private final Boolean softTimeout;

    public VespaQueryOptions(
        @Nullable String rankingProfile,
        @Nullable String queryTensor,
        @Nullable Integer exploreAdditionalHits,
        @Nullable Boolean approximate,
        @Nullable String summary,
        @Nullable Boolean idFromDocumentId,
        @Nullable VespaTargetHitsMode targetHitsMode,
        @Nullable ScoreNormalization scoreMode,
        @Nullable VespaVectorEncoding vectorEncoding,
        @Nullable Boolean softTimeout
    ) {
        this(
            rankingProfile,
            queryTensor,
            exploreAdditionalHits,
            approximate,
            summary,
            null,
            idFromDocumentId,
            null,
            targetHitsMode,
            scoreMode,
            vectorEncoding,
            softTimeout
        );
    }

    public VespaQueryOptions(
        @Nullable String rankingProfile,
        @Nullable String queryTensor,
        @Nullable Integer exploreAdditionalHits,
        @Nullable Boolean approximate,
        @Nullable String summary,
        @Nullable Boolean idFromDocumentId,
        @Nullable Boolean idFromMatchFeatures,
        @Nullable VespaTargetHitsMode targetHitsMode,
        @Nullable ScoreNormalization scoreMode,
        @Nullable VespaVectorEncoding vectorEncoding,
        @Nullable Boolean softTimeout
    ) {
        this(
            rankingProfile,
            queryTensor,
            exploreAdditionalHits,
            approximate,
            summary,
            null,
            idFromDocumentId,
            idFromMatchFeatures,
            targetHitsMode,
            scoreMode,
            vectorEncoding,
            softTimeout
        );
    }

    public VespaQueryOptions(
        @Nullable String rankingProfile,
        @Nullable String queryTensor,
        @Nullable Integer exploreAdditionalHits,
        @Nullable Boolean approximate,
        @Nullable String summary,
        @Nullable String idField,
        @Nullable Boolean idFromDocumentId,
        @Nullable Boolean idFromMatchFeatures,
        @Nullable VespaTargetHitsMode targetHitsMode,
        @Nullable ScoreNormalization scoreMode,
        @Nullable VespaVectorEncoding vectorEncoding,
        @Nullable Boolean softTimeout
    ) {
        String normalizedProfile = normalizeOptionalIdentifier("vespa.ranking_profile", rankingProfile);
        String normalizedTensor = normalizeOptionalYqlIdentifier("vespa.query_tensor", queryTensor, false);
        String normalizedSummary = normalizeOptionalIdentifier("vespa.summary", summary);
        String normalizedIdField = normalizeOptionalYqlIdentifier("vespa.id_field", idField, true);
        if (exploreAdditionalHits != null
            && (exploreAdditionalHits < 0 || exploreAdditionalHits > MAX_EXPLORE_ADDITIONAL_HITS)) {
            throw new IllegalArgumentException(
                "[vespa.explore_additional_hits] must be between [0] and ["
                    + MAX_EXPLORE_ADDITIONAL_HITS
                    + "], got ["
                    + exploreAdditionalHits
                    + "]"
            );
        }
        if (Boolean.TRUE.equals(idFromDocumentId) && Boolean.TRUE.equals(idFromMatchFeatures)) {
            throw new IllegalArgumentException(
                "[external_knn.vespa] [id_from_document_id] and [id_from_match_features] are mutually exclusive"
            );
        }
        if (Boolean.TRUE.equals(idFromDocumentId) && normalizedIdField != null) {
            throw new IllegalArgumentException(
                "[external_knn.vespa] [id_from_document_id] and [id_field] are mutually exclusive"
            );
        }
        this.rankingProfile = normalizedProfile;
        this.queryTensor = normalizedTensor;
        this.exploreAdditionalHits = exploreAdditionalHits;
        this.approximate = approximate;
        this.summary = normalizedSummary;
        this.idField = normalizedIdField;
        this.idFromDocumentId = idFromDocumentId;
        this.idFromMatchFeatures = idFromMatchFeatures;
        this.targetHitsMode = targetHitsMode;
        this.scoreMode = scoreMode;
        this.vectorEncoding = vectorEncoding;
        this.softTimeout = softTimeout;
    }

    public static VespaQueryOptions readFrom(StreamInput in) throws IOException {
        String rankingProfile = in.readOptionalString();
        String queryTensor = in.readOptionalString();
        Integer exploreAdditionalHits = in.readOptionalVInt();
        Boolean approximate = in.readOptionalBoolean();
        String summary = in.readOptionalString();
        String idField = in.readOptionalString();
        Boolean idFromDocumentId = in.readOptionalBoolean();
        Boolean idFromMatchFeatures = in.readOptionalBoolean();
        VespaTargetHitsMode targetHitsMode = in.readOptionalWriteable(VespaTargetHitsMode::readFrom);
        ScoreNormalization scoreMode = in.readOptionalWriteable(ScoreNormalization::readFrom);
        VespaVectorEncoding vectorEncoding = in.readOptionalWriteable(VespaVectorEncoding::readFrom);
        Boolean softTimeout = in.readOptionalBoolean();
        return new VespaQueryOptions(
            rankingProfile,
            queryTensor,
            exploreAdditionalHits,
            approximate,
            summary,
            idField,
            idFromDocumentId,
            idFromMatchFeatures,
            targetHitsMode,
            scoreMode,
            vectorEncoding,
            softTimeout
        );
    }

    public static VespaQueryOptions fromXContent(XContentParser parser) throws IOException {
        String rankingProfile = null;
        String queryTensor = null;
        Integer exploreAdditionalHits = null;
        Boolean approximate = null;
        String summary = null;
        String idField = null;
        Boolean idFromDocumentId = null;
        Boolean idFromMatchFeatures = null;
        VespaTargetHitsMode targetHitsMode = null;
        ScoreNormalization scoreMode = null;
        VespaVectorEncoding vectorEncoding = null;
        Boolean softTimeout = null;

        XContentParser.Token token;
        String currentFieldName = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            } else if (token == XContentParser.Token.VALUE_NULL) {
                if (RANKING_PROFILE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    rankingProfile = null;
                } else if (QUERY_TENSOR_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    queryTensor = null;
                } else if (EXPLORE_ADDITIONAL_HITS_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    exploreAdditionalHits = null;
                } else if (APPROXIMATE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    approximate = null;
                } else if (SUMMARY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    summary = null;
                } else if (ID_FIELD_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    idField = null;
                } else if (ID_FROM_DOCUMENT_ID_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    idFromDocumentId = null;
                } else if (ID_FROM_MATCH_FEATURES_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    idFromMatchFeatures = null;
                } else if (TARGET_HITS_MODE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    targetHitsMode = null;
                } else if (SCORE_MODE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    scoreMode = null;
                } else if (VECTOR_ENCODING_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    vectorEncoding = null;
                } else if (SOFT_TIMEOUT_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    softTimeout = null;
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[external_knn.vespa] unknown field [" + currentFieldName + "]"
                    );
                }
            } else if (token.isValue()) {
                if (RANKING_PROFILE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    rankingProfile = requireString(parser, token, currentFieldName);
                } else if (QUERY_TENSOR_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    queryTensor = requireString(parser, token, currentFieldName);
                } else if (EXPLORE_ADDITIONAL_HITS_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token != XContentParser.Token.VALUE_NUMBER
                        || parser.numberType() != XContentParser.NumberType.INT) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[external_knn.vespa] [explore_additional_hits] must be an integer, got [" + token + "]"
                        );
                    }
                    try {
                        exploreAdditionalHits = parser.intValue(false);
                    } catch (IllegalArgumentException | IOException ex) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[external_knn.vespa] [explore_additional_hits] must be an integer",
                            ex
                        );
                    }
                } else if (APPROXIMATE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    approximate = requireBoolean(parser, token, currentFieldName);
                } else if (SUMMARY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    summary = requireString(parser, token, currentFieldName);
                } else if (ID_FIELD_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    idField = requireString(parser, token, currentFieldName);
                } else if (ID_FROM_DOCUMENT_ID_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    idFromDocumentId = requireBoolean(parser, token, currentFieldName);
                } else if (ID_FROM_MATCH_FEATURES_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    idFromMatchFeatures = requireBoolean(parser, token, currentFieldName);
                } else if (TARGET_HITS_MODE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    String raw = requireString(parser, token, currentFieldName);
                    try {
                        targetHitsMode = VespaTargetHitsMode.fromString(raw);
                    } catch (IllegalArgumentException ex) {
                        throw new ParsingException(parser.getTokenLocation(), "[external_knn.vespa] " + ex.getMessage(), ex);
                    }
                } else if (SCORE_MODE_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    String raw = requireString(parser, token, currentFieldName);
                    try {
                        scoreMode = ScoreNormalization.fromString(raw);
                    } catch (IllegalArgumentException ex) {
                        throw new ParsingException(parser.getTokenLocation(), "[external_knn.vespa] " + ex.getMessage(), ex);
                    }
                } else if (VECTOR_ENCODING_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    String raw = requireString(parser, token, currentFieldName);
                    try {
                        vectorEncoding = VespaVectorEncoding.fromString(raw);
                    } catch (IllegalArgumentException ex) {
                        throw new ParsingException(parser.getTokenLocation(), "[external_knn.vespa] " + ex.getMessage(), ex);
                    }
                } else if (SOFT_TIMEOUT_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    softTimeout = requireBoolean(parser, token, currentFieldName);
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[external_knn.vespa] unknown field [" + currentFieldName + "]"
                    );
                }
            } else {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    "[external_knn.vespa] unexpected token [" + token + "] for field [" + currentFieldName + "]"
                );
            }
        }

        try {
            return new VespaQueryOptions(
                rankingProfile,
                queryTensor,
                exploreAdditionalHits,
                approximate,
                summary,
                idField,
                idFromDocumentId,
                idFromMatchFeatures,
                targetHitsMode,
                scoreMode,
                vectorEncoding,
                softTimeout
            );
        } catch (IllegalArgumentException ex) {
            throw new ParsingException(parser.getTokenLocation(), ex.getMessage(), ex);
        }
    }

    private static String requireString(XContentParser parser, XContentParser.Token token, String field) throws IOException {
        if (token != XContentParser.Token.VALUE_STRING) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[external_knn.vespa] [" + field + "] must be a string, got [" + token + "]"
            );
        }
        return parser.text();
    }

    private static boolean requireBoolean(XContentParser parser, XContentParser.Token token, String field) throws IOException {
        if (token != XContentParser.Token.VALUE_BOOLEAN) {
            throw new ParsingException(
                parser.getTokenLocation(),
                "[external_knn.vespa] [" + field + "] must be a boolean, got [" + token + "]"
            );
        }
        return parser.booleanValue();
    }

    @Nullable
    private static String normalizeOptionalIdentifier(String fieldName, @Nullable String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim();
        validateVespaIdentifier(fieldName, trimmed);
        return trimmed;
    }

    @Nullable
    private static String normalizeOptionalYqlIdentifier(String fieldName, @Nullable String value, boolean allowDots) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim();
        validateVespaYqlIdentifier(fieldName, trimmed, allowDots);
        return trimmed;
    }

    /**
     * Validates strict Vespa identifier segments ({@code [a-zA-Z_][a-zA-Z0-9_-]*} separated by single {@code .})
     * to prevent YQL injection and malformed dotted identifiers.
     */
    public static void validateVespaIdentifier(String fieldName, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("[" + fieldName + "] must not be null or blank");
        }
        if (value.length() > QueryValidation.MAX_IDENTIFIER_LENGTH) {
            throw new IllegalArgumentException(
                "[" + fieldName + "] exceeds max length [" + QueryValidation.MAX_IDENTIFIER_LENGTH + "]"
            );
        }
        boolean atSegmentStart = true;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '.') {
                if (atSegmentStart) {
                    throw new IllegalArgumentException("[" + fieldName + "] contains invalid leading or consecutive '.'");
                }
                atSegmentStart = true;
                continue;
            }
            if (atSegmentStart) {
                if (isAsciiIdentStart(c) == false) {
                    throw new IllegalArgumentException(
                        "[" + fieldName + "] segment must start with [a-zA-Z_], got [" + c + "]"
                    );
                }
                atSegmentStart = false;
            } else {
                boolean allowed = (c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9')
                    || c == '_'
                    || c == '-';
                if (allowed == false) {
                    throw new IllegalArgumentException(
                        "[" + fieldName + "] contains invalid Vespa identifier character [" + c + "]"
                    );
                }
            }
        }
        if (atSegmentStart) {
            throw new IllegalArgumentException("[" + fieldName + "] must not end with '.'");
        }
    }

    /**
     * Stricter Vespa YQL identifier validator for schema, vector field, {@code id_field}, and
     * {@code query_tensor} names: disallows {@code '-'} (which YQL parses as subtraction) and
     * optionally restricts dotted struct paths ({@code allowDots}).
     */
    public static void validateVespaYqlIdentifier(String fieldName, String value, boolean allowDots) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("[" + fieldName + "] must not be blank");
        }
        if (value.length() > QueryValidation.MAX_IDENTIFIER_LENGTH) {
            throw new IllegalArgumentException(
                "[" + fieldName + "] exceeds max length [" + QueryValidation.MAX_IDENTIFIER_LENGTH + "]"
            );
        }
        boolean atSegmentStart = true;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '.') {
                if (allowDots == false || atSegmentStart) {
                    throw new IllegalArgumentException("[" + fieldName + "] contains invalid '.' in Vespa YQL identifier");
                }
                atSegmentStart = true;
                continue;
            }
            if (atSegmentStart) {
                if (isAsciiIdentStart(c) == false) {
                    throw new IllegalArgumentException(
                        "[" + fieldName + "] segment must start with [a-zA-Z_], got [" + c + "]"
                    );
                }
                atSegmentStart = false;
            } else {
                boolean allowed = (c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9')
                    || c == '_';
                if (allowed == false) {
                    throw new IllegalArgumentException(
                        "[" + fieldName + "] contains invalid Vespa YQL identifier character [" + c + "]"
                    );
                }
            }
        }
        if (atSegmentStart) {
            throw new IllegalArgumentException("[" + fieldName + "] must not end with '.'");
        }
    }

    /**
     * Validates a Vespa YQL {@code where} filter predicate against control characters, statement
     * terminators ({@code ;}), grouping pipe operators ({@code |}), unbalanced quotes/parentheses/braces/brackets,
     * excessive nesting depth, and disallowed embedded query operators ({@code nearestNeighbor}, {@code userInput}).
     */
    public static void validateYqlFilter(String filter) {
        if (filter == null || filter.isBlank()) {
            throw new IllegalArgumentException("[external_knn] Vespa [filter] must not be blank");
        }
        if (filter.length() > QueryValidation.MAX_FILTER_LENGTH) {
            throw new IllegalArgumentException(
                "[external_knn] Vespa [filter] exceeds max length [" + QueryValidation.MAX_FILTER_LENGTH + "]"
            );
        }
        int parenDepth = 0;
        int braceDepth = 0;
        int bracketDepth = 0;
        boolean inDoubleQuotes = false;
        boolean inSingleQuotes = false;
        boolean escaped = false;
        int len = filter.length();
        for (int i = 0; i < len; i++) {
            char c = filter.charAt(i);
            if (c < 0x20 || c == 0x7f) {
                throw new IllegalArgumentException("[external_knn] Vespa [filter] must not contain control characters");
            }
            if (escaped) {
                escaped = false;
                continue;
            }
            if (c == '\\') {
                if (inDoubleQuotes || inSingleQuotes) {
                    escaped = true;
                } else {
                    throw new IllegalArgumentException("[external_knn] Vespa [filter] contains unquoted backslash");
                }
                continue;
            }
            if (inDoubleQuotes) {
                if (c == '"') {
                    inDoubleQuotes = false;
                }
                continue;
            }
            if (inSingleQuotes) {
                if (c == '\'') {
                    inSingleQuotes = false;
                }
                continue;
            }
            if (c == ';') {
                throw new IllegalArgumentException("[external_knn] Vespa [filter] must not contain YQL statement terminator ';'");
            }
            if (c == '|') {
                throw new IllegalArgumentException("[external_knn] Vespa [filter] must not contain YQL grouping/pipe operator '|'");
            }
            if (c == '#') {
                throw new IllegalArgumentException("[external_knn] Vespa [filter] must not contain YQL comment '#'");
            }
            if (c == '/' && i + 1 < len) {
                char next = filter.charAt(i + 1);
                if (next == '*' || next == '/') {
                    throw new IllegalArgumentException("[external_knn] Vespa [filter] must not contain YQL comment syntax");
                }
            }
            if (c == '*' && i + 1 < len && filter.charAt(i + 1) == '/') {
                throw new IllegalArgumentException("[external_knn] Vespa [filter] must not contain YQL comment syntax");
            }
            if (c == '"') {
                inDoubleQuotes = true;
            } else if (c == '\'') {
                inSingleQuotes = true;
            } else if (c == '(') {
                parenDepth++;
                if (parenDepth > MAX_FILTER_PAREN_DEPTH) {
                    throw new IllegalArgumentException(
                        "[external_knn] Vespa [filter] exceeds max parenthesis depth [" + MAX_FILTER_PAREN_DEPTH + "]"
                    );
                }
            } else if (c == ')') {
                parenDepth--;
                if (parenDepth < 0) {
                    throw new IllegalArgumentException("[external_knn] Vespa [filter] has unbalanced closing parenthesis");
                }
            } else if (c == '{') {
                braceDepth++;
                if (braceDepth > MAX_FILTER_PAREN_DEPTH) {
                    throw new IllegalArgumentException("[external_knn] Vespa [filter] exceeds max brace depth");
                }
            } else if (c == '}') {
                braceDepth--;
                if (braceDepth < 0) {
                    throw new IllegalArgumentException("[external_knn] Vespa [filter] has unbalanced closing brace");
                }
            } else if (c == '[') {
                bracketDepth++;
                if (bracketDepth > MAX_FILTER_PAREN_DEPTH) {
                    throw new IllegalArgumentException("[external_knn] Vespa [filter] exceeds max bracket depth");
                }
            } else if (c == ']') {
                bracketDepth--;
                if (bracketDepth < 0) {
                    throw new IllegalArgumentException("[external_knn] Vespa [filter] has unbalanced closing bracket");
                }
            } else if (isAsciiIdentStart(c) && (i == 0 || isAsciiIdentPart(filter.charAt(i - 1)) == false)) {
                int end = i + 1;
                while (end < len && isAsciiIdentPart(filter.charAt(end))) {
                    end++;
                }
                // Identifiers immediately following '.' are Vespa struct subfield accesses (e.g. meta.select,
                // log.userQuery), never top-level YQL statements or operators.
                boolean isMemberAccess = i > 0 && filter.charAt(i - 1) == '.';
                if (isMemberAccess == false) {
                    String word = filter.substring(i, end).toLowerCase(Locale.ROOT);
                    if ("select".equals(word)) {
                        throw new IllegalArgumentException(
                            "[external_knn] Vespa [filter] must not embed disallowed operator [" + filter.substring(i, end) + "]"
                        );
                    }
                    if ("nearestneighbor".equals(word) || "userinput".equals(word) || "userquery".equals(word)) {
                        int lookahead = end;
                        while (lookahead < len && Character.isWhitespace(filter.charAt(lookahead))) {
                            lookahead++;
                        }
                        if (lookahead < len && filter.charAt(lookahead) == '(') {
                            throw new IllegalArgumentException(
                                "[external_knn] Vespa [filter] must not embed disallowed operator [" + filter.substring(i, end) + "]"
                            );
                        }
                    }
                }
            }
        }
        if (escaped) {
            throw new IllegalArgumentException("[external_knn] Vespa [filter] must not end with trailing escape");
        }
        if (inDoubleQuotes || inSingleQuotes) {
            throw new IllegalArgumentException("[external_knn] Vespa [filter] has unclosed quote");
        }
        if (parenDepth != 0) {
            throw new IllegalArgumentException("[external_knn] Vespa [filter] has unbalanced parentheses");
        }
        if (braceDepth != 0) {
            throw new IllegalArgumentException("[external_knn] Vespa [filter] has unbalanced braces");
        }
        if (bracketDepth != 0) {
            throw new IllegalArgumentException("[external_knn] Vespa [filter] has unbalanced brackets");
        }
    }

    private static boolean isAsciiIdentStart(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
    }

    private static boolean isAsciiIdentPart(char c) {
        return isAsciiIdentStart(c) || (c >= '0' && c <= '9');
    }

    @Override
    public String driverType() {
        return DRIVER_TYPE;
    }

    @Nullable
    public String rankingProfile() {
        return rankingProfile;
    }

    @Nullable
    public String queryTensor() {
        return queryTensor;
    }

    @Nullable
    public Integer exploreAdditionalHits() {
        return exploreAdditionalHits;
    }

    @Nullable
    public Boolean approximate() {
        return approximate;
    }

    @Nullable
    public String summary() {
        return summary;
    }

    @Nullable
    public String idField() {
        return idField;
    }

    @Nullable
    public Boolean idFromDocumentId() {
        return idFromDocumentId;
    }

    @Nullable
    public Boolean idFromMatchFeatures() {
        return idFromMatchFeatures;
    }

    @Nullable
    public VespaTargetHitsMode targetHitsMode() {
        return targetHitsMode;
    }

    @Nullable
    public ScoreNormalization scoreMode() {
        return scoreMode;
    }

    @Nullable
    public VespaVectorEncoding vectorEncoding() {
        return vectorEncoding;
    }

    @Nullable
    public Boolean softTimeout() {
        return softTimeout;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalString(rankingProfile);
        out.writeOptionalString(queryTensor);
        out.writeOptionalVInt(exploreAdditionalHits);
        out.writeOptionalBoolean(approximate);
        out.writeOptionalString(summary);
        out.writeOptionalString(idField);
        out.writeOptionalBoolean(idFromDocumentId);
        out.writeOptionalBoolean(idFromMatchFeatures);
        out.writeOptionalWriteable(targetHitsMode);
        out.writeOptionalWriteable(scoreMode);
        out.writeOptionalWriteable(vectorEncoding);
        out.writeOptionalBoolean(softTimeout);
    }

    @Override
    public void writeXContentFields(XContentBuilder builder, ToXContent.Params params) throws IOException {
        if (rankingProfile != null) {
            builder.field(RANKING_PROFILE_FIELD.getPreferredName(), rankingProfile);
        }
        if (queryTensor != null) {
            builder.field(QUERY_TENSOR_FIELD.getPreferredName(), queryTensor);
        }
        if (exploreAdditionalHits != null) {
            builder.field(EXPLORE_ADDITIONAL_HITS_FIELD.getPreferredName(), exploreAdditionalHits);
        }
        if (approximate != null) {
            builder.field(APPROXIMATE_FIELD.getPreferredName(), approximate);
        }
        if (summary != null) {
            builder.field(SUMMARY_FIELD.getPreferredName(), summary);
        }
        if (idField != null) {
            builder.field(ID_FIELD_FIELD.getPreferredName(), idField);
        }
        if (idFromDocumentId != null) {
            builder.field(ID_FROM_DOCUMENT_ID_FIELD.getPreferredName(), idFromDocumentId);
        }
        if (idFromMatchFeatures != null) {
            builder.field(ID_FROM_MATCH_FEATURES_FIELD.getPreferredName(), idFromMatchFeatures);
        }
        if (targetHitsMode != null) {
            builder.field(TARGET_HITS_MODE_FIELD.getPreferredName(), targetHitsMode.getValue());
        }
        if (scoreMode != null) {
            builder.field(SCORE_MODE_FIELD.getPreferredName(), scoreMode.getValue());
        }
        if (vectorEncoding != null) {
            builder.field(VECTOR_ENCODING_FIELD.getPreferredName(), vectorEncoding.getValue());
        }
        if (softTimeout != null) {
            builder.field(SOFT_TIMEOUT_FIELD.getPreferredName(), softTimeout);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof VespaQueryOptions other)) {
            return false;
        }
        return Objects.equals(rankingProfile, other.rankingProfile)
            && Objects.equals(queryTensor, other.queryTensor)
            && Objects.equals(exploreAdditionalHits, other.exploreAdditionalHits)
            && Objects.equals(approximate, other.approximate)
            && Objects.equals(summary, other.summary)
            && Objects.equals(idField, other.idField)
            && Objects.equals(idFromDocumentId, other.idFromDocumentId)
            && Objects.equals(idFromMatchFeatures, other.idFromMatchFeatures)
            && targetHitsMode == other.targetHitsMode
            && scoreMode == other.scoreMode
            && vectorEncoding == other.vectorEncoding
            && Objects.equals(softTimeout, other.softTimeout);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            rankingProfile,
            queryTensor,
            exploreAdditionalHits,
            approximate,
            summary,
            idField,
            idFromDocumentId,
            idFromMatchFeatures,
            targetHitsMode,
            scoreMode,
            vectorEncoding,
            softTimeout
        );
    }
}
