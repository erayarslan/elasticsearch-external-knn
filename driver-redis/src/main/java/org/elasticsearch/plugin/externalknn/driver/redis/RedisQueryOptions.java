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

package org.elasticsearch.plugin.externalknn.driver.redis;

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
import java.util.Locale;
import java.util.Objects;

/**
 * Strongly-typed Redis-specific query options parsed from {@code "redis": { ... }} inside {@code external_knn}.
 */
public final class RedisQueryOptions implements DriverQueryOptions {

    public static final String DRIVER_TYPE = "redis";
    public static final String DEFAULT_FILTER = "*";
    public static final int MIN_EF_RUNTIME = 1;
    public static final int MAX_EF_RUNTIME = 100_000;
    public static final int MAX_FILTER_PAREN_DEPTH = 16;

    public static final ParseField EF_RUNTIME_FIELD = new ParseField("ef_runtime");
    public static final ParseField HYBRID_POLICY_FIELD = new ParseField("hybrid_policy");
    public static final ParseField KEY_ID_PREFIX_FIELD = new ParseField("key_id_prefix");

    public static final RedisQueryOptions EMPTY = new RedisQueryOptions(null, null, null);

    @Nullable
    private final Integer efRuntime;
    @Nullable
    private final RedisHybridPolicy hybridPolicy;
    @Nullable
    private final String keyIdPrefix;

    public RedisQueryOptions(
        @Nullable Integer efRuntime,
        @Nullable RedisHybridPolicy hybridPolicy,
        @Nullable String keyIdPrefix
    ) {
        if (efRuntime != null && (efRuntime < MIN_EF_RUNTIME || efRuntime > MAX_EF_RUNTIME)) {
            throw new IllegalArgumentException(
                "[redis.ef_runtime] must be between [" + MIN_EF_RUNTIME + "] and [" + MAX_EF_RUNTIME + "], got [" + efRuntime + "]"
            );
        }
        String normalizedPrefix = (keyIdPrefix != null && keyIdPrefix.isBlank() == false) ? keyIdPrefix : null;
        if (normalizedPrefix != null) {
            QueryValidation.validateOptionalBoundedString("redis.key_id_prefix", normalizedPrefix);
        }
        this.efRuntime = efRuntime;
        this.hybridPolicy = hybridPolicy;
        this.keyIdPrefix = normalizedPrefix;
    }

    public static RedisQueryOptions readFrom(StreamInput in) throws IOException {
        Integer efRuntime = in.readOptionalVInt();
        RedisHybridPolicy hybridPolicy = in.readOptionalWriteable(RedisHybridPolicy::readFrom);
        String keyIdPrefix = in.readOptionalString();
        return new RedisQueryOptions(efRuntime, hybridPolicy, keyIdPrefix);
    }

    public static RedisQueryOptions fromXContent(XContentParser parser) throws IOException {
        Integer efRuntime = null;
        RedisHybridPolicy hybridPolicy = null;
        String keyIdPrefix = null;

        XContentParser.Token token;
        String currentFieldName = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            } else if (token == XContentParser.Token.VALUE_NULL) {
                if (EF_RUNTIME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    efRuntime = null;
                } else if (HYBRID_POLICY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    hybridPolicy = null;
                } else if (KEY_ID_PREFIX_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    keyIdPrefix = null;
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[external_knn.redis] unknown field [" + currentFieldName + "]"
                    );
                }
            } else if (token.isValue()) {
                if (EF_RUNTIME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token != XContentParser.Token.VALUE_NUMBER) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[external_knn.redis] [ef_runtime] must be an integer, got [" + token + "]"
                        );
                    }
                    efRuntime = parser.intValue(false);
                } else if (HYBRID_POLICY_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token != XContentParser.Token.VALUE_STRING) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[external_knn.redis] [hybrid_policy] must be a string, got [" + token + "]"
                        );
                    }
                    try {
                        hybridPolicy = RedisHybridPolicy.fromString(parser.text());
                    } catch (IllegalArgumentException ex) {
                        throw new ParsingException(parser.getTokenLocation(), "[external_knn.redis] " + ex.getMessage(), ex);
                    }
                } else if (KEY_ID_PREFIX_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    if (token != XContentParser.Token.VALUE_STRING) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            "[external_knn.redis] [key_id_prefix] must be a string, got [" + token + "]"
                        );
                    }
                    keyIdPrefix = parser.text();
                } else {
                    throw new ParsingException(
                        parser.getTokenLocation(),
                        "[external_knn.redis] unknown field [" + currentFieldName + "]"
                    );
                }
            } else {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    "[external_knn.redis] unexpected token [" + token + "] for field [" + currentFieldName + "]"
                );
            }
        }
        return new RedisQueryOptions(efRuntime, hybridPolicy, keyIdPrefix);
    }

    @Override
    public String driverType() {
        return DRIVER_TYPE;
    }

    @Nullable
    public Integer efRuntime() {
        return efRuntime;
    }

    @Nullable
    public RedisHybridPolicy hybridPolicy() {
        return hybridPolicy;
    }

    @Nullable
    public String keyIdPrefix() {
        return keyIdPrefix;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalVInt(efRuntime);
        out.writeOptionalWriteable(hybridPolicy);
        out.writeOptionalString(keyIdPrefix);
    }

    @Override
    public void writeXContentFields(XContentBuilder builder, ToXContent.Params params) throws IOException {
        if (efRuntime != null) {
            builder.field(EF_RUNTIME_FIELD.getPreferredName(), efRuntime);
        }
        if (hybridPolicy != null) {
            builder.field(HYBRID_POLICY_FIELD.getPreferredName(), hybridPolicy.getValue());
        }
        if (keyIdPrefix != null) {
            builder.field(KEY_ID_PREFIX_FIELD.getPreferredName(), keyIdPrefix);
        }
    }

    /**
     * Validates a RediSearch pre-filter against control characters, unbalanced parentheses/braces/ranges,
     * excessive nesting depth, reserved {@code $vec} parameter references, and any {@code =>} KNN
     * clause breakout attempts.
     */
    public static void validateRedisFilter(String filter) {
        if (filter == null || filter.isBlank()) {
            throw new IllegalArgumentException("[external_knn] Redis [filter] must not be blank");
        }
        if (filter.length() > QueryValidation.MAX_FILTER_LENGTH) {
            throw new IllegalArgumentException(
                "[external_knn] Redis [filter] exceeds max length [" + QueryValidation.MAX_FILTER_LENGTH + "]"
            );
        }
        int parenDepth = 0;
        boolean inDoubleQuotes = false;
        boolean inBraces = false;
        boolean inTagWildcard = false;
        boolean inBrackets = false;
        boolean escaped = false;
        int len = filter.length();
        for (int i = 0; i < len; i++) {
            char c = filter.charAt(i);
            if (c < 0x20 || c == 0x7f) {
                throw new IllegalArgumentException("[external_knn] Redis [filter] must not contain control characters");
            }
            if (c == '=' && i + 1 < len && filter.charAt(i + 1) == '>') {
                throw new IllegalArgumentException("[external_knn] Redis [filter] must not contain '=>'");
            }
            if (escaped) {
                escaped = false;
                continue;
            }
            if (c == '\\') {
                escaped = true;
                continue;
            }
            if (c == '$' && i + 3 < len && filter.substring(i, i + 4).toLowerCase(Locale.ROOT).equals("$vec")) {
                boolean boundary = (i + 4 == len) || isAsciiWordChar(filter.charAt(i + 4)) == false;
                if (boundary) {
                    throw new IllegalArgumentException("[external_knn] Redis [filter] must not reference reserved [$vec]");
                }
            }
            if (inTagWildcard) {
                if (c == '\'') {
                    inTagWildcard = false;
                } else if (c == '(' || c == ')' || c == '[' || c == ']' || c == '{' || c == '}' || c == '"') {
                    throw new IllegalArgumentException(
                        "[external_knn] Redis [filter] contains disallowed unescaped character inside tag wildcard w'...'"
                    );
                }
                continue;
            }
            if (inBraces) {
                if (c == '}') {
                    inBraces = false;
                } else if (c == '{') {
                    throw new IllegalArgumentException("[external_knn] Redis [filter] must not contain nested unescaped '{'");
                } else if ((c == 'w' || c == 'W') && i + 1 < len && filter.charAt(i + 1) == '\'') {
                    char prev = i > 0 ? filter.charAt(i - 1) : '{';
                    if (prev == '{' || prev == '|' || Character.isWhitespace(prev)) {
                        inTagWildcard = true;
                        i++;
                        continue;
                    }
                    throw new IllegalArgumentException("[external_knn] Redis [filter] must escape quotes inside '{...}'");
                } else if (c == '"' || c == '\'') {
                    throw new IllegalArgumentException("[external_knn] Redis [filter] must escape quotes inside '{...}'");
                } else if (c == '(' || c == ')') {
                    throw new IllegalArgumentException("[external_knn] Redis [filter] must escape parentheses inside '{...}'");
                }
                continue;
            }
            if (inBrackets) {
                if (c == ']') {
                    inBrackets = false;
                } else if (c == '[') {
                    throw new IllegalArgumentException("[external_knn] Redis [filter] must not contain nested unescaped '['");
                } else if (c == '"' || c == '\'' || c == '{' || c == '}' || c == ')') {
                    throw new IllegalArgumentException("[external_knn] Redis [filter] contains disallowed unescaped character inside '[...]'");
                }
                continue;
            }
            if (inDoubleQuotes) {
                if (c == '"') {
                    inDoubleQuotes = false;
                }
                continue;
            }
            if (c == '"') {
                inDoubleQuotes = true;
            } else if (c == '{') {
                inBraces = true;
            } else if (c == '}') {
                throw new IllegalArgumentException("[external_knn] Redis [filter] has unbalanced closing brace");
            } else if (c == '[') {
                inBrackets = true;
            } else if (c == ']') {
                throw new IllegalArgumentException("[external_knn] Redis [filter] has unbalanced closing bracket");
            } else if (c == '(') {
                parenDepth++;
                if (parenDepth > MAX_FILTER_PAREN_DEPTH) {
                    throw new IllegalArgumentException(
                        "[external_knn] Redis [filter] exceeds max parenthesis depth [" + MAX_FILTER_PAREN_DEPTH + "]"
                    );
                }
            } else if (c == ')') {
                parenDepth--;
                if (parenDepth < 0) {
                    throw new IllegalArgumentException("[external_knn] Redis [filter] has unbalanced closing parenthesis");
                }
            }
        }
        if (escaped) {
            throw new IllegalArgumentException("[external_knn] Redis [filter] must not end with trailing escape");
        }
        if (inDoubleQuotes || inTagWildcard) {
            throw new IllegalArgumentException("[external_knn] Redis [filter] has unclosed quote");
        }
        if (inBraces) {
            throw new IllegalArgumentException("[external_knn] Redis [filter] has unclosed brace");
        }
        if (inBrackets) {
            throw new IllegalArgumentException("[external_knn] Redis [filter] has unclosed bracket");
        }
        if (parenDepth != 0) {
            throw new IllegalArgumentException("[external_knn] Redis [filter] has unbalanced parentheses");
        }
    }

    private static boolean isAsciiWordChar(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RedisQueryOptions other)) {
            return false;
        }
        return Objects.equals(efRuntime, other.efRuntime)
            && hybridPolicy == other.hybridPolicy
            && Objects.equals(keyIdPrefix, other.keyIdPrefix);
    }

    @Override
    public int hashCode() {
        return Objects.hash(efRuntime, hybridPolicy, keyIdPrefix);
    }
}
