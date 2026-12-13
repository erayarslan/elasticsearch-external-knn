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

/**
 * Shared validation constants and helpers for {@code external_knn} queries, providers, and drivers.
 */
public final class QueryValidation {

    public static final String SHARD_ID_PLACEHOLDER = "{shard_id}";

    public static final int DEFAULT_K = 1000;
    public static final int MIN_K = 1;
    public static final int MAX_K = 10_000;
    public static final int MAX_VECTOR_DIMS = 4096;
    public static final int MAX_IDENTIFIER_LENGTH = 256;
    public static final int MAX_PROVIDER_NAME_LENGTH = 64;
    public static final int MAX_FILTER_LENGTH = 4096;
    public static final int MAX_CLAUSES_PER_REQUEST = 32;

    private QueryValidation() {}

    public static boolean hasShardIdPlaceholder(String value) {
        return value != null && value.contains(SHARD_ID_PLACEHOLDER);
    }

    public static String resolveShardIdTemplate(String template, int shardId) {
        if (shardId < 0) {
            throw new IllegalArgumentException("shardId must be non-negative, got [" + shardId + "]");
        }
        if (hasShardIdPlaceholder(template) == false) {
            return template;
        }
        return template.replace(SHARD_ID_PLACEHOLDER, Integer.toString(shardId));
    }

    public static void validateProviderName(String fieldName, String value) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException("[" + fieldName + "] must not be null or empty");
        }
        if (value.length() > MAX_PROVIDER_NAME_LENGTH) {
            throw new IllegalArgumentException(
                "[" + fieldName + "] exceeds max length [" + MAX_PROVIDER_NAME_LENGTH + "]"
            );
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean allowed = (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9')
                || c == '_'
                || c == '-';
            if (allowed == false) {
                throw new IllegalArgumentException(
                    "[" + fieldName + "] contains invalid character [" + c + "] (allowed: [a-zA-Z0-9_-])"
                );
            }
        }
    }

    public static void validateIdentifier(String fieldName, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("[" + fieldName + "] must not be null or blank");
        }
        if (value.length() > MAX_IDENTIFIER_LENGTH) {
            throw new IllegalArgumentException("[" + fieldName + "] exceeds max length [" + MAX_IDENTIFIER_LENGTH + "]");
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean allowed = (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9')
                || c == '_'
                || c == '-'
                || c == ':'
                || c == '.'
                || c == '*';
            if (allowed == false) {
                throw new IllegalArgumentException("[" + fieldName + "] contains invalid character [" + c + "]");
            }
        }
    }

    /**
     * Validates an index/schema name that may contain {@value #SHARD_ID_PLACEHOLDER} placeholders.
     */
    public static void validateIndexTemplate(String fieldName, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("[" + fieldName + "] must not be null or blank");
        }
        if (value.length() > MAX_IDENTIFIER_LENGTH) {
            throw new IllegalArgumentException("[" + fieldName + "] exceeds max length [" + MAX_IDENTIFIER_LENGTH + "]");
        }
        int len = value.length();
        int i = 0;
        while (i < len) {
            char c = value.charAt(i);
            if (c == '{') {
                if (value.startsWith(SHARD_ID_PLACEHOLDER, i) == false) {
                    throw new IllegalArgumentException(
                        "[" + fieldName + "] only supports [" + SHARD_ID_PLACEHOLDER + "] template placeholder"
                    );
                }
                i += SHARD_ID_PLACEHOLDER.length();
                continue;
            }
            if (isAllowedIdentifierChar(c) == false) {
                throw new IllegalArgumentException("[" + fieldName + "] contains invalid character [" + c + "]");
            }
            i++;
        }
    }

    private static boolean isAllowedIdentifierChar(char c) {
        return (c >= 'a' && c <= 'z')
            || (c >= 'A' && c <= 'Z')
            || (c >= '0' && c <= '9')
            || c == '_'
            || c == '-'
            || c == ':'
            || c == '.'
            || c == '*';
    }

    public static void validateOptionalBoundedString(String fieldName, String value) {
        if (value.length() > MAX_IDENTIFIER_LENGTH) {
            throw new IllegalArgumentException("[" + fieldName + "] exceeds max length [" + MAX_IDENTIFIER_LENGTH + "]");
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c <= 0x20 || c == 0x7f) {
                throw new IllegalArgumentException("[" + fieldName + "] must not contain whitespace or control characters");
            }
        }
    }

    public static void validateBasicFilter(String fieldName, String value) {
        if (value == null) {
            return;
        }
        if (value.length() > MAX_FILTER_LENGTH) {
            throw new IllegalArgumentException("[" + fieldName + "] exceeds maximum length [" + MAX_FILTER_LENGTH + "]");
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c == 0x7f) {
                throw new IllegalArgumentException("[" + fieldName + "] must not contain control characters");
            }
        }
    }

    public static void validateVector(float[] vector) {
        if (vector == null || vector.length == 0) {
            throw new IllegalArgumentException("[vector] must not be null or empty");
        }
        if (vector.length > MAX_VECTOR_DIMS) {
            throw new IllegalArgumentException("[vector] dimensions [" + vector.length + "] exceed maximum [" + MAX_VECTOR_DIMS + "]");
        }
        for (int i = 0; i < vector.length; i++) {
            if (Float.isFinite(vector[i]) == false) {
                throw new IllegalArgumentException("[vector] contains non-finite value at index [" + i + "]");
            }
        }
    }
}
