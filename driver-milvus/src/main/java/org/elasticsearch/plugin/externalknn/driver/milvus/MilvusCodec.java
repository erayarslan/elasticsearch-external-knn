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

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

/**
 * Encodes Milvus v2 REST {@code POST /v2/vectordb/entities/search} JSON requests and streams
 * JSON responses directly into primitive {@link KnnHitList} arrays using Elasticsearch's built-in
 * {@link XContentParser} (zero third-party JSON dependencies).
 */
public final class MilvusCodec {

    private static final Logger logger = LogManager.getLogger(MilvusCodec.class);
    private static final int MAX_SANITIZED_ERROR_CHARS = 256;

    public static final int MAX_RESPONSE_BYTES = 16 * 1024 * 1024; // 16 MiB
    public static final int MAX_ERROR_BODY_BYTES = 4096;
    private static final int MAX_ERROR_SNIPPET_CHARS = 256;

    private MilvusCodec() {}

    /**
     * Serializes a Milvus v2 REST {@code /v2/vectordb/entities/search} JSON request body.
     */
    public static byte[] buildSearchRequestJson(
        String collectionName,
        @Nullable String dbName,
        String annsField,
        float[] vector,
        String idField,
        int k,
        @Nullable String filterExpr,
        DistanceMetric metric,
        @Nullable Integer ef,
        @Nullable Integer nprobe,
        @Nullable Float radius,
        @Nullable Float rangeFilter,
        @Nullable List<String> partitionNames,
        @Nullable String consistencyLevel,
        boolean idFromPrimaryKey
    ) throws IOException {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.startObject();
            builder.field("collectionName", collectionName);
            if (dbName != null && dbName.isBlank() == false) {
                builder.field("dbName", dbName);
            }
            builder.startArray("data");
            builder.startArray();
            for (float v : vector) {
                builder.value(v);
            }
            builder.endArray();
            builder.endArray();
            builder.field("annsField", annsField);
            builder.field("limit", k);

            if (idFromPrimaryKey == false) {
                builder.startArray("outputFields").value(idField).endArray();
            }
            if (filterExpr != null && filterExpr.isBlank() == false) {
                builder.field("filter", filterExpr);
            }
            if (partitionNames != null && partitionNames.isEmpty() == false) {
                builder.stringListField("partitionNames", partitionNames);
            }
            if (consistencyLevel != null && consistencyLevel.isBlank() == false) {
                builder.field("consistencyLevel", consistencyLevel);
            }

            builder.startObject("searchParams");
            builder.field("metricType", MilvusScoreConverter.toMilvusMetricType(metric));
            if (ef != null || nprobe != null || radius != null || rangeFilter != null) {
                builder.startObject("params");
                if (ef != null) {
                    builder.field("ef", ef.intValue());
                }
                if (nprobe != null) {
                    builder.field("nprobe", nprobe.intValue());
                }
                if (radius != null) {
                    builder.field("radius", radius.floatValue());
                }
                if (rangeFilter != null) {
                    builder.field("range_filter", rangeFilter.floatValue());
                }
                builder.endObject();
            }
            builder.endObject();

            builder.endObject();
            return BytesReference.toBytes(BytesReference.bytes(builder));
        }
    }

    public static String sanitizeErrorSnippet(@Nullable byte[] bodyBytes) {
        if (bodyBytes == null || bodyBytes.length == 0) {
            return "";
        }
        String decoded = new String(bodyBytes, 0, Math.min(bodyBytes.length, MAX_ERROR_BODY_BYTES), StandardCharsets.UTF_8);
        int len = Math.min(decoded.length(), MAX_ERROR_SNIPPET_CHARS);
        StringBuilder sb = new StringBuilder(len);
        for (int i = 0; i < len; i++) {
            char c = decoded.charAt(i);
            sb.append((c < 0x20 || c > 0x7E) ? ' ' : c);
        }
        return sb.toString().trim();
    }

    /**
     * Streams a Milvus v2 REST {@code /v2/vectordb/entities/search} JSON response directly into
     * primitive {@link KnnHitList} arrays, converting raw Milvus distances via
     * {@link MilvusScoreConverter#toElasticsearchScore}.
     */
    public static KnnHitList parseSearchResponse(
        byte[] responseBytes,
        String idField,
        int maxHits,
        boolean idFromPrimaryKey,
        DistanceMetric metric
    ) throws MilvusProtocolException {
        if (responseBytes == null || responseBytes.length == 0) {
            throw new MilvusProtocolException("Empty JSON response body from Milvus");
        }
        if (responseBytes.length > MAX_RESPONSE_BYTES) {
            throw new MilvusProtocolException("Milvus response exceeds maximum size [" + MAX_RESPONSE_BYTES + "] bytes");
        }
        if (maxHits < 1) {
            throw new IllegalArgumentException("maxHits must be >= 1, got [" + maxHits + "]");
        }

        int initialCap = Math.min(maxHits, 256);
        long[] ids = new long[initialCap];
        float[] scores = new float[initialCap];
        int hitCount = 0;
        int skippedCount = 0;

        boolean sawCode = false;
        int code = 0;
        String errorMessage = null;
        boolean sawData = false;
        boolean dataInvalidType = false;

        try (
            XContentParser parser = XContentType.JSON.xContent()
                .createParser(XContentParserConfiguration.EMPTY, responseBytes)
        ) {
            XContentParser.Token token = parser.nextToken();
            if (token != XContentParser.Token.START_OBJECT) {
                throw new MilvusProtocolException("Expected JSON object from Milvus, got [" + token + "]");
            }
            String topField = null;
            while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
                if (token == XContentParser.Token.FIELD_NAME) {
                    topField = parser.currentName();
                } else if ("code".equals(topField)) {
                    if (token != XContentParser.Token.VALUE_NUMBER
                        || parser.numberType() != XContentParser.NumberType.INT) {
                        throw new MilvusProtocolException("Milvus response [code] must be an integer, got [" + token + "]");
                    }
                    sawCode = true;
                    code = parser.intValue(false);
                } else if ("message".equals(topField) && token == XContentParser.Token.VALUE_STRING) {
                    errorMessage = parser.text();
                } else if ("data".equals(topField)) {
                    sawData = true;
                    if (token == XContentParser.Token.START_ARRAY) {
                        HitBuffer hb = new HitBuffer(ids, scores, hitCount, skippedCount);
                        parseHitsArray(parser, idField, maxHits, idFromPrimaryKey, metric, hb);
                        ids = hb.ids;
                        scores = hb.scores;
                        hitCount = hb.count;
                        skippedCount = hb.skipped;
                    } else if (token == XContentParser.Token.VALUE_NULL) {
                        // Go's encoding/json emits "data": null for nil slices on zero-hit searches.
                    } else {
                        dataInvalidType = true;
                        parser.skipChildren();
                    }
                } else {
                    parser.skipChildren();
                }
            }
        } catch (MilvusProtocolException ex) {
            throw ex;
        } catch (IOException | RuntimeException ex) {
            throw new MilvusProtocolException("Failed to parse Milvus JSON response: " + ex.getMessage(), ex);
        }

        if (sawCode && code != 0) {
            String msg = errorMessage != null && errorMessage.isBlank() == false
                ? sanitizeErrorText(errorMessage)
                : ("code=" + code);
            throw new MilvusProtocolException("Milvus search returned error code [" + code + "]: " + msg);
        }
        if (sawData == false && sawCode == false) {
            throw new MilvusProtocolException("Malformed Milvus JSON response: missing [code] and [data]");
        }
        if (dataInvalidType) {
            throw new MilvusProtocolException("Malformed Milvus JSON response: expected array for [data]");
        }
        if (skippedCount > 0) {
            logger.warn(
                "Milvus response discarded [{}] hit(s) missing required ID field [{}] or finite distance (id_from_primary_key={})",
                skippedCount,
                idField,
                idFromPrimaryKey
            );
        }
        if (hitCount == 0) {
            return KnnHitList.EMPTY;
        }
        return new KnnHitList(ids, scores, hitCount);
    }

    private static final class HitBuffer {
        long[] ids;
        float[] scores;
        int count;
        int skipped;

        HitBuffer(long[] ids, float[] scores, int count, int skipped) {
            this.ids = ids;
            this.scores = scores;
            this.count = count;
            this.skipped = skipped;
        }
    }

    private static void parseHitsArray(
        XContentParser parser,
        String idField,
        int maxHits,
        boolean idFromPrimaryKey,
        DistanceMetric metric,
        HitBuffer hb
    ) throws IOException {
        XContentParser.Token token;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_ARRAY) {
            if (token == XContentParser.Token.START_OBJECT) {
                if (hb.count >= maxHits) {
                    parser.skipChildren();
                    continue;
                }
                parseSingleHit(parser, idField, maxHits, idFromPrimaryKey, metric, hb);
            } else {
                parser.skipChildren();
            }
        }
    }

    private static void parseSingleHit(
        XContentParser parser,
        String idField,
        int maxHits,
        boolean idFromPrimaryKey,
        DistanceMetric metric,
        HitBuffer hb
    ) throws IOException {
        long selectedId = -1L;
        boolean hasSelectedId = false;
        double rawDistance = Double.NaN;
        String targetField = idFromPrimaryKey ? "id" : idField;

        XContentParser.Token token;
        String field = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                field = parser.currentName();
            } else if (targetField.equals(field)) {
                selectedId = parseStrictNonNegativeLong(parser, token, targetField);
                hasSelectedId = true;
            } else if ("distance".equals(field) && token == XContentParser.Token.VALUE_NUMBER) {
                rawDistance = parser.doubleValue();
            } else {
                parser.skipChildren();
            }
        }

        if (hasSelectedId == false || Double.isFinite(rawDistance) == false || hb.count >= maxHits) {
            if (hasSelectedId == false || Double.isFinite(rawDistance) == false) {
                hb.skipped++;
            }
            return;
        }
        float esScore = MilvusScoreConverter.toElasticsearchScore(metric, rawDistance);
        if (hb.count == hb.ids.length) {
            int newCap = Math.min(maxHits, Math.max(hb.ids.length * 2, hb.count + 1));
            hb.ids = Arrays.copyOf(hb.ids, newCap);
            hb.scores = Arrays.copyOf(hb.scores, newCap);
        }
        hb.ids[hb.count] = selectedId;
        hb.scores[hb.count] = esScore;
        hb.count++;
    }

    private static long parseStrictNonNegativeLong(XContentParser parser, XContentParser.Token token, String fieldLabel)
        throws IOException {
        if (token == XContentParser.Token.VALUE_NUMBER) {
            XContentParser.NumberType nt = parser.numberType();
            if (nt == XContentParser.NumberType.INT || nt == XContentParser.NumberType.LONG) {
                long v = parser.longValue(false);
                if (v < 0L) {
                    throw new MilvusProtocolException("Milvus field [" + fieldLabel + "] must be non-negative long, got [" + v + "]");
                }
                return v;
            }
            if (nt == XContentParser.NumberType.BIG_INTEGER) {
                throw new MilvusProtocolException("Milvus field [" + fieldLabel + "] exceeds signed 64-bit long range");
            }
            throw new MilvusProtocolException(
                "Milvus field [" + fieldLabel + "] must be an exact integer (got floating-point number)"
            );
        }
        if (token == XContentParser.Token.VALUE_STRING) {
            String raw = parser.text();
            long parsed = parseDecimalNonNegativeLong(raw != null ? raw.trim() : null);
            if (parsed < 0L) {
                throw new MilvusProtocolException(
                    "Milvus field ["
                        + fieldLabel
                        + "] contains non-numeric or negative ID ["
                        + sanitizeErrorText(raw)
                        + "] (for VarChar/UUID primary keys, set milvus.id_from_primary_key=false)"
                );
            }
            return parsed;
        }
        parser.skipChildren();
        throw new MilvusProtocolException("Milvus field [" + fieldLabel + "] must be an integer or numeric string, got [" + token + "]");
    }

    private static String sanitizeErrorText(@Nullable String raw) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        int len = Math.min(raw.length(), MAX_SANITIZED_ERROR_CHARS);
        StringBuilder sb = new StringBuilder(len);
        for (int i = 0; i < len; i++) {
            char c = raw.charAt(i);
            sb.append((c >= 0x20 && c <= 0x7E) ? c : ' ');
        }
        return sb.toString().trim();
    }

    private static long parseDecimalNonNegativeLong(String s) {
        if (s == null || s.isEmpty() || s.length() > 19) {
            return -1L;
        }
        long val = 0L;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return -1L;
            }
            int digit = c - '0';
            if (val > (Long.MAX_VALUE - digit) / 10L) {
                return -1L;
            }
            val = val * 10L + digit;
        }
        return val;
    }
}
