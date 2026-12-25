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

/**
 * Encodes Qdrant {@code POST /collections/{collection}/points/query} JSON requests and streams
 * Qdrant JSON responses directly into primitive {@link KnnHitList} arrays using Elasticsearch's
 * built-in {@link XContentParser} (zero third-party JSON dependencies).
 */
public final class QdrantCodec {

    private static final Logger logger = LogManager.getLogger(QdrantCodec.class);
    private static final int MAX_SANITIZED_ERROR_CHARS = 256;

    public static final int MAX_RESPONSE_BYTES = 16 * 1024 * 1024; // 16 MiB
    public static final int MAX_ERROR_BODY_BYTES = 4096;
    private static final int MAX_ERROR_SNIPPET_CHARS = 256;

    private QdrantCodec() {}

    /**
     * Serializes a Qdrant {@code /points/query} JSON request body.
     */
    public static byte[] buildQueryRequestJson(
        String vectorField,
        boolean usingDefaultVector,
        float[] vector,
        String idField,
        int k,
        @Nullable String filterJson,
        @Nullable Integer hnswEf,
        @Nullable Boolean exact,
        @Nullable Boolean indexedOnly,
        @Nullable Float scoreThreshold,
        @Nullable String shardKey,
        boolean idFromPointId
    ) throws IOException {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.startObject();
            builder.startArray("query");
            for (float v : vector) {
                builder.value(v);
            }
            builder.endArray();
            if (usingDefaultVector == false) {
                builder.field("using", vectorField);
            }
            builder.field("limit", k);
            if (idFromPointId) {
                builder.field("with_payload", false);
            } else {
                builder.startObject("with_payload");
                builder.startArray("include").value(idField).endArray();
                builder.endObject();
            }
            builder.field("with_vector", false);

            if (hnswEf != null || exact != null || indexedOnly != null) {
                builder.startObject("params");
                if (hnswEf != null) {
                    builder.field("hnsw_ef", hnswEf.intValue());
                }
                if (exact != null) {
                    builder.field("exact", exact.booleanValue());
                }
                if (indexedOnly != null) {
                    builder.field("indexed_only", indexedOnly.booleanValue());
                }
                builder.endObject();
            }
            if (scoreThreshold != null) {
                builder.field("score_threshold", scoreThreshold.floatValue());
            }
            if (shardKey != null && shardKey.isBlank() == false) {
                builder.field("shard_key", shardKey.trim());
            }
            if (filterJson != null && filterJson.isBlank() == false) {
                builder.field("filter");
                writeValidatedJsonObject(builder, filterJson);
            }
            builder.endObject();
            return BytesReference.toBytes(BytesReference.bytes(builder));
        }
    }

    private static void writeValidatedJsonObject(XContentBuilder builder, String json) throws IOException {
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            XContentParser.Token first = parser.nextToken();
            if (first != XContentParser.Token.START_OBJECT) {
                throw new IllegalArgumentException("Qdrant filter must be a JSON object, got [" + first + "]");
            }
            builder.copyCurrentStructure(parser);
            if (parser.nextToken() != null) {
                throw new IllegalArgumentException("Qdrant filter contains trailing JSON tokens");
            }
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
     * Streams a Qdrant {@code /points/query} JSON response directly into primitive {@link KnnHitList}
     * arrays, converting raw Qdrant scores via {@link QdrantScoreConverter#toElasticsearchScore}.
     */
    public static KnnHitList parseQueryResponse(
        byte[] responseBytes,
        String idField,
        int maxHits,
        boolean idFromPointId,
        DistanceMetric metric
    ) throws QdrantProtocolException {
        if (responseBytes == null || responseBytes.length == 0) {
            throw new QdrantProtocolException("Empty JSON response body from Qdrant");
        }
        if (responseBytes.length > MAX_RESPONSE_BYTES) {
            throw new QdrantProtocolException("Qdrant response exceeds maximum size [" + MAX_RESPONSE_BYTES + "] bytes");
        }
        if (maxHits < 1) {
            throw new IllegalArgumentException("maxHits must be >= 1, got [" + maxHits + "]");
        }

        int initialCap = Math.min(maxHits, 256);
        long[] ids = new long[initialCap];
        float[] scores = new float[initialCap];
        int hitCount = 0;
        int skippedCount = 0;

        boolean sawResult = false;
        boolean invalidResultType = false;
        String errorStatus = null;

        try (
            XContentParser parser = XContentType.JSON.xContent()
                .createParser(XContentParserConfiguration.EMPTY, responseBytes)
        ) {
            XContentParser.Token token = parser.nextToken();
            if (token != XContentParser.Token.START_OBJECT) {
                throw new QdrantProtocolException("Expected JSON object from Qdrant, got [" + token + "]");
            }
            String topField = null;
            while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
                if (token == XContentParser.Token.FIELD_NAME) {
                    topField = parser.currentName();
                } else if ("status".equals(topField)) {
                    if (token == XContentParser.Token.VALUE_STRING) {
                        String st = parser.text();
                        if ("ok".equalsIgnoreCase(st) == false) {
                            errorStatus = st.isEmpty() ? "unknown Qdrant error" : st;
                        }
                    } else if (token == XContentParser.Token.START_OBJECT) {
                        errorStatus = parseStatusErrorObject(parser);
                    } else {
                        errorStatus = "unexpected Qdrant status token [" + token + "]";
                        parser.skipChildren();
                    }
                } else if ("result".equals(topField)) {
                    sawResult = true;
                    if (token == XContentParser.Token.START_OBJECT) {
                        // Qdrant /points/query returns { "result": { "points": [ ... ] } }
                        String resField = null;
                        boolean sawPoints = false;
                        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
                            if (token == XContentParser.Token.FIELD_NAME) {
                                resField = parser.currentName();
                            } else if ("points".equals(resField)) {
                                sawPoints = true;
                                if (token == XContentParser.Token.START_ARRAY) {
                                    HitBuffer hb = new HitBuffer(ids, scores, hitCount, skippedCount);
                                    parsePointsArray(parser, idField, maxHits, idFromPointId, metric, hb);
                                    ids = hb.ids;
                                    scores = hb.scores;
                                    hitCount = hb.count;
                                    skippedCount = hb.skipped;
                                } else {
                                    invalidResultType = true;
                                    parser.skipChildren();
                                }
                            } else {
                                parser.skipChildren();
                            }
                        }
                        if (sawPoints == false) {
                            invalidResultType = true;
                        }
                    } else if (token == XContentParser.Token.START_ARRAY) {
                        // Also accept flat array { "result": [ ... ] } (/points/search compatibility)
                        HitBuffer hb = new HitBuffer(ids, scores, hitCount, skippedCount);
                        parsePointsArray(parser, idField, maxHits, idFromPointId, metric, hb);
                        ids = hb.ids;
                        scores = hb.scores;
                        hitCount = hb.count;
                        skippedCount = hb.skipped;
                    } else {
                        invalidResultType = true;
                        parser.skipChildren();
                    }
                } else {
                    parser.skipChildren();
                }
            }
        } catch (QdrantProtocolException ex) {
            throw ex;
        } catch (IOException | RuntimeException ex) {
            throw new QdrantProtocolException("Failed to parse Qdrant JSON response: " + ex.getMessage(), ex);
        }

        if (errorStatus != null && errorStatus.isEmpty() == false) {
            throw new QdrantProtocolException("Qdrant query returned error status: " + sanitizeErrorText(errorStatus));
        }
        if (sawResult == false || invalidResultType) {
            throw new QdrantProtocolException("Malformed Qdrant JSON response: missing or invalid [result]");
        }
        if (skippedCount > 0) {
            logger.warn(
                "Qdrant response discarded [{}] hit(s) missing required ID field [{}] or score (id_from_point_id={})",
                skippedCount,
                idField,
                idFromPointId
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

    private static void parsePointsArray(
        XContentParser parser,
        String idField,
        int maxHits,
        boolean idFromPointId,
        DistanceMetric metric,
        HitBuffer out
    ) throws IOException {
        XContentParser.Token token;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_ARRAY) {
            if (token != XContentParser.Token.START_OBJECT) {
                parser.skipChildren();
                continue;
            }
            if (out.count >= maxHits) {
                parser.skipChildren();
                continue;
            }
            ParsedPoint pt = parsePoint(parser, idField, idFromPointId, metric);
            if (pt != null) {
                if (out.count == out.ids.length) {
                    int newCap = Math.min(maxHits, Math.max(out.ids.length * 2, out.count + 1));
                    out.ids = Arrays.copyOf(out.ids, newCap);
                    out.scores = Arrays.copyOf(out.scores, newCap);
                }
                out.ids[out.count] = pt.id;
                out.scores[out.count] = pt.score;
                out.count++;
            } else {
                out.skipped++;
            }
        }
    }

    private record ParsedPoint(long id, float score) {}

    @Nullable
    private static ParsedPoint parsePoint(
        XContentParser parser,
        String idField,
        boolean idFromPointId,
        DistanceMetric metric
    ) throws IOException {
        boolean hasPointId = false;
        long pointId = -1L;
        boolean hasPayloadId = false;
        long payloadId = -1L;
        boolean hasScore = false;
        double rawScore = 0.0d;

        XContentParser.Token token;
        String field = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                field = parser.currentName();
            } else if ("id".equals(field) && idFromPointId) {
                if (token == XContentParser.Token.VALUE_NUMBER) {
                    long parsed = parseStrictNonNegativeLong(parser, "point [id]");
                    pointId = parsed;
                    hasPointId = true;
                } else if (token == XContentParser.Token.VALUE_STRING) {
                    pointId = parseNonNegativeLong(parser.text(), "point [id]");
                    hasPointId = true;
                } else {
                    throw new QdrantProtocolException("Qdrant point [id] must be integer or numeric string, got [" + token + "]");
                }
            } else if ("score".equals(field) && token == XContentParser.Token.VALUE_NUMBER) {
                rawScore = parser.doubleValue();
                hasScore = true;
            } else if ("payload".equals(field) && idFromPointId == false && token == XContentParser.Token.START_OBJECT) {
                String[] segments = idField.indexOf('.') >= 0 ? idField.split("\\.", -1) : null;
                Long extracted = parsePayloadIdObject(parser, idField, segments, 0);
                if (extracted != null) {
                    payloadId = extracted;
                    hasPayloadId = true;
                }
            } else {
                parser.skipChildren();
            }
        }

        if (hasScore == false) {
            return null;
        }
        final long extId;
        if (idFromPointId) {
            if (hasPointId == false) {
                return null;
            }
            extId = pointId;
        } else {
            if (hasPayloadId == false) {
                return null;
            }
            extId = payloadId;
        }
        return new ParsedPoint(extId, QdrantScoreConverter.toElasticsearchScore(metric, rawScore));
    }

    @Nullable
    private static Long parsePayloadIdObject(
        XContentParser parser,
        String fullIdField,
        @Nullable String[] segments,
        int depth
    ) throws IOException {
        Long found = null;
        XContentParser.Token token;
        String pField = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                pField = parser.currentName();
            } else if (segments == null) {
                if (fullIdField.equals(pField)) {
                    found = parseIdToken(parser, token, "payload field [" + fullIdField + "]");
                } else {
                    parser.skipChildren();
                }
            } else if (depth == 0 && fullIdField.equals(pField) && token != XContentParser.Token.START_OBJECT) {
                found = parseIdToken(parser, token, "payload field [" + fullIdField + "]");
            } else if (segments[depth].equals(pField)) {
                if (depth == segments.length - 1) {
                    found = parseIdToken(parser, token, "payload field [" + fullIdField + "]");
                } else if (token == XContentParser.Token.START_OBJECT) {
                    Long nested = parsePayloadIdObject(parser, fullIdField, segments, depth + 1);
                    if (nested != null) {
                        found = nested;
                    }
                } else {
                    parser.skipChildren();
                }
            } else {
                parser.skipChildren();
            }
        }
        return found;
    }

    private static long parseIdToken(XContentParser parser, XContentParser.Token token, String label) throws IOException {
        if (token == XContentParser.Token.VALUE_NUMBER) {
            return parseStrictNonNegativeLong(parser, label);
        }
        if (token == XContentParser.Token.VALUE_STRING) {
            return parseNonNegativeLong(parser.text(), label);
        }
        throw new QdrantProtocolException("Qdrant " + label + " must be integer or numeric string, got [" + token + "]");
    }

    private static long parseStrictNonNegativeLong(XContentParser parser, String label) throws IOException {
        XContentParser.NumberType nt = parser.numberType();
        if (nt == XContentParser.NumberType.BIG_INTEGER) {
            throw new QdrantProtocolException("Qdrant " + label + " exceeds signed 64-bit long range");
        }
        if (nt != XContentParser.NumberType.INT && nt != XContentParser.NumberType.LONG) {
            throw new QdrantProtocolException("Qdrant " + label + " must be an exact integer, got [" + nt + "]");
        }
        final long parsed;
        try {
            parsed = parser.longValue(false);
        } catch (IOException | RuntimeException ex) {
            throw new QdrantProtocolException("Qdrant " + label + " must be an exact integer: " + ex.getMessage(), ex);
        }
        if (parsed < 0L) {
            throw new QdrantProtocolException("Qdrant " + label + " must be non-negative long, got [" + parsed + "]");
        }
        return parsed;
    }

    private static String parseStatusErrorObject(XContentParser parser) throws IOException {
        String err = null;
        XContentParser.Token token;
        String field = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                field = parser.currentName();
            } else if ("error".equals(field) && token == XContentParser.Token.VALUE_STRING) {
                err = parser.text();
            } else {
                parser.skipChildren();
            }
        }
        return (err != null && err.isEmpty() == false) ? err : "unknown Qdrant error";
    }

    private static long parseNonNegativeLong(String raw, String label) throws QdrantProtocolException {
        if (raw == null || raw.isEmpty()) {
            throw new QdrantProtocolException("Missing numeric value in Qdrant " + label);
        }
        final long val;
        try {
            val = Long.parseLong(raw.trim());
        } catch (NumberFormatException ex) {
            throw new QdrantProtocolException("Invalid long value [" + sanitizeErrorText(raw) + "] in Qdrant " + label, ex);
        }
        if (val < 0L) {
            throw new QdrantProtocolException("Negative long value [" + val + "] in Qdrant " + label);
        }
        return val;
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
}
