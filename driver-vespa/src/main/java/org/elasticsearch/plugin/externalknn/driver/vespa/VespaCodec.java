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

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.ScoreNormalization;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Encodes Vespa {@code POST /search/} JSON requests (YQL {@code nearestNeighbor} + {@code input.query(...)})
 * and streams Vespa JSON search responses directly into primitive {@link KnnHitList} arrays using
 * Elasticsearch's built-in {@link XContentParser} (zero third-party JSON dependencies).
 */
public final class VespaCodec {

    private static final Logger logger = LogManager.getLogger(VespaCodec.class);

    public static final int MAX_RESPONSE_BYTES = 16 * 1024 * 1024; // 16 MiB
    public static final int MAX_ERROR_BODY_BYTES = 4096;
    public static final long MAX_SAFE_DOUBLE_INTEGER = (1L << 53) - 1L;
    private static final int MAX_ERROR_SNIPPET_CHARS = 256;

    private VespaCodec() {}

    /**
     * Builds the Vespa YQL {@code select ... from ... where ... nearestNeighbor(...)} string.
     */
    public static String buildYql(
        String schema,
        String vectorField,
        String idField,
        int k,
        String queryTensor,
        @Nullable String filter,
        boolean idFromDocumentId,
        VespaTargetHitsMode targetHitsMode,
        @Nullable Integer exploreAdditionalHits,
        @Nullable Boolean approximate
    ) {
        return buildYql(
            schema,
            vectorField,
            idField,
            k,
            queryTensor,
            filter,
            idFromDocumentId,
            false,
            targetHitsMode,
            exploreAdditionalHits,
            approximate
        );
    }

    /**
     * Builds the Vespa YQL {@code select ... from ... where ... nearestNeighbor(...)} string,
     * supporting Phase-1-only {@code select matchfeatures} (zero Phase-2 docsum fill RPC).
     */
    public static String buildYql(
        String schema,
        String vectorField,
        String idField,
        int k,
        String queryTensor,
        @Nullable String filter,
        boolean idFromDocumentId,
        boolean idFromMatchFeatures,
        VespaTargetHitsMode targetHitsMode,
        @Nullable Integer exploreAdditionalHits,
        @Nullable Boolean approximate
    ) {
        StringBuilder sb = new StringBuilder(160);
        sb.append("select ");
        if (idFromMatchFeatures) {
            sb.append("matchfeatures");
        } else if (idFromDocumentId) {
            sb.append("documentid");
        } else {
            sb.append(idField);
        }
        sb.append(" from ");
        if ("*".equals(schema)) {
            sb.append("sources *");
        } else {
            sb.append(schema);
        }
        sb.append(" where {");
        sb.append(targetHitsMode.yqlAnnotation()).append(':').append(k);
        if (approximate != null) {
            sb.append(", approximate:").append(approximate.booleanValue());
        }
        if (exploreAdditionalHits != null) {
            sb.append(", hnsw.exploreAdditionalHits:").append(exploreAdditionalHits.intValue());
        }
        sb.append("}nearestNeighbor(").append(vectorField).append(',').append(queryTensor).append(')');
        if (filter != null && filter.isBlank() == false) {
            sb.append(" and (").append(filter.trim()).append(')');
        }
        return sb.toString();
    }

    /**
     * Serializes a complete Vespa {@code POST /search/} JSON request body.
     */
    public static byte[] buildSearchRequestJson(
        String schema,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String queryTensor,
        @Nullable String filter,
        @Nullable String rankingProfile,
        @Nullable String summary,
        boolean idFromDocumentId,
        VespaTargetHitsMode targetHitsMode,
        @Nullable Integer exploreAdditionalHits,
        @Nullable Boolean approximate,
        VespaVectorEncoding vectorEncoding,
        boolean softTimeout,
        long timeoutMillis
    ) throws IOException {
        return buildSearchRequestJson(
            schema,
            vectorField,
            vector,
            idField,
            k,
            queryTensor,
            filter,
            rankingProfile,
            summary,
            idFromDocumentId,
            false,
            targetHitsMode,
            exploreAdditionalHits,
            approximate,
            vectorEncoding,
            softTimeout,
            timeoutMillis
        );
    }

    /**
     * Serializes a complete Vespa {@code POST /search/} JSON request body.
     */
    public static byte[] buildSearchRequestJson(
        String schema,
        String vectorField,
        float[] vector,
        String idField,
        int k,
        String queryTensor,
        @Nullable String filter,
        @Nullable String rankingProfile,
        @Nullable String summary,
        boolean idFromDocumentId,
        boolean idFromMatchFeatures,
        VespaTargetHitsMode targetHitsMode,
        @Nullable Integer exploreAdditionalHits,
        @Nullable Boolean approximate,
        VespaVectorEncoding vectorEncoding,
        boolean softTimeout,
        long timeoutMillis
    ) throws IOException {
        String yql = buildYql(
            schema,
            vectorField,
            idField,
            k,
            queryTensor,
            filter,
            idFromDocumentId,
            idFromMatchFeatures,
            targetHitsMode,
            exploreAdditionalHits,
            approximate
        );
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.startObject();
            builder.field("yql", yql);
            builder.field("hits", k);
            builder.field("timeout", Math.max(1L, timeoutMillis) + "ms");
            if (rankingProfile != null && rankingProfile.isBlank() == false) {
                builder.field("ranking.profile", rankingProfile);
            }
            builder.field("ranking.softtimeout.enable", softTimeout);
            if (summary != null && summary.isBlank() == false) {
                builder.field("presentation.summary", summary);
            }
            String inputKey = "input.query(" + queryTensor + ")";
            if (vectorEncoding == VespaVectorEncoding.HEX) {
                builder.field(inputKey, VespaVectorEncoding.encodeHex(vector));
            } else {
                builder.startArray(inputKey);
                for (float v : vector) {
                    builder.value(v);
                }
                builder.endArray();
            }
            builder.endObject();
            return BytesReference.toBytes(BytesReference.bytes(builder));
        }
    }

    /**
     * Produces a bounded, printable-ASCII diagnostic snippet from a Vespa HTTP error response body
     * for operator server logs (never echoed directly to untrusted search clients).
     */
    public static String sanitizeErrorSnippet(@Nullable byte[] bodyBytes) {
        if (bodyBytes == null || bodyBytes.length == 0) {
            return "";
        }
        String decoded = new String(bodyBytes, 0, Math.min(bodyBytes.length, MAX_ERROR_BODY_BYTES), StandardCharsets.UTF_8);
        return sanitizeErrorText(decoded);
    }

    private static String sanitizeErrorText(@Nullable String raw) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        int len = Math.min(raw.length(), MAX_ERROR_SNIPPET_CHARS);
        StringBuilder sb = new StringBuilder(len);
        for (int i = 0; i < len; i++) {
            char c = raw.charAt(i);
            sb.append((c < 0x20 || c > 0x7E) ? ' ' : c);
        }
        return sb.toString().trim();
    }

    private record CoverageState(int coveragePct, boolean full, boolean resultsPartial, List<String> degradedReasons) {
        boolean isPartial() {
            return coveragePct < 100 || full == false || resultsPartial || degradedReasons.isEmpty() == false;
        }

        boolean isSoftTimeoutOnly() {
            return degradedReasons.isEmpty() == false
                && degradedReasons.stream().allMatch("timeout"::equalsIgnoreCase);
        }
    }

    /**
     * Streams a Vespa Search API JSON response directly into primitive {@link KnnHitList} arrays,
     * extracting {@code root.coverage}, {@code root.errors}, and {@code root.children[]}.
     */
    public static KnnHitList parseSearchResponse(
        byte[] responseBytes,
        String idField,
        int maxHits,
        boolean idFromDocumentId,
        ScoreNormalization scoreMode,
        boolean allowPartialCoverage
    ) throws VespaProtocolException {
        return parseSearchResponse(responseBytes, idField, maxHits, idFromDocumentId, false, scoreMode, allowPartialCoverage, false);
    }

    /**
     * Streams a Vespa Search API JSON response directly into primitive {@link KnnHitList} arrays,
     * supporting extraction from summary field, {@code documentid}, or Phase-1 {@code matchfeatures}.
     */
    public static KnnHitList parseSearchResponse(
        byte[] responseBytes,
        String idField,
        int maxHits,
        boolean idFromDocumentId,
        boolean idFromMatchFeatures,
        ScoreNormalization scoreMode,
        boolean allowPartialCoverage
    ) throws VespaProtocolException {
        return parseSearchResponse(
            responseBytes,
            idField,
            maxHits,
            idFromDocumentId,
            idFromMatchFeatures,
            scoreMode,
            allowPartialCoverage,
            false
        );
    }

    /**
     * Streams a Vespa Search API JSON response directly into primitive {@link KnnHitList} arrays,
     * allowing per-query {@code soft_timeout=true} to tolerate soft-timeout degradation without
     * relaxing {@code allow_partial_coverage=false} for down content nodes or backend errors.
     */
    public static KnnHitList parseSearchResponse(
        byte[] responseBytes,
        String idField,
        int maxHits,
        boolean idFromDocumentId,
        boolean idFromMatchFeatures,
        ScoreNormalization scoreMode,
        boolean allowPartialCoverage,
        boolean allowSoftTimeoutPartial
    ) throws VespaProtocolException {
        if (responseBytes == null || responseBytes.length == 0) {
            throw new VespaProtocolException("Empty JSON response body from Vespa");
        }
        if (responseBytes.length > MAX_RESPONSE_BYTES) {
            throw new VespaProtocolException("Vespa response exceeds maximum size [" + MAX_RESPONSE_BYTES + "] bytes");
        }
        if (maxHits < 1) {
            throw new IllegalArgumentException("maxHits must be >= 1, got [" + maxHits + "]");
        }

        int initialCap = Math.min(maxHits, 256);
        long[] ids = new long[initialCap];
        float[] scores = new float[initialCap];
        int hitCount = 0;
        int skippedDocHits = 0;

        CoverageState coverage = new CoverageState(100, true, false, List.of());
        List<String> errorSummaries = new ArrayList<>(2);
        int totalErrorCount = 0;
        boolean sawRoot = false;

        try (
            XContentParser parser = XContentType.JSON.xContent()
                .createParser(XContentParserConfiguration.EMPTY, responseBytes)
        ) {
            XContentParser.Token token = parser.nextToken();
            if (token != XContentParser.Token.START_OBJECT) {
                throw new VespaProtocolException("Expected JSON object from Vespa, got [" + token + "]");
            }
            String topField = null;
            while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
                if (token == XContentParser.Token.FIELD_NAME) {
                    topField = parser.currentName();
                } else if ("root".equals(topField) && token == XContentParser.Token.START_OBJECT) {
                    sawRoot = true;
                    String rootField = null;
                    while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
                        if (token == XContentParser.Token.FIELD_NAME) {
                            rootField = parser.currentName();
                        } else if ("coverage".equals(rootField) && token == XContentParser.Token.START_OBJECT) {
                            coverage = parseCoverage(parser);
                        } else if ("errors".equals(rootField) && token == XContentParser.Token.START_ARRAY) {
                            totalErrorCount += parseErrors(parser, errorSummaries);
                        } else if ("children".equals(rootField) && token == XContentParser.Token.START_ARRAY) {
                            while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_ARRAY) {
                                if (token != XContentParser.Token.START_OBJECT) {
                                    parser.skipChildren();
                                    continue;
                                }
                                if (hitCount >= maxHits) {
                                    parser.skipChildren();
                                    continue;
                                }
                                ParsedHit hit = parseChildHit(parser, idField, idFromDocumentId, idFromMatchFeatures, scoreMode);
                                if (hit != null) {
                                    if (hit.skippedDocument()) {
                                        skippedDocHits++;
                                    } else {
                                        if (hitCount == ids.length) {
                                            int newCap = Math.min(maxHits, Math.max(ids.length * 2, hitCount + 1));
                                            ids = Arrays.copyOf(ids, newCap);
                                            scores = Arrays.copyOf(scores, newCap);
                                        }
                                        ids[hitCount] = hit.id;
                                        scores[hitCount] = hit.score;
                                        hitCount++;
                                    }
                                }
                            }
                        } else {
                            parser.skipChildren();
                        }
                    }
                } else {
                    parser.skipChildren();
                }
            }
        } catch (VespaProtocolException ex) {
            throw ex;
        } catch (IOException | RuntimeException ex) {
            throw new VespaProtocolException("Failed to parse Vespa JSON response: " + ex.getMessage(), ex);
        }

        if (skippedDocHits > 0) {
            logger.warn(
                "Vespa response discarded [{}] document hit(s) missing required ID field [{}] (id_from_match_features={}, id_from_document_id={})",
                skippedDocHits,
                idField,
                idFromMatchFeatures,
                idFromDocumentId
            );
        }

        if (sawRoot == false) {
            throw new VespaProtocolException("Malformed Vespa JSON response: missing [root] object");
        }

        boolean degradedCoverage = coverage.isPartial();
        boolean hasErrors = totalErrorCount > 0;

        if (hasErrors && (hitCount == 0 || allowPartialCoverage == false)) {
            throw new VespaProtocolException("Vespa search returned errors: " + String.join("; ", errorSummaries));
        }

        String partialMessage = null;
        if (degradedCoverage || hasErrors) {
            StringBuilder reason = new StringBuilder("Vespa partial coverage (");
            reason.append(coverage.coveragePct()).append('%');
            if (coverage.full() == false) {
                reason.append(", full=false");
            }
            if (coverage.resultsPartial()) {
                reason.append(", partial-results");
            }
            if (coverage.degradedReasons().isEmpty() == false) {
                reason.append(", degraded: ").append(String.join(",", coverage.degradedReasons()));
            }
            if (hasErrors) {
                reason.append(", errors: ").append(totalErrorCount);
                if (errorSummaries.isEmpty() == false) {
                    reason.append(" [").append(errorSummaries.get(0)).append(']');
                }
            }
            reason.append(')');
            boolean permittedBySoftTimeout = allowSoftTimeoutPartial && hasErrors == false && coverage.isSoftTimeoutOnly();
            if (allowPartialCoverage == false && permittedBySoftTimeout == false) {
                throw new VespaProtocolException(reason.toString());
            }
            partialMessage = reason.toString();
        }

        if (hitCount == 0) {
            return partialMessage != null ? KnnHitList.EMPTY.withPartialFailureMessage(partialMessage) : KnnHitList.EMPTY;
        }
        return new KnnHitList(ids, scores, hitCount, partialMessage);
    }

    private static CoverageState parseCoverage(XContentParser parser) throws IOException {
        int coveragePct = 100;
        boolean full = true;
        long results = -1L;
        long resultsFull = -1L;
        List<String> degradedReasons = new ArrayList<>(2);
        XContentParser.Token token;
        String field = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                field = parser.currentName();
            } else if ("coverage".equals(field) && token == XContentParser.Token.VALUE_NUMBER) {
                coveragePct = Math.max(0, Math.min(100, parser.intValue()));
            } else if ("full".equals(field) && token == XContentParser.Token.VALUE_BOOLEAN) {
                full = parser.booleanValue();
            } else if ("results".equals(field) && token == XContentParser.Token.VALUE_NUMBER) {
                results = parser.longValue();
            } else if ("resultsFull".equals(field) && token == XContentParser.Token.VALUE_NUMBER) {
                resultsFull = parser.longValue();
            } else if ("degraded".equals(field) && token == XContentParser.Token.START_OBJECT) {
                String degField = null;
                while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
                    if (token == XContentParser.Token.FIELD_NAME) {
                        degField = parser.currentName();
                    } else if (token == XContentParser.Token.VALUE_BOOLEAN) {
                        if (parser.booleanValue() && degField != null) {
                            degradedReasons.add(degField);
                        }
                    } else {
                        parser.skipChildren();
                    }
                }
            } else {
                parser.skipChildren();
            }
        }
        boolean resultsPartial = results > 0L && resultsFull >= 0L && resultsFull < results;
        return new CoverageState(coveragePct, full, resultsPartial, degradedReasons);
    }

    private static int parseErrors(XContentParser parser, List<String> errorSummaries) throws IOException {
        int totalErrors = 0;
        XContentParser.Token token;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_ARRAY) {
            if (token != XContentParser.Token.START_OBJECT) {
                parser.skipChildren();
                continue;
            }
            totalErrors++;
            String code = null;
            String summary = null;
            String message = null;
            String field = null;
            while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
                if (token == XContentParser.Token.FIELD_NAME) {
                    field = parser.currentName();
                } else if (token.isValue() && token != XContentParser.Token.VALUE_NULL) {
                    if ("code".equals(field)) {
                        code = sanitizeErrorText(parser.text());
                    } else if ("summary".equals(field)) {
                        summary = sanitizeErrorText(parser.text());
                    } else if ("message".equals(field)) {
                        message = sanitizeErrorText(parser.text());
                    }
                } else {
                    parser.skipChildren();
                }
            }
            if (errorSummaries.size() < 4) {
                StringBuilder entry = new StringBuilder();
                if (code != null && code.isEmpty() == false) {
                    entry.append("code=").append(code);
                }
                if (summary != null && summary.isBlank() == false) {
                    if (entry.length() > 0) {
                        entry.append(' ');
                    }
                    entry.append(summary);
                } else if (message != null && message.isBlank() == false) {
                    if (entry.length() > 0) {
                        entry.append(' ');
                    }
                    entry.append(message);
                }
                if (entry.length() > 0) {
                    errorSummaries.add(entry.toString());
                } else {
                    errorSummaries.add("unknown Vespa error");
                }
            }
        }
        return totalErrors;
    }

    private record ParsedHit(long id, float score, boolean skippedDocument) {
        static final ParsedHit SKIPPED_DOC = new ParsedHit(-1L, 0.0f, true);
    }

    @Nullable
    private static ParsedHit parseChildHit(
        XContentParser parser,
        String idField,
        boolean idFromDocumentId,
        boolean idFromMatchFeatures,
        ScoreNormalization scoreMode
    ) throws IOException {
        String topId = null;
        String fieldsDocumentId = null;
        boolean hasFieldsDocumentId = false;
        double relevance = Double.NaN;
        boolean hasFieldId = false;
        long fieldId = -1L;
        boolean hasMatchFeatureId = false;
        long matchFeatureId = -1L;
        String expectedAttrKey = idFromMatchFeatures ? "attribute(" + idField + ")" : null;
        String[] idSegments = (idFromDocumentId == false && idFromMatchFeatures == false && idField.indexOf('.') >= 0)
            ? idField.split("\\.", -1)
            : null;

        XContentParser.Token token;
        String field = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                field = parser.currentName();
            } else if ("id".equals(field) && token == XContentParser.Token.VALUE_STRING) {
                topId = parser.text();
            } else if ("relevance".equals(field)) {
                if (token == XContentParser.Token.VALUE_NUMBER) {
                    relevance = parser.doubleValue();
                } else if (token == XContentParser.Token.VALUE_STRING) {
                    relevance = parseRelevanceString(parser.text());
                } else {
                    relevance = Double.NaN;
                    parser.skipChildren();
                }
            } else if ("fields".equals(field) && token == XContentParser.Token.START_OBJECT) {
                String innerField = null;
                while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
                    if (token == XContentParser.Token.FIELD_NAME) {
                        innerField = parser.currentName();
                    } else if (idFromMatchFeatures
                        && "matchfeatures".equals(innerField)
                        && token == XContentParser.Token.START_OBJECT) {
                        String mfField = null;
                        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
                            if (token == XContentParser.Token.FIELD_NAME) {
                                mfField = parser.currentName();
                            } else if (expectedAttrKey.equals(mfField)
                                || (hasMatchFeatureId == false && idField.equals(mfField))) {
                                if (token == XContentParser.Token.VALUE_NUMBER) {
                                    matchFeatureId = parseMatchFeatureLong(parser, mfField);
                                    hasMatchFeatureId = true;
                                } else if (token == XContentParser.Token.VALUE_STRING) {
                                    matchFeatureId = parseNonNegativeLong(parser.text(), "matchfeatures [" + mfField + "]");
                                    hasMatchFeatureId = true;
                                } else {
                                    parser.skipChildren();
                                    throw new VespaProtocolException(
                                        "Vespa matchfeatures [" + mfField + "] must be numeric, got [" + token + "]"
                                    );
                                }
                            } else {
                                parser.skipChildren();
                            }
                        }
                    } else if (idFromDocumentId && "documentid".equals(innerField)) {
                        if (token != XContentParser.Token.VALUE_STRING) {
                            parser.skipChildren();
                            throw new VespaProtocolException(
                                "Vespa field [documentid] must be a string, got [" + token + "]"
                            );
                        }
                        fieldsDocumentId = parser.text();
                        hasFieldsDocumentId = true;
                    } else if (idFromDocumentId == false
                        && idFromMatchFeatures == false
                        && (idField.equals(innerField) || (idSegments != null && idSegments[0].equals(innerField)))) {
                        if (idSegments != null && idField.equals(innerField) == false) {
                            if (token == XContentParser.Token.START_OBJECT) {
                                Long nested = parseNestedStructId(parser, idField, idSegments, 1);
                                if (nested != null) {
                                    fieldId = nested;
                                    hasFieldId = true;
                                }
                            } else {
                                parser.skipChildren();
                            }
                        } else {
                            fieldId = parseVespaFieldIdToken(parser, token, idField);
                            hasFieldId = true;
                        }
                    } else {
                        parser.skipChildren();
                    }
                }
            } else {
                parser.skipChildren();
            }
        }

        boolean isDocumentHit = topId != null && (topId.startsWith("id:") || topId.startsWith("index:"));
        final long extId;
        if (idFromMatchFeatures) {
            if (hasMatchFeatureId == false) {
                return isDocumentHit ? ParsedHit.SKIPPED_DOC : null;
            }
            extId = matchFeatureId;
        } else if (idFromDocumentId) {
            if (hasFieldsDocumentId) {
                extId = extractNumericIdFromDocumentId(fieldsDocumentId);
            } else if (topId != null && topId.startsWith("id:")) {
                extId = extractNumericIdFromDocumentId(topId);
            } else if (topId != null && topId.startsWith("index:")) {
                throw new VespaProtocolException(
                    "Vespa document hit ["
                        + sanitizeErrorText(topId)
                        + "] is missing [fields.documentid] required by id_from_document_id=true"
                );
            } else {
                // Non-document child (e.g. group/metadata node such as "group:root:0")
                return null;
            }
        } else {
            if (hasFieldId == false) {
                return isDocumentHit ? ParsedHit.SKIPPED_DOC : null;
            }
            extId = fieldId;
        }
        return new ParsedHit(extId, scoreMode.normalize(relevance), false);
    }

    @Nullable
    private static Long parseNestedStructId(XContentParser parser, String fullIdField, String[] segments, int depth) throws IOException {
        Long found = null;
        XContentParser.Token token;
        String f = null;
        while ((token = parser.nextToken()) != null && token != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                f = parser.currentName();
            } else if (segments[depth].equals(f)) {
                if (depth == segments.length - 1) {
                    found = parseVespaFieldIdToken(parser, token, fullIdField);
                } else if (token == XContentParser.Token.START_OBJECT) {
                    Long nested = parseNestedStructId(parser, fullIdField, segments, depth + 1);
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

    private static long parseVespaFieldIdToken(XContentParser parser, XContentParser.Token token, String idField) throws IOException {
        if (token == XContentParser.Token.VALUE_NUMBER) {
            XContentParser.NumberType numType = parser.numberType();
            if (numType == XContentParser.NumberType.BIG_INTEGER) {
                throw new VespaProtocolException("Vespa field [" + idField + "] exceeds signed 64-bit long range");
            }
            if (numType != XContentParser.NumberType.INT && numType != XContentParser.NumberType.LONG) {
                throw new VespaProtocolException("Vespa field [" + idField + "] must be an exact integer, got [" + numType + "]");
            }
            final long parsed;
            try {
                parsed = parser.longValue(false);
            } catch (IOException | RuntimeException ex) {
                throw new VespaProtocolException("Vespa field [" + idField + "] must be an exact integer: " + ex.getMessage(), ex);
            }
            if (parsed < 0L) {
                throw new VespaProtocolException("Vespa field [" + idField + "] must be non-negative long, got [" + parsed + "]");
            }
            return parsed;
        }
        if (token == XContentParser.Token.VALUE_STRING) {
            return parseNonNegativeLong(parser.text(), "field [" + idField + "]");
        }
        parser.skipChildren();
        throw new VespaProtocolException("Vespa field [" + idField + "] must be an integer or numeric string, got [" + token + "]");
    }

    private static double parseRelevanceString(@Nullable String raw) {
        if (raw == null || raw.isBlank()) {
            return Double.NaN;
        }
        String trimmed = raw.trim();
        if ("NaN".equalsIgnoreCase(trimmed)) {
            return Double.NaN;
        }
        if ("Infinity".equalsIgnoreCase(trimmed) || "+Infinity".equalsIgnoreCase(trimmed)) {
            return Double.POSITIVE_INFINITY;
        }
        if ("-Infinity".equalsIgnoreCase(trimmed)) {
            return Double.NEGATIVE_INFINITY;
        }
        try {
            return Double.parseDouble(trimmed);
        } catch (NumberFormatException ignored) {
            return Double.NaN;
        }
    }

    private static boolean isVespaDocumentUri(@Nullable String uri) {
        return uri != null && findFourthColon(uri) >= 0;
    }

    private static int findFourthColon(String uri) {
        if (uri.startsWith("id:") == false) {
            return -1;
        }
        int colons = 0;
        for (int i = 0; i < uri.length(); i++) {
            if (uri.charAt(i) == ':') {
                colons++;
                if (colons == 4) {
                    return i;
                }
            }
        }
        return -1;
    }

    private static long parseMatchFeatureLong(XContentParser parser, String mfField) throws IOException {
        XContentParser.NumberType numType = parser.numberType();
        if (numType == XContentParser.NumberType.INT || numType == XContentParser.NumberType.LONG) {
            long parsed = parser.longValue(false);
            if (parsed < 0L) {
                throw new VespaProtocolException(
                    "Vespa matchfeatures [" + mfField + "] must be non-negative integer, got [" + parsed + "]"
                );
            }
            return parsed;
        }
        double d = parser.doubleValue();
        if (Double.isFinite(d) == false || d < 0.0d || d > MAX_SAFE_DOUBLE_INTEGER || Math.rint(d) != d) {
            throw new VespaProtocolException(
                "Vespa matchfeatures [" + mfField + "] must be an exact non-negative integer <= 2^53 - 1, got [" + d + "]"
            );
        }
        return (long) d;
    }

    /**
     * Extracts the trailing non-negative numeric user-ID portion after the 4th {@code ':'} delimiter
     * of a Vespa document URI (supporting default {@code id:ns:doc::12345}, grouped
     * {@code id:ns:doc:g=tenantA:12345}, and number-scoped {@code id:ns:doc:n=42:12345} URIs).
     */
    public static long extractNumericIdFromDocumentId(String documentId) throws VespaProtocolException {
        if (documentId == null || documentId.isEmpty()) {
            throw new VespaProtocolException("Empty Vespa document id");
        }
        final String suffix;
        if (documentId.startsWith("id:")) {
            int fourthColon = findFourthColon(documentId);
            if (fourthColon < 0) {
                throw new VespaProtocolException("Malformed Vespa document URI [" + sanitizeErrorText(documentId) + "]");
            }
            suffix = documentId.substring(fourthColon + 1);
        } else {
            suffix = documentId;
        }
        return parseNonNegativeLong(suffix, "document id suffix");
    }

    private static long parseNonNegativeLong(String raw, String label) throws VespaProtocolException {
        if (raw == null || raw.isEmpty()) {
            throw new VespaProtocolException("Missing numeric value in Vespa " + label);
        }
        // Strictly require canonical ASCII digits (rejects "-0", "+42", and surrounding whitespace).
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c < '0' || c > '9') {
                throw new VespaProtocolException(
                    "Invalid non-negative integer [" + sanitizeErrorText(raw) + "] in Vespa " + label
                );
            }
        }
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException ex) {
            throw new VespaProtocolException(
                "Out-of-range long value [" + sanitizeErrorText(raw) + "] in Vespa " + label,
                ex
            );
        }
    }
}
