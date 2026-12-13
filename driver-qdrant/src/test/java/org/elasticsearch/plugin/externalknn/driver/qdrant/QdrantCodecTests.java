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
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class QdrantCodecTests extends ESTestCase {

    public void testBuildQueryRequestJsonNamedAndDefaultVectorAndFilter() throws Exception {
        byte[] body = QdrantCodec.buildQueryRequestJson(
            "embedding",
            false,
            new float[] { 0.6f, 0.8f },
            "ext_id",
            50,
            "{\"must\":[{\"key\":\"category\",\"match\":{\"value\":\"cat_0\"}}]}",
            100,
            false,
            true,
            0.5f,
            "shard_1",
            true
        );
        String json = new String(body, StandardCharsets.UTF_8);
        assertThat(json, containsString("\"query\":[0.6,0.8]"));
        assertThat(json, containsString("\"using\":\"embedding\""));
        assertThat(json, containsString("\"limit\":50"));
        assertThat(json, containsString("\"with_payload\":false"));
        assertThat(json, containsString("\"with_vector\":false"));
        assertThat(json, containsString("\"hnsw_ef\":100"));
        assertThat(json, containsString("\"exact\":false"));
        assertThat(json, containsString("\"indexed_only\":true"));
        assertThat(json, containsString("\"score_threshold\":0.5"));
        assertThat(json, containsString("\"shard_key\":\"shard_1\""));
        assertThat(json, containsString("\"filter\":{\"must\":[{\"key\":\"category\",\"match\":{\"value\":\"cat_0\"}}]}"));

        byte[] defaultVecPayloadBody = QdrantCodec.buildQueryRequestJson(
            "embedding",
            true,
            new float[] { 1.0f, 0.0f },
            "ext_id",
            10,
            null,
            null,
            null,
            null,
            null,
            null,
            false
        );
        String defaultJson = new String(defaultVecPayloadBody, StandardCharsets.UTF_8);
        assertFalse(defaultJson.contains("\"using\""));
        assertThat(defaultJson, containsString("\"with_payload\":{\"include\":[\"ext_id\"]}"));
        assertFalse(defaultJson.contains("\"params\""));
    }

    public void testScoreConversionParityWithElasticsearch() {
        // Cosine: Qdrant returns cos(q,v) in [-1, 1] -> ES (1 + cos)/2 in [0, 1]
        assertThat((double) QdrantScoreConverter.toElasticsearchScore(DistanceMetric.COSINE, 1.0d), closeTo(1.0d, 1e-6));
        assertThat((double) QdrantScoreConverter.toElasticsearchScore(DistanceMetric.COSINE, 0.96d), closeTo(0.98d, 1e-6));
        assertThat((double) QdrantScoreConverter.toElasticsearchScore(DistanceMetric.COSINE, 0.0d), closeTo(0.5d, 1e-6));
        assertThat((double) QdrantScoreConverter.toElasticsearchScore(DistanceMetric.COSINE, -1.0d), closeTo(0.0d, 1e-6));

        // L2: Qdrant Euclid returns unsquared d = ||q-v|| -> ES 1 / (1 + d^2)
        double d = Math.sqrt(0.08d); // [0.6,0.8] vs [0.8,0.6] -> d^2 = 0.08
        assertThat((double) QdrantScoreConverter.toElasticsearchScore(DistanceMetric.L2, d), closeTo(1.0d / 1.08d, 1e-6));
        assertThat((double) QdrantScoreConverter.toElasticsearchScore(DistanceMetric.L2, 0.0d), closeTo(1.0d, 1e-6));

        // IP (max_inner_product): positive p -> p + 1; negative p -> 1 / (1 - p)
        assertThat((double) QdrantScoreConverter.toElasticsearchScore(DistanceMetric.IP, 2.5d), closeTo(3.5d, 1e-6));
        assertThat((double) QdrantScoreConverter.toElasticsearchScore(DistanceMetric.IP, -3.0d), closeTo(0.25d, 1e-6));
    }

    public void testParseQueryResponsePointIdAndPayloadId() throws Exception {
        String pointJson = MockQdrantServer.queryResponseJson(new long[] { 10L, 20L, 30L }, new double[] { 0.96d, 0.50d, -0.50d });
        KnnHitList hits = QdrantCodec.parseQueryResponse(
            pointJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            2,
            true,
            DistanceMetric.COSINE
        );
        assertThat(hits.size(), equalTo(2));
        assertThat(hits.ids()[0], equalTo(10L));
        assertThat((double) hits.scores()[0], closeTo(0.98d, 1e-5));
        assertThat(hits.ids()[1], equalTo(20L));
        assertThat((double) hits.scores()[1], closeTo(0.75d, 1e-5));

        String payloadJson = MockQdrantServer.queryResponseJson(new long[] { 99L }, new double[] { 0.80d }, "ext_id");
        KnnHitList payloadHits = QdrantCodec.parseQueryResponse(
            payloadJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            false,
            DistanceMetric.COSINE
        );
        assertThat(payloadHits.size(), equalTo(1));
        assertThat(payloadHits.ids()[0], equalTo(99L));
        assertThat((double) payloadHits.scores()[0], closeTo(0.90d, 1e-5));

        String errJson = "{\"status\":{\"error\":\"Collection `missing` doesn't exist!\"},\"time\":0.001}";
        expectThrows(
            QdrantProtocolException.class,
            () -> QdrantCodec.parseQueryResponse(errJson.getBytes(StandardCharsets.UTF_8), "ext_id", 10, true, DistanceMetric.COSINE)
        );
    }

    public void testFilterJsonValidationRejectsInjectionAndMalformedJson() {
        QdrantQueryOptions.validateFilterJson("{\"must\":[{\"key\":\"category\",\"match\":{\"value\":\"cat_0\"}}]}");
        expectThrows(IllegalArgumentException.class, () -> QdrantQueryOptions.validateFilterJson("[]"));
        expectThrows(IllegalArgumentException.class, () -> QdrantQueryOptions.validateFilterJson("{\"a\":1},\"limit\":99999"));
        expectThrows(IllegalArgumentException.class, () -> QdrantQueryOptions.validateFilterJson("{unquoted:1}"));
        expectThrows(IllegalArgumentException.class, () -> QdrantQueryOptions.validateFilterJson("{\"a\":1"));
        // Excessive nesting depth
        String deep = "{\"a\":".repeat(20) + "1" + "}".repeat(20);
        expectThrows(IllegalArgumentException.class, () -> QdrantQueryOptions.validateFilterJson(deep));
    }

    public void testMergeTopKDeduplicatesAndOrdersDescending() {
        KnnHitList s0 = new KnnHitList(new long[] { 5L, 1L, 9L }, new float[] { 0.90f, 0.70f, 0.60f }, 3);
        KnnHitList s1 = new KnnHitList(new long[] { 2L, 5L, 3L }, new float[] { 0.95f, 0.92f, 0.80f }, 3);
        KnnHitList merged = AsyncQdrantClient.mergeTopK(new KnnHitList[] { s0, s1 }, 3, null);
        assertThat(merged.size(), equalTo(3));
        assertThat(merged.ids()[0], equalTo(2L));
        assertThat(merged.ids()[1], equalTo(5L));
        assertThat((double) merged.scores()[1], closeTo(0.92d, 1e-6)); // max score kept for duplicate id=5
        assertThat(merged.ids()[2], equalTo(3L));
    }

    public void testEndpointCanonicalizationAndAuthHeaderRestriction() {
        List<QdrantEndpoint> deduped = QdrantEndpoint.parseList(
            List.of("https://Qdrant.Example.COM:443/prefix/", "https://qdrant.example.com/prefix")
        );
        assertThat(deduped.size(), equalTo(1));
        assertThat(
            deduped.get(0).queryUri("my_col", "majority", 5L).toString(),
            equalTo("https://qdrant.example.com/prefix/collections/my_col/points/query?consistency=majority&timeout=5")
        );

        expectThrows(IllegalArgumentException.class, () -> QdrantEndpoint.parse("ftp://127.0.0.1:6333"));
        expectThrows(IllegalArgumentException.class, () -> QdrantEndpoint.parse("http://user:pass@127.0.0.1:6333"));
        expectThrows(
            IllegalArgumentException.class,
            () -> QdrantDriverSettings.AUTH_HEADER.getConcreteSettingForNamespace("q1")
                .get(Settings.builder().put("external_knn.providers.q1.auth_header", "Host").build())
        );
    }

    public void testQdrantQueryOptionsStreamRoundTrip() throws Exception {
        QdrantQueryOptions original = new QdrantQueryOptions(128, false, true, 0.4f, "shard_{shard_id}", true, false, "quorum");
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            original.writeTo(out);
            QdrantQueryOptions decoded = QdrantQueryOptions.readFrom(out.bytes().streamInput());
            assertThat(decoded, equalTo(original));
            assertThat(decoded.hashCode(), equalTo(original.hashCode()));
        }

        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.startObject();
            original.writeXContentFields(b, ToXContent.EMPTY_PARAMS);
            b.endObject();
            byte[] bytes = BytesReference.toBytes(BytesReference.bytes(b));
            try (XContentParser p = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, bytes)) {
                assertThat(p.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
                QdrantQueryOptions fromJson = QdrantQueryOptions.fromXContent(p);
                assertThat(fromJson, equalTo(original));
            }
        }
    }

    public void testHardenedResponseParsingValidationAndFactoryChecks() throws Exception {
        // M5: fractional point id must be rejected instead of truncated
        String fractionalId = "{\"status\":\"ok\",\"result\":{\"points\":[{\"id\":42.9,\"score\":0.9}]}}";
        expectThrows(
            QdrantProtocolException.class,
            () -> QdrantCodec.parseQueryResponse(fractionalId.getBytes(StandardCharsets.UTF_8), "ext_id", 10, true, DistanceMetric.COSINE)
        );

        // M5: empty error string object and null result must throw QdrantProtocolException
        String emptyErrorObj = "{\"status\":{\"error\":\"\"},\"result\":{\"points\":[]}}";
        expectThrows(
            QdrantProtocolException.class,
            () -> QdrantCodec.parseQueryResponse(emptyErrorObj.getBytes(StandardCharsets.UTF_8), "ext_id", 10, true, DistanceMetric.COSINE)
        );
        String nullResult = "{\"status\":\"ok\",\"result\":null}";
        expectThrows(
            QdrantProtocolException.class,
            () -> QdrantCodec.parseQueryResponse(nullResult.getBytes(StandardCharsets.UTF_8), "ext_id", 10, true, DistanceMetric.COSINE)
        );

        // M5: nested dotted payload id_field traversal (meta.ext_id)
        String nestedPayload = "{\"status\":\"ok\",\"result\":{\"points\":[{\"id\":\"uuid-1\",\"score\":0.80,\"payload\":{\"meta\":{\"ext_id\":54321}}}]}}";
        KnnHitList nestedHits = QdrantCodec.parseQueryResponse(
            nestedPayload.getBytes(StandardCharsets.UTF_8),
            "meta.ext_id",
            10,
            false,
            DistanceMetric.COSINE
        );
        assertThat(nestedHits.size(), equalTo(1));
        assertThat(nestedHits.ids()[0], equalTo(54321L));

        // M8: overflowing number literal in filter JSON rejected at validation time
        expectThrows(IllegalArgumentException.class, () -> QdrantQueryOptions.validateFilterJson("{\"range\":{\"gte\":1e309}}"));

        // L6: float hnsw_ef rejected by strict INT check as ParsingException
        for (String badEf : List.of("{\"hnsw_ef\": 64.5}", "{\"hnsw_ef\": 64.0}", "{\"hnsw_ef\": 999999999999}")) {
            try (XContentParser p = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, badEf)) {
                assertThat(p.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
                expectThrows(ParsingException.class, () -> QdrantQueryOptions.fromXContent(p));
            }
        }

        // H3: float/overflow/negative point and payload IDs must throw QdrantProtocolException (never silently corrupt)
        for (String badId : List.of("42.0", "9007199254740993.5", "9223372036854775808.0", "9223372036854775808", "-1")) {
            String badPoint = "{\"status\":\"ok\",\"result\":{\"points\":[{\"id\":" + badId + ",\"score\":0.9}]}}";
            expectThrows(
                QdrantProtocolException.class,
                () -> QdrantCodec.parseQueryResponse(badPoint.getBytes(StandardCharsets.UTF_8), "ext_id", 10, true, DistanceMetric.COSINE)
            );
            String badPayload = "{\"status\":\"ok\",\"result\":{\"points\":[{\"id\":\"u1\",\"score\":0.9,\"payload\":{\"ext_id\":" + badId + "}}]}}";
            expectThrows(
                QdrantProtocolException.class,
                () -> QdrantCodec.parseQueryResponse(badPayload.getBytes(StandardCharsets.UTF_8), "ext_id", 10, false, DistanceMetric.COSINE)
            );
        }

        // M15: flat-array /points/search response compatibility parses cleanly
        KnnHitList flatHits = QdrantCodec.parseQueryResponse(
            "{\"status\":\"ok\",\"result\":[{\"id\":1,\"score\":0.9}]}".getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            true,
            DistanceMetric.COSINE
        );
        assertThat(flatHits.size(), equalTo(1));
        assertThat(flatHits.ids()[0], equalTo(1L));

        // M15: truncated JSON, empty body, missing result, and result object missing points rejected
        for (String badResp : List.of(
            "",
            "{bad",
            "{\"status\":\"ok\"}",
            "{\"status\":\"ok\",\"result\":{}}"
        )) {
            expectThrows(
                QdrantProtocolException.class,
                () -> QdrantCodec.parseQueryResponse(badResp.getBytes(StandardCharsets.UTF_8), "ext_id", 10, true, DistanceMetric.COSINE)
            );
        }

        // L6: endpoint parsing redacts userinfo credentials in malformed/unsupported URLs
        for (String badUrl : List.of("http://alice:s3cr3t@bad host:6333", "ftp://alice:s3cr3t@127.0.0.1:6333")) {
            IllegalArgumentException urlEx = expectThrows(IllegalArgumentException.class, () -> QdrantEndpoint.parse(badUrl));
            assertFalse("error must redact username: " + urlEx.getMessage(), urlEx.getMessage().contains("alice"));
            assertFalse("error must redact password: " + urlEx.getMessage(), urlEx.getMessage().contains("s3cr3t"));
        }

        // L6: QdrantEndpoint.queryUri rejects "." / ".."
        QdrantEndpoint ep = QdrantEndpoint.parse("http://127.0.0.1:6333");
        expectThrows(IllegalArgumentException.class, () -> ep.queryUri("..", null, 1L));
        expectThrows(IllegalArgumentException.class, () -> ep.queryUri(".", null, 1L));

        // M7: scatter_gather with max_concurrent_requests < endpoints.size() rejected at config validation
        QdrantDriverFactory factory = new QdrantDriverFactory();
        Settings badScatter = Settings.builder()
            .putList("external_knn.providers.q1.endpoints", "http://127.0.0.1:6333", "http://127.0.0.1:6334", "http://127.0.0.1:6335")
            .put("external_knn.providers.q1.scatter_gather", true)
            .put("external_knn.providers.q1.max_concurrent_requests", 2)
            .build();
        expectThrows(IllegalArgumentException.class, () -> factory.validateProviderSettings("q1", badScatter));

        // Score converter non-finite edge cases return 0.0f
        assertThat(QdrantScoreConverter.toElasticsearchScore(DistanceMetric.COSINE, Double.NaN), equalTo(0.0f));
        assertThat(QdrantScoreConverter.toElasticsearchScore(DistanceMetric.L2, Double.POSITIVE_INFINITY), equalTo(0.0f));
        assertThat(QdrantScoreConverter.toElasticsearchScore(DistanceMetric.IP, Double.NEGATIVE_INFINITY), equalTo(0.0f));
    }
}
