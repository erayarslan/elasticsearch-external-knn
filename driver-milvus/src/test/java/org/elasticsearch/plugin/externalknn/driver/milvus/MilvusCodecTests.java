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
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.KnnSearchRequest;
import org.elasticsearch.plugin.externalknn.spi.BackendProtocolException;
import org.elasticsearch.plugin.externalknn.spi.DriverContext;
import org.elasticsearch.plugin.externalknn.spi.DriverQueryValidationException;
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

public class MilvusCodecTests extends ESTestCase {

    public void testBuildSearchRequestJson() throws Exception {
        byte[] jsonBytes = MilvusCodec.buildSearchRequestJson(
            "bench_milvus",
            "prod_db",
            "embedding",
            new float[] { 0.6f, 0.8f },
            "ext_id",
            10,
            "category == \"cat_0\"",
            DistanceMetric.COSINE,
            100,
            null,
            0.2f,
            0.9f,
            List.of("shard_0"),
            "Eventually",
            true
        );
        String json = new String(jsonBytes, StandardCharsets.UTF_8);
        assertThat(json, containsString("\"collectionName\":\"bench_milvus\""));
        assertThat(json, containsString("\"dbName\":\"prod_db\""));
        assertThat(json, containsString("\"annsField\":\"embedding\""));
        assertThat(json, containsString("\"limit\":10"));
        assertThat(json, containsString("\"metricType\":\"COSINE\""));
        assertThat(json, containsString("\"ef\":100"));
        assertThat(json, containsString("\"consistencyLevel\":\"Eventually\""));
        assertThat(json, containsString("\"partitionNames\":[\"shard_0\"]"));
        assertFalse("id_from_primary_key=true must omit outputFields", json.contains("outputFields"));

        byte[] withOutputFields = MilvusCodec.buildSearchRequestJson(
            "bench_milvus",
            null,
            "embedding",
            new float[] { 1.0f, 0.0f },
            "ext_id",
            5,
            null,
            DistanceMetric.L2,
            null,
            16,
            null,
            null,
            null,
            null,
            false
        );
        String json2 = new String(withOutputFields, StandardCharsets.UTF_8);
        assertThat(json2, containsString("\"outputFields\":[\"ext_id\"]"));
        assertThat(json2, containsString("\"metricType\":\"L2\""));
        assertThat(json2, containsString("\"nprobe\":16"));
    }

    public void testScoreConversionParityAcrossMetrics() {
        // Cosine: raw cos [-1, 1] -> (1 + cos) / 2
        assertThat((double) MilvusScoreConverter.toElasticsearchScore(DistanceMetric.COSINE, 1.0), closeTo(1.0, 1e-6));
        assertThat((double) MilvusScoreConverter.toElasticsearchScore(DistanceMetric.COSINE, 0.6), closeTo(0.8, 1e-6));
        assertThat((double) MilvusScoreConverter.toElasticsearchScore(DistanceMetric.COSINE, -1.0), closeTo(0.0, 1e-6));

        // L2: Milvus returns SQUARED ||q - v||^2 -> 1 / (1 + d)
        assertThat((double) MilvusScoreConverter.toElasticsearchScore(DistanceMetric.L2, 0.0), closeTo(1.0, 1e-6));
        assertThat((double) MilvusScoreConverter.toElasticsearchScore(DistanceMetric.L2, 0.8), closeTo(1.0 / 1.8, 1e-6));
        assertThat((double) MilvusScoreConverter.toElasticsearchScore(DistanceMetric.L2, 4.0), closeTo(0.2, 1e-6));

        // IP: VectorUtil.scaleMaxInnerProductScore
        assertThat((double) MilvusScoreConverter.toElasticsearchScore(DistanceMetric.IP, 2.0), closeTo(3.0, 1e-6));
        assertThat((double) MilvusScoreConverter.toElasticsearchScore(DistanceMetric.IP, -1.0), closeTo(0.5, 1e-6));

        // DOT_PRODUCT: (1 + dot) / 2
        assertThat((double) MilvusScoreConverter.toElasticsearchScore(DistanceMetric.DOT_PRODUCT, 0.5), closeTo(0.75, 1e-6));
    }

    public void testParseSearchResponsePrimaryAndFieldModes() throws Exception {
        String primaryJson = "{\"code\":0,\"cost\":0,\"data\":[{\"id\":42,\"distance\":0.8},{\"id\":99,\"distance\":0.0}]}";
        KnnHitList hits = MilvusCodec.parseSearchResponse(
            primaryJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            true,
            DistanceMetric.COSINE
        );
        assertThat(hits.size(), equalTo(2));
        assertThat(hits.ids()[0], equalTo(42L));
        assertThat((double) hits.scores()[0], closeTo(0.9, 1e-6));
        assertThat(hits.ids()[1], equalTo(99L));
        assertThat((double) hits.scores()[1], closeTo(0.5, 1e-6));

        // Non-integer UUID primary key -> extract ext_id from scalar field when id_from_primary_key=false
        String scalarJson = "{\"code\":0,\"data\":[{\"id\":\"uuid-abc\",\"ext_id\":777,\"distance\":0.8}]}";
        KnnHitList fieldHits = MilvusCodec.parseSearchResponse(
            scalarJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            false,
            DistanceMetric.L2
        );
        assertThat(fieldHits.size(), equalTo(1));
        assertThat(fieldHits.ids()[0], equalTo(777L));
        assertThat((double) fieldHits.scores()[0], closeTo(1.0 / 1.8, 1e-6));
    }

    public void testParseSearchResponseRejectsNonZeroCode() {
        String errJson = "{\"code\":100,\"message\":\"collection not found\"}";
        MilvusProtocolException ex = expectThrows(
            MilvusProtocolException.class,
            () -> MilvusCodec.parseSearchResponse(
                errJson.getBytes(StandardCharsets.UTF_8),
                "ext_id",
                10,
                true,
                DistanceMetric.COSINE
            )
        );
        assertThat(ex.getMessage(), containsString("100"));
        assertThat(ex.getMessage(), containsString("collection not found"));
    }

    public void testFilterExpressionValidation() {
        MilvusQueryOptions.validateFilterExpression("category == \"cat_0\" and price >= 10");
        MilvusQueryOptions.validateFilterExpression("category in ['cat_0', 'cat_1']");
        expectThrows(IllegalArgumentException.class, () -> MilvusQueryOptions.validateFilterExpression("category == \"unterminated"));
        expectThrows(IllegalArgumentException.class, () -> MilvusQueryOptions.validateFilterExpression("(a == 1"));
        expectThrows(IllegalArgumentException.class, () -> MilvusQueryOptions.validateFilterExpression("a == 1; drop"));
        expectThrows(IllegalArgumentException.class, () -> MilvusQueryOptions.validateFilterExpression("a == 1\nb == 2"));
    }

    public void testEndpointParsingAndValidation() {
        MilvusEndpoint ep = MilvusEndpoint.parse("http://MILVUS-1:19530/");
        assertThat(ep.toString(), equalTo("http://milvus-1:19530"));
        assertThat(ep.searchUri().toString(), equalTo("http://milvus-1:19530/v2/vectordb/entities/search"));
        expectThrows(IllegalArgumentException.class, () -> MilvusEndpoint.parse("ftp://milvus:19530"));
        expectThrows(IllegalArgumentException.class, () -> MilvusEndpoint.parse("http://user:pass@milvus:19530"));
        expectThrows(IllegalArgumentException.class, () -> MilvusEndpoint.parse("http://milvus:19530?a=1"));
    }

    public void testQueryOptionsXContentAndStreamRoundTrip() throws Exception {
        MilvusQueryOptions orig = new MilvusQueryOptions(
            "tenant_db",
            128,
            16,
            0.3f,
            0.9f,
            List.of("p_{shard_id}"),
            "eventually",
            false
        );
        assertThat(orig.consistencyLevel(), equalTo("Eventually"));

        try (BytesStreamOutput out = new BytesStreamOutput()) {
            orig.writeTo(out);
            MilvusQueryOptions fromStream = MilvusQueryOptions.readFrom(out.bytes().streamInput());
            assertThat(fromStream, equalTo(orig));
        }

        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.startObject();
            orig.writeXContentFields(b, ToXContent.EMPTY_PARAMS);
            b.endObject();
            byte[] bytes = BytesReference.toBytes(BytesReference.bytes(b));
            try (XContentParser p = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, bytes)) {
                assertThat(p.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
                MilvusQueryOptions fromJson = MilvusQueryOptions.fromXContent(p);
                assertThat(fromJson, equalTo(orig));
            }
        }
    }

    public void testHardenedProtocolClassificationExactIdsAndValidation() throws Exception {
        // H7: MilvusProtocolException must extend BackendProtocolException
        assertTrue(new MilvusProtocolException("bad") instanceof BackendProtocolException);

        // H8: Long.MAX_VALUE succeeds; > Long.MAX_VALUE, float IDs, VarChar PKs, and negative PKs throw MilvusProtocolException
        String maxLongJson = "{\"code\":0,\"data\":[{\"id\":9223372036854775807,\"distance\":0.5}]}";
        KnnHitList maxLongHits = MilvusCodec.parseSearchResponse(
            maxLongJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            true,
            DistanceMetric.COSINE
        );
        assertThat(maxLongHits.ids()[0], equalTo(Long.MAX_VALUE));

        String overflowIdJson = "{\"code\":0,\"data\":[{\"id\":9223372036854775808,\"distance\":0.5}]}";
        expectThrows(
            MilvusProtocolException.class,
            () -> MilvusCodec.parseSearchResponse(overflowIdJson.getBytes(StandardCharsets.UTF_8), "ext_id", 10, true, DistanceMetric.COSINE)
        );
        String floatIdJson = "{\"code\":0,\"data\":[{\"id\":9007199254740993.0,\"distance\":0.5}]}";
        expectThrows(
            MilvusProtocolException.class,
            () -> MilvusCodec.parseSearchResponse(floatIdJson.getBytes(StandardCharsets.UTF_8), "ext_id", 10, true, DistanceMetric.COSINE)
        );
        String uuidPkJson = "{\"code\":0,\"data\":[{\"id\":\"uuid-abc\",\"distance\":0.5}]}";
        expectThrows(
            MilvusProtocolException.class,
            () -> MilvusCodec.parseSearchResponse(uuidPkJson.getBytes(StandardCharsets.UTF_8), "ext_id", 10, true, DistanceMetric.COSINE)
        );
        String negativePkJson = "{\"code\":0,\"data\":[{\"id\":-5,\"distance\":0.5}]}";
        expectThrows(
            MilvusProtocolException.class,
            () -> MilvusCodec.parseSearchResponse(negativePkJson.getBytes(StandardCharsets.UTF_8), "ext_id", 10, true, DistanceMetric.COSINE)
        );

        // L6: non-numeric code and non-array data rejected
        expectThrows(
            MilvusProtocolException.class,
            () -> MilvusCodec.parseSearchResponse("{\"code\":\"0\",\"data\":[]}".getBytes(StandardCharsets.UTF_8), "ext_id", 10, true, DistanceMetric.COSINE)
        );
        expectThrows(
            MilvusProtocolException.class,
            () -> MilvusCodec.parseSearchResponse("{\"code\":0,\"data\":{}}".getBytes(StandardCharsets.UTF_8), "ext_id", 10, true, DistanceMetric.COSINE)
        );

        // L6: mismatched nesting ([)] rejected; > 64 partitions rejected in XContent; float ef rejected
        expectThrows(IllegalArgumentException.class, () -> MilvusQueryOptions.validateFilterExpression("a in ([1, 2)]"));
        StringBuilder tooManyParts = new StringBuilder("{\"partition_names\":[");
        for (int i = 0; i <= MilvusQueryOptions.MAX_PARTITIONS; i++) {
            if (i > 0) tooManyParts.append(',');
            tooManyParts.append("\"p").append(i).append('"');
        }
        tooManyParts.append("]}");
        try (XContentParser p = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, tooManyParts.toString())) {
            assertThat(p.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
            expectThrows(Exception.class, () -> MilvusQueryOptions.fromXContent(p));
        }
        try (XContentParser p = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, "{\"ef\": 64.5}")) {
            assertThat(p.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
            expectThrows(ParsingException.class, () -> MilvusQueryOptions.fromXContent(p));
        }
        try (XContentParser p = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, "{\"nprobe\": 16.0}")) {
            assertThat(p.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
            expectThrows(ParsingException.class, () -> MilvusQueryOptions.fromXContent(p));
        }

        // M9: {"code":0,"data":null} -> empty hit list, and excess hits beyond maxHits are cleanly skipped
        KnnHitList nullDataHits = MilvusCodec.parseSearchResponse(
            "{\"code\":0,\"data\":null}".getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            true,
            DistanceMetric.COSINE
        );
        assertTrue(nullDataHits.isEmpty());

        String excessHitsJson = "{\"code\":0,\"data\":[{\"id\":11,\"distance\":0.8},{\"id\":22,\"distance\":0.6},{\"id\":\"malformed-past-cap\",\"distance\":0.1}]}";
        KnnHitList cappedHits = MilvusCodec.parseSearchResponse(
            excessHitsJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            2,
            true,
            DistanceMetric.COSINE
        );
        assertThat(cappedHits.size(), equalTo(2));
        assertThat(cappedHits.ids()[0], equalTo(11L));
        assertThat(cappedHits.ids()[1], equalTo(22L));

        // M10: validateIdentifier strictly enforces ^[a-zA-Z_][a-zA-Z0-9_]{0,254}$
        MilvusQueryOptions.validateIdentifier("field", "_valid_col_1");
        for (String badIdent : List.of("1col", "meta.ext_id", "my-col")) {
            expectThrows(IllegalArgumentException.class, () -> MilvusQueryOptions.validateIdentifier("field", badIdent));
        }

        // M15/L6: truncated JSON, empty body, missing code+data, float code rejected
        for (String badJson : List.of("", "{bad", "{}", "{\"code\":0.0,\"data\":[]}")) {
            expectThrows(
                MilvusProtocolException.class,
                () -> MilvusCodec.parseSearchResponse(badJson.getBytes(StandardCharsets.UTF_8), "ext_id", 10, true, DistanceMetric.COSINE)
            );
        }

        // L6: MilvusEndpoint redacts userinfo credentials in malformed/unsupported URLs
        for (String badUrl : List.of("http://bob:p4ssw0rd@bad host:19530", "ftp://bob:p4ssw0rd@127.0.0.1:19530")) {
            IllegalArgumentException urlEx = expectThrows(IllegalArgumentException.class, () -> MilvusEndpoint.parse(badUrl));
            assertFalse("error must redact username: " + urlEx.getMessage(), urlEx.getMessage().contains("bob"));
            assertFalse("error must redact password: " + urlEx.getMessage(), urlEx.getMessage().contains("p4ssw0rd"));
        }

        // M7: scatter_gather with max_concurrent_requests < endpoints.size() rejected at config validation
        MilvusDriverFactory factory = new MilvusDriverFactory();
        Settings badScatter = Settings.builder()
            .putList("external_knn.providers.m1.endpoints", "http://127.0.0.1:19530", "http://127.0.0.1:19531")
            .put("external_knn.providers.m1.scatter_gather", true)
            .put("external_knn.providers.m1.max_concurrent_requests", 1)
            .build();
        expectThrows(IllegalArgumentException.class, () -> factory.validateProviderSettings("m1", badScatter));

        // Score converter non-finite edge cases return 0.0f
        assertThat(MilvusScoreConverter.toElasticsearchScore(DistanceMetric.COSINE, Double.NaN), equalTo(0.0f));
        assertThat(MilvusScoreConverter.toElasticsearchScore(DistanceMetric.L2, Double.POSITIVE_INFINITY), equalTo(0.0f));
        assertThat(MilvusScoreConverter.toElasticsearchScore(DistanceMetric.IP, Double.NEGATIVE_INFINITY), equalTo(0.0f));

        // Dotted keyword subfield id_field (e.g. ext_id.keyword) and _id allowed when id_from_primary_key=true,
        // while dotted id_field is still rejected when id_from_primary_key=false
        Settings milvusPkSettings = Settings.builder()
            .putList("external_knn.providers.m1.endpoints", "http://127.0.0.1:19530")
            .put("external_knn.providers.m1.id_from_primary_key", true)
            .build();
        try (
            MilvusKnnDriver driver = new MilvusKnnDriver(
                "m1",
                milvusPkSettings,
                Settings.EMPTY,
                new DriverContext(Runnable::run, null, null, 4, null)
            )
        ) {
            driver.validateRequest(new KnnSearchRequest("col_1", "emb", new float[] { 1f }, "ext_id.keyword", 5, null, null, null), false);
            driver.validateRequest(new KnnSearchRequest("col_1", "emb", new float[] { 1f }, "_id", 5, null, null, null), false);
            MilvusQueryOptions scalarModeOpts = new MilvusQueryOptions(null, null, null, null, null, null, null, false);
            expectThrows(
                DriverQueryValidationException.class,
                () -> driver.validateRequest(
                    new KnnSearchRequest("col_1", "emb", new float[] { 1f }, "ext_id.keyword", 5, null, null, scalarModeOpts),
                    false
                )
            );
        }
    }
}
