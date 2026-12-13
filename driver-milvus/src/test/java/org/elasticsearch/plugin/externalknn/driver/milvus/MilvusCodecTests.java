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
import org.elasticsearch.common.io.stream.BytesStreamOutput;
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
}
