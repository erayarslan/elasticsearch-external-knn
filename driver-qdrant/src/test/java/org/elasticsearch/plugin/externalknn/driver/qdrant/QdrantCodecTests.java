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

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.model.DistanceMetric;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.test.ESTestCase;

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
    }
}
