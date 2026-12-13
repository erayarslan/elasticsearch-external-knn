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

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.ScoreNormalization;
import org.elasticsearch.test.ESTestCase;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class VespaCodecTests extends ESTestCase {

    public void testBuildYqlWithAnnotationsAndFilter() {
        String yql = VespaCodec.buildYql(
            "products",
            "embedding",
            "ext_id",
            50,
            "q_vec",
            "in_stock = true and category contains 'audio'",
            false,
            VespaTargetHitsMode.TARGET_HITS,
            200,
            true
        );
        assertThat(
            yql,
            equalTo(
                "select ext_id from products where {targetHits:50, approximate:true, hnsw.exploreAdditionalHits:200}"
                    + "nearestNeighbor(embedding,q_vec) and (in_stock = true and category contains 'audio')"
            )
        );
    }

    public void testBuildYqlWithWildcardSourcesAndDocumentIdAndTotalTargetHits() {
        String yql = VespaCodec.buildYql(
            "*",
            "emb",
            "ext_id",
            10,
            "q",
            null,
            true,
            VespaTargetHitsMode.TOTAL_TARGET_HITS,
            null,
            false
        );
        assertThat(
            yql,
            equalTo("select documentid from sources * where {totalTargetHits:10, approximate:false}nearestNeighbor(emb,q)")
        );
    }

    public void testHexTensorEncodingBigEndianIeee754() {
        // 1.0f = 0x3f800000, -2.0f = 0xc0000000
        String hex = VespaVectorEncoding.encodeHex(new float[] { 1.0f, -2.0f });
        assertThat(hex, equalTo("3f800000c0000000"));
    }

    public void testBuildSearchRequestJsonArrayAndHex() throws Exception {
        byte[] arrayBody = VespaCodec.buildSearchRequestJson(
            "products",
            "embedding",
            new float[] { 1.0f, 0.5f },
            "ext_id",
            25,
            "q",
            "in_stock = true",
            "semantic_hnsw",
            "id_only",
            false,
            VespaTargetHitsMode.TARGET_HITS,
            100,
            null,
            VespaVectorEncoding.ARRAY,
            true,
            75L
        );
        String arrayJson = new String(arrayBody, StandardCharsets.UTF_8);
        assertThat(arrayJson, containsString("\"hits\":25"));
        assertThat(arrayJson, containsString("\"timeout\":\"75ms\""));
        assertThat(arrayJson, containsString("\"ranking.profile\":\"semantic_hnsw\""));
        assertThat(arrayJson, containsString("\"ranking.softtimeout.enable\":true"));
        assertThat(arrayJson, containsString("\"presentation.summary\":\"id_only\""));
        assertThat(arrayJson, containsString("\"input.query(q)\":[1.0,0.5]"));

        byte[] hexBody = VespaCodec.buildSearchRequestJson(
            "products",
            "embedding",
            new float[] { 1.0f, -2.0f },
            "ext_id",
            10,
            "q",
            null,
            null,
            null,
            true,
            VespaTargetHitsMode.TARGET_HITS,
            null,
            null,
            VespaVectorEncoding.HEX,
            false,
            50L
        );
        String hexJson = new String(hexBody, StandardCharsets.UTF_8);
        assertThat(hexJson, containsString("\"input.query(q)\":\"3f800000c0000000\""));
        assertFalse(hexJson.contains("ranking.profile"));
        assertFalse(hexJson.contains("presentation.summary"));
    }

    public void testParseSearchResponseFieldIdAndDocumentId() throws Exception {
        String json = MockVespaServer.searchResponseJson(new long[] { 101L, 202L, 303L }, new double[] { 0.95d, 0.42d, -0.5d }, "ext_id");

        KnnHitList fieldHits = VespaCodec.parseSearchResponse(
            json.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            false,
            ScoreNormalization.CLAMP_ZERO,
            true
        );
        assertThat(fieldHits.size(), equalTo(3));
        assertThat(fieldHits.partialFailureMessage(), nullValue());
        assertThat(fieldHits.ids()[0], equalTo(101L));
        assertThat((double) fieldHits.scores()[0], closeTo(0.95d, 1e-5));
        assertThat(fieldHits.ids()[2], equalTo(303L));
        assertThat(fieldHits.scores()[2], equalTo(0.0f)); // clamped

        // Using positive_shift preserves strictly positive score even for -0.5 relevance
        KnnHitList docIdHits = VespaCodec.parseSearchResponse(
            json.getBytes(StandardCharsets.UTF_8),
            "unused_field",
            2, // cap at k=2
            true,
            ScoreNormalization.POSITIVE_SHIFT,
            true
        );
        assertThat(docIdHits.size(), equalTo(2));
        assertThat(docIdHits.ids()[0], equalTo(101L));
        assertThat(docIdHits.ids()[1], equalTo(202L));
        assertThat(docIdHits.scores()[0], greaterThan(docIdHits.scores()[1]));
    }

    public void testParseSearchResponsePartialCoverageAndErrors() throws Exception {
        String degradedJson = MockVespaServer.searchResponseJson(new long[] { 7L }, new double[] { 0.8d }, "ext_id", 66, true, null);
        KnnHitList partial = VespaCodec.parseSearchResponse(
            degradedJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            false,
            ScoreNormalization.CLAMP_ZERO,
            true
        );
        assertThat(partial.size(), equalTo(1));
        assertThat(partial.partialFailureMessage(), notNullValue());
        assertThat(partial.partialFailureMessage(), containsString("66%"));
        assertThat(partial.partialFailureMessage(), containsString("timeout"));

        // When allowPartialCoverage=false, partial coverage fails loudly
        expectThrows(
            VespaProtocolException.class,
            () -> VespaCodec.parseSearchResponse(
                degradedJson.getBytes(StandardCharsets.UTF_8),
                "ext_id",
                10,
                false,
                ScoreNormalization.CLAMP_ZERO,
                false
            )
        );

        // Fatal error with zero hits always fails even when allowPartialCoverage=true
        String fatalErrJson = MockVespaServer.searchResponseJson(new long[0], new double[0], "ext_id", 0, false, "Invalid YQL");
        expectThrows(
            VespaProtocolException.class,
            () -> VespaCodec.parseSearchResponse(
                fatalErrJson.getBytes(StandardCharsets.UTF_8),
                "ext_id",
                10,
                false,
                ScoreNormalization.CLAMP_ZERO,
                true
            )
        );
    }

    public void testYqlFilterAndIdentifierValidation() {
        VespaQueryOptions.validateYqlFilter("in_stock = true and (price >= 10 or tag contains 'sale')");
        VespaQueryOptions.validateYqlFilter("text contains \"a;b\""); // semicolon inside quotes is allowed

        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("in_stock = true; drop"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("in_stock = true | all(group(cat))"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("nearestNeighbor(emb, q)"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("userInput(@q)"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("{targetHits:100"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("(a = 1"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("a = 'unterminated"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("a = 1\nb = 2"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateVespaIdentifier("index", "prod; drop"));
    }

    public void testCoverageFullFalseAndFieldsDocumentIdExtraction() throws Exception {
        // coverage=100 rounded, but full=false -> MUST be treated as partial coverage!
        String fullFalseJson = """
            {
              "root": {
                "coverage": { "coverage": 100, "full": false, "results": 3, "resultsFull": 2 },
                "children": [
                  { "id": "index:products/0/deadbeef", "relevance": 0.92, "fields": { "documentid": "id:ns:products::42" } },
                  { "id": "group:root:0", "relevance": 1.0 }
                ]
              }
            }
            """;
        KnnHitList partial = VespaCodec.parseSearchResponse(
            fullFalseJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            true,
            ScoreNormalization.CLAMP_ZERO,
            true
        );
        assertThat(partial.size(), equalTo(1));
        assertThat(partial.ids()[0], equalTo(42L));
        assertThat(partial.partialFailureMessage(), notNullValue());
        assertThat(partial.partialFailureMessage(), containsString("full=false"));

        expectThrows(
            VespaProtocolException.class,
            () -> VespaCodec.parseSearchResponse(
                fullFalseJson.getBytes(StandardCharsets.UTF_8),
                "ext_id",
                10,
                true,
                ScoreNormalization.CLAMP_ZERO,
                false
            )
        );
    }

    public void testVespaEndpointCanonicalDeduplicationAndRestrictedAuthHeaders() {
        List<VespaEndpoint> deduped = VespaEndpoint.parseList(
            List.of("https://Vespa.Example.COM:443/api%20v1/", "https://vespa.example.com/api%20v1")
        );
        assertThat(deduped.size(), equalTo(1));
        assertThat(deduped.get(0).searchUri().toString(), equalTo("https://vespa.example.com/api%20v1/search/"));

        expectThrows(
            IllegalArgumentException.class,
            () -> VespaDriverSettings.AUTH_HEADER.getConcreteSettingForNamespace("v1").get(
                org.elasticsearch.common.settings.Settings.builder()
                    .put("external_knn.providers.v1.auth_header", "Host")
                    .build()
            )
        );
    }

    public void testVespaEndpointValidation() {
        VespaEndpoint e1 = VespaEndpoint.parse("https://vespa.example.com:8443/prefix/");
        assertThat(e1.searchUri().toString(), equalTo("https://vespa.example.com:8443/prefix/search/"));

        VespaEndpoint e2 = VespaEndpoint.parse("http://127.0.0.1:8080/search/");
        assertThat(e2.searchUri().toString(), equalTo("http://127.0.0.1:8080/search/"));

        expectThrows(IllegalArgumentException.class, () -> VespaEndpoint.parse("ftp://127.0.0.1:8080"));
        expectThrows(IllegalArgumentException.class, () -> VespaEndpoint.parse("http://user:pass@127.0.0.1:8080"));
        expectThrows(IllegalArgumentException.class, () -> VespaEndpoint.parse("http://127.0.0.1:8080?foo=bar"));
    }

    public void testVespaQueryOptionsStreamRoundTrip() throws Exception {
        VespaQueryOptions original = new VespaQueryOptions(
            "semantic_hnsw",
            "q_emb",
            150,
            true,
            "id_only",
            true,
            null,
            VespaTargetHitsMode.TOTAL_TARGET_HITS,
            ScoreNormalization.SIGMOID,
            VespaVectorEncoding.HEX,
            false
        );
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            original.writeTo(out);
            VespaQueryOptions decoded = VespaQueryOptions.readFrom(out.bytes().streamInput());
            assertThat(decoded, equalTo(original));
            assertThat(decoded.hashCode(), equalTo(original.hashCode()));
        }

        VespaQueryOptions matchFeaturesOpts = new VespaQueryOptions(
            "es_cosine",
            "q_emb",
            90,
            null,
            null,
            null,
            true,
            VespaTargetHitsMode.TARGET_HITS,
            ScoreNormalization.CLAMP_ZERO,
            VespaVectorEncoding.HEX,
            false
        );
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            matchFeaturesOpts.writeTo(out);
            VespaQueryOptions decoded = VespaQueryOptions.readFrom(out.bytes().streamInput());
            assertThat(decoded, equalTo(matchFeaturesOpts));
            assertThat(decoded.idFromMatchFeatures(), equalTo(Boolean.TRUE));
        }

        // id_from_document_id=true and id_from_match_features=true are mutually exclusive
        expectThrows(
            IllegalArgumentException.class,
            () -> new VespaQueryOptions(null, null, null, null, null, true, true, null, null, null, null)
        );
    }

    public void testMatchFeaturesYqlEncodingAndResponseParsing() throws Exception {
        String yql = VespaCodec.buildYql(
            "*",
            "embedding",
            "ext_id",
            100,
            "q_embedding",
            "category contains 'cat_0'",
            false,
            true,
            VespaTargetHitsMode.TARGET_HITS,
            0,
            null
        );
        assertThat(
            yql,
            equalTo(
                "select matchfeatures from sources * where {targetHits:100, hnsw.exploreAdditionalHits:0}"
                    + "nearestNeighbor(embedding,q_embedding) and (category contains 'cat_0')"
            )
        );

        String respJson = """
            {
              "root": {
                "coverage": { "coverage": 100, "full": true, "results": 3, "resultsFull": 3 },
                "children": [
                  {
                    "id": "index:shard_0/0/abc",
                    "relevance": 0.9125,
                    "fields": { "matchfeatures": { "attribute(ext_id)": 0.0 } }
                  },
                  {
                    "id": "index:shard_1/0/def",
                    "relevance": 0.875,
                    "fields": { "matchfeatures": { "attribute(ext_id)": 4294967296.0 } }
                  },
                  {
                    "id": "index:shard_2/0/ghi",
                    "relevance": 0.80,
                    "fields": { "matchfeatures": { "ext_id": 77 } }
                  },
                  {
                    "id": "group:root:0",
                    "relevance": 1.0
                  }
                ]
              }
            }
            """;
        KnnHitList hits = VespaCodec.parseSearchResponse(
            respJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            false,
            true,
            ScoreNormalization.CLAMP_ZERO,
            false
        );
        assertThat(hits.size(), equalTo(3));
        assertThat(hits.ids()[0], equalTo(0L));
        assertThat(hits.ids()[1], equalTo(4294967296L));
        assertThat(hits.ids()[2], equalTo(77L));
        assertThat((double) hits.scores()[0], closeTo(0.9125d, 1e-5));

        // Fractional or >2^53 matchfeature ID must fail loudly rather than silently losing precision
        String fractionalJson = """
            {
              "root": {
                "coverage": { "coverage": 100, "full": true },
                "children": [
                  { "id": "index:x/0/a", "relevance": 0.9, "fields": { "matchfeatures": { "attribute(ext_id)": 12.5 } } }
                ]
              }
            }
            """;
        expectThrows(
            VespaProtocolException.class,
            () -> VespaCodec.parseSearchResponse(
                fractionalJson.getBytes(StandardCharsets.UTF_8),
                "ext_id",
                10,
                false,
                true,
                ScoreNormalization.CLAMP_ZERO,
                false
            )
        );

        String overflowJson = """
            {
              "root": {
                "coverage": { "coverage": 100, "full": true },
                "children": [
                  { "id": "index:x/0/a", "relevance": 0.9, "fields": { "matchfeatures": { "attribute(ext_id)": 9007199254740994.0 } } }
                ]
              }
            }
            """;
        expectThrows(
            VespaProtocolException.class,
            () -> VespaCodec.parseSearchResponse(
                overflowJson.getBytes(StandardCharsets.UTF_8),
                "ext_id",
                10,
                false,
                true,
                ScoreNormalization.CLAMP_ZERO,
                false
            )
        );
    }
}
