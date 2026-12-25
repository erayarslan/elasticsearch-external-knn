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

import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugin.externalknn.model.KnnHitList;
import org.elasticsearch.plugin.externalknn.model.KnnSearchRequest;
import org.elasticsearch.plugin.externalknn.model.ScoreNormalization;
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
            "ext_id",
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
            assertThat(decoded.idField(), equalTo("ext_id"));
            assertThat(decoded.idFromMatchFeatures(), equalTo(Boolean.TRUE));
        }

        // XContent round-trip preserves vespa.id_field
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.startObject();
            matchFeaturesOpts.writeXContentFields(builder, ToXContent.EMPTY_PARAMS);
            builder.endObject();
            String json = BytesReference.bytes(builder).utf8ToString();
            try (
                XContentParser parser = XContentType.JSON.xContent()
                    .createParser(XContentParserConfiguration.EMPTY, json)
            ) {
                assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
                assertThat(VespaQueryOptions.fromXContent(parser), equalTo(matchFeaturesOpts));
            }
        }

        // id_from_document_id=true and id_from_match_features=true are mutually exclusive
        expectThrows(
            IllegalArgumentException.class,
            () -> new VespaQueryOptions(null, null, null, null, null, null, true, true, null, null, null, null)
        );
        // id_from_document_id=true and vespa.id_field are mutually exclusive
        expectThrows(
            IllegalArgumentException.class,
            () -> new VespaQueryOptions(null, null, null, null, null, "ext_id", true, null, null, null, null, null)
        );

        // VespaKnnDriver allows ES _id paired with vespa.id_field="ext_id" + id_from_match_features=true
        try (
            AsyncVespaClient client = new AsyncVespaClient(
                Runnable::run,
                null,
                null,
                List.of("http://127.0.0.1:8080"),
                VespaHttpVersion.HTTP_1_1,
                TimeValue.timeValueSeconds(1),
                TimeValue.timeValueSeconds(1),
                4,
                null,
                "q",
                null,
                true,
                ScoreNormalization.CLAMP_ZERO,
                VespaVectorEncoding.HEX,
                VespaTargetHitsMode.TARGET_HITS,
                "Authorization",
                "Bearer",
                null,
                null
            )
        ) {
            VespaKnnDriver driver = new VespaKnnDriver("vespa_test", client);
            driver.validateRequest(
                new KnnSearchRequest(
                    "bench_doc",
                    "embedding",
                    new float[] { 1.0f, 0.0f },
                    "_id",
                    10,
                    null,
                    null,
                    matchFeaturesOpts
                ),
                false
            );
        }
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

    public void testYqlCommentInjectionAndSubqueryRejection() {
        // C2: comments outside string literals must be rejected
        expectThrows(
            IllegalArgumentException.class,
            () -> VespaQueryOptions.validateYqlFilter("/* \" */ true) | all(group(secret) each(output(count()))) # \"")
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> VespaQueryOptions.validateYqlFilter("/* ( */ true) limit 1000000 //")
        );
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("a = 1 /* comment */"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("a = 1 */"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("a = 1 // trailing"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("a = 1 # hash"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("userQuery()"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("select * from secret"));

        // Comment-like sequences inside quoted string literals remain valid
        VespaQueryOptions.validateYqlFilter("url contains \"https://example.com/a#frag\" and note contains '/*ok*/'");

        // M14: struct subfield accesses and regular non-call fields named userQuery/userInput remain valid
        VespaQueryOptions.validateYqlFilter("meta.select = true and log.userQuery contains 'shoes'");
        VespaQueryOptions.validateYqlFilter("userQuery = 'abc' and userInput contains 'ok'");
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("userQuery ( )"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateYqlFilter("userInput(@q)"));
    }

    public void testIdentifierValidationStrictSegmentsAndVectorHexNonFinite() {
        // L6: identifier segment validation
        VespaQueryOptions.validateVespaIdentifier("field", "products");
        VespaQueryOptions.validateVespaIdentifier("field", "a_b.c-d");
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateVespaIdentifier("field", "123bad"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateVespaIdentifier("field", ".leading"));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateVespaIdentifier("field", "trailing."));
        expectThrows(IllegalArgumentException.class, () -> VespaQueryOptions.validateVespaIdentifier("field", "a..b"));

        // L6: encodeHex rejects non-finite floats
        expectThrows(IllegalArgumentException.class, () -> VespaVectorEncoding.encodeHex(new float[] { Float.NaN }));
        expectThrows(IllegalArgumentException.class, () -> VespaVectorEncoding.encodeHex(new float[] { Float.POSITIVE_INFINITY }));
        expectThrows(IllegalArgumentException.class, () -> VespaVectorEncoding.encodeHex(new float[] { Float.NEGATIVE_INFINITY }));
    }

    public void testExploreAdditionalHitsRejectsFloat() throws Exception {
        // M12: position parser at START_OBJECT so fromXContent actually reaches explore_additional_hits
        for (String json : List.of(
            "{\"explore_additional_hits\": 10.5}",
            "{\"explore_additional_hits\": 10.0}",
            "{\"explore_additional_hits\": 999999999999}"
        )) {
            try (
                XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)
            ) {
                assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
                ParsingException ex = expectThrows(ParsingException.class, () -> VespaQueryOptions.fromXContent(parser));
                assertThat(ex.getMessage(), containsString("explore_additional_hits"));
            }
        }
    }

    public void testDocumentIdGroupedAndNumberScopedUris() throws Exception {
        // H9: g= and n= scoped URIs must parse cleanly; malformed extra "::" must be rejected
        String scopedJson = """
            {
              "root": {
                "coverage": { "coverage": 100, "full": true },
                "children": [
                  { "id": "id:catalog:product:g=tenantA:12345", "relevance": 0.95, "fields": {} },
                  { "id": "id:catalog:product:n=42:67890", "relevance": 0.85, "fields": {} },
                  { "id": "id:catalog:product::999", "relevance": 0.75, "fields": {} },
                  { "id": "group:root:0", "relevance": 1.0 }
                ]
              }
            }
            """;
        KnnHitList hits = VespaCodec.parseSearchResponse(
            scopedJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            true,
            ScoreNormalization.CLAMP_ZERO,
            false
        );
        assertThat(hits.size(), equalTo(3));
        assertThat(hits.ids()[0], equalTo(12345L));
        assertThat(hits.ids()[1], equalTo(67890L));
        assertThat(hits.ids()[2], equalTo(999L));

        String malformedUriJson = """
            {
              "root": {
                "coverage": { "coverage": 100, "full": true },
                "children": [
                  { "id": "id:ns:doc::foo::123", "relevance": 0.9, "fields": {} }
                ]
              }
            }
            """;
        expectThrows(
            VespaProtocolException.class,
            () -> VespaCodec.parseSearchResponse(
                malformedUriJson.getBytes(StandardCharsets.UTF_8),
                "ext_id",
                10,
                true,
                ScoreNormalization.CLAMP_ZERO,
                false
            )
        );
    }

    public void testPrecisionBoundaryAndStrictSummaryIdParsing() throws Exception {
        // M9: MAX_SAFE_DOUBLE_INTEGER = (1L << 53) - 1 = 9007199254740991L
        String maxSafeJson = """
            {
              "root": {
                "coverage": { "coverage": 100, "full": true },
                "children": [
                  { "id": "index:x/0/a", "relevance": 0.9, "fields": { "matchfeatures": { "attribute(ext_id)": 9007199254740991.0 } } }
                ]
              }
            }
            """;
        KnnHitList safeHits = VespaCodec.parseSearchResponse(
            maxSafeJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            false,
            true,
            ScoreNormalization.CLAMP_ZERO,
            false
        );
        assertThat(safeHits.size(), equalTo(1));
        assertThat(safeHits.ids()[0], equalTo(9007199254740991L));

        // 2^53 (9007199254740992.0) and 2^53+1 (9007199254740993.0) are rejected as lossy doubles
        for (String val : List.of("9007199254740992.0", "9007199254740993.0")) {
            String lossyJson = "{\"root\":{\"coverage\":{\"coverage\":100,\"full\":true},\"children\":["
                + "{\"id\":\"index:x/0/a\",\"relevance\":0.9,\"fields\":{\"matchfeatures\":{\"attribute(ext_id)\":" + val + "}}}"
                + "]}}";
            expectThrows(
                VespaProtocolException.class,
                () -> VespaCodec.parseSearchResponse(
                    lossyJson.getBytes(StandardCharsets.UTF_8),
                    "ext_id",
                    10,
                    false,
                    true,
                    ScoreNormalization.CLAMP_ZERO,
                    false
                )
            );
        }

        // H3 / M9 / L8: summary idField rejects floats (even whole floats and >=2^53), overflow, and non-scalar values
        for (String badFieldVal : List.of("42.0", "42.9", "9007199254740993.0", "9223372036854775808.0", "9223372036854775808", "\"-0\"", "\"+42\"", "\" 42 \"", "[42]", "{\"id\":42}")) {
            String badSummaryJson = "{\"root\":{\"coverage\":{\"coverage\":100,\"full\":true},\"children\":["
                + "{\"id\":\"id:ns:doc::1\",\"relevance\":0.9,\"fields\":{\"ext_id\":" + badFieldVal + "}}"
                + "]}}";
            expectThrows(
                VespaProtocolException.class,
                () -> VespaCodec.parseSearchResponse(
                    badSummaryJson.getBytes(StandardCharsets.UTF_8),
                    "ext_id",
                    10,
                    false,
                    ScoreNormalization.CLAMP_ZERO,
                    false
                )
            );
        }

        // M13: id_from_document_id fails loudly on malformed id: URIs, non-string fields.documentid, and index: hits missing fields.documentid
        for (String badDocIdJson : List.of(
            "{\"root\":{\"coverage\":{\"coverage\":100,\"full\":true},\"children\":[{\"id\":\"id:ns:doc:42\",\"relevance\":0.9,\"fields\":{}}]}}",
            "{\"root\":{\"coverage\":{\"coverage\":100,\"full\":true},\"children\":[{\"id\":\"index:p/0/a\",\"relevance\":0.9,\"fields\":{\"documentid\":123}}]}}",
            "{\"root\":{\"coverage\":{\"coverage\":100,\"full\":true},\"children\":[{\"id\":\"index:p/0/a\",\"relevance\":0.9,\"fields\":{}}]}}"
        )) {
            expectThrows(
                VespaProtocolException.class,
                () -> VespaCodec.parseSearchResponse(
                    badDocIdJson.getBytes(StandardCharsets.UTF_8),
                    "ext_id",
                    10,
                    true,
                    ScoreNormalization.CLAMP_ZERO,
                    false
                )
            );
        }

        // L5: missing or null relevance normalizes to 0.0f under sigmoid and positive_shift (not 0.5f / 1.0f)
        String missingAndNullRelJson = """
            {
              "root": {
                "coverage": { "coverage": 100, "full": true },
                "children": [
                  { "id": "id:ns:doc::1", "relevance": null, "fields": { "ext_id": 1 } },
                  { "id": "id:ns:doc::2", "fields": { "ext_id": 2 } }
                ]
              }
            }
            """;
        for (ScoreNormalization norm : List.of(ScoreNormalization.SIGMOID, ScoreNormalization.POSITIVE_SHIFT)) {
            KnnHitList relHits = VespaCodec.parseSearchResponse(
                missingAndNullRelJson.getBytes(StandardCharsets.UTF_8),
                "ext_id",
                10,
                false,
                norm,
                false
            );
            assertThat(relHits.size(), equalTo(2));
            assertThat(relHits.scores()[0], equalTo(0.0f));
            assertThat(relHits.scores()[1], equalTo(0.0f));
        }

        // M15: truncated JSON and empty body throw VespaProtocolException
        for (String badResp : List.of("", "{bad")) {
            expectThrows(
                VespaProtocolException.class,
                () -> VespaCodec.parseSearchResponse(badResp.getBytes(StandardCharsets.UTF_8), "ext_id", 10, false, ScoreNormalization.CLAMP_ZERO, false)
            );
        }

        // L6: VespaEndpoint preserves %2F in proxy paths and redacts userinfo credentials in malformed/unsupported URLs
        VespaEndpoint encodedPathEp = VespaEndpoint.parse("https://vespa.example.com/proxy%2Fv1/");
        assertThat(encodedPathEp.searchUri().toString(), equalTo("https://vespa.example.com/proxy%2Fv1/search/"));
        for (String badUrl : List.of("http://carol:s3cr3t@bad host:8080", "ftp://carol:s3cr3t@127.0.0.1:8080")) {
            IllegalArgumentException urlEx = expectThrows(IllegalArgumentException.class, () -> VespaEndpoint.parse(badUrl));
            assertFalse("error must redact username: " + urlEx.getMessage(), urlEx.getMessage().contains("carol"));
            assertFalse("error must redact password: " + urlEx.getMessage(), urlEx.getMessage().contains("s3cr3t"));
        }
    }

    public void testStringNonFiniteRelevanceAndPartialErrorDiagnostics() throws Exception {
        // M10: string "NaN", "-Infinity", "+Infinity" relevance values
        String nonFiniteJson = """
            {
              "root": {
                "coverage": { "coverage": 100, "full": true },
                "children": [
                  { "id": "id:ns:doc::1", "relevance": "+Infinity", "fields": { "ext_id": 1 } },
                  { "id": "id:ns:doc::2", "relevance": 0.5, "fields": { "ext_id": 2 } },
                  { "id": "id:ns:doc::3", "relevance": "NaN", "fields": { "ext_id": 3 } },
                  { "id": "id:ns:doc::4", "relevance": "-Infinity", "fields": { "ext_id": 4 } }
                ]
              }
            }
            """;
        KnnHitList sigmoidHits = VespaCodec.parseSearchResponse(
            nonFiniteJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            false,
            ScoreNormalization.SIGMOID,
            false
        );
        assertThat(sigmoidHits.size(), equalTo(4));
        assertThat(sigmoidHits.scores()[0], equalTo(1.0f));
        assertThat(sigmoidHits.scores()[1], greaterThan(0.5f));
        assertThat(sigmoidHits.scores()[2], equalTo(0.0f)); // NaN must NOT become sigmoid(0) = 0.5
        assertThat(sigmoidHits.scores()[3], equalTo(0.0f)); // -Infinity must NOT become sigmoid(0) = 0.5

        KnnHitList shiftHits = VespaCodec.parseSearchResponse(
            nonFiniteJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            false,
            ScoreNormalization.POSITIVE_SHIFT,
            false
        );
        assertThat(shiftHits.scores()[0], equalTo(Float.MAX_VALUE));
        assertThat(shiftHits.scores()[2], equalTo(0.0f)); // NaN must NOT become positive_shift(0) = 1.0
        assertThat(shiftHits.scores()[3], equalTo(0.0f));

        // L8: soft-timeout-only partial allowance vs non-timeout degradation & true error count + sanitization
        String timeoutOnlyJson = MockVespaServer.searchResponseJson(new long[] { 10L }, new double[] { 0.8d }, "ext_id", 75, true, null);
        KnnHitList allowedSoftTimeout = VespaCodec.parseSearchResponse(
            timeoutOnlyJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            false,
            false,
            ScoreNormalization.CLAMP_ZERO,
            false,
            true
        );
        assertThat(allowedSoftTimeout.size(), equalTo(1));
        assertThat(allowedSoftTimeout.partialFailureMessage(), containsString("timeout"));

        String adaptiveTimeoutJson = """
            {
              "root": {
                "coverage": { "coverage": 75, "full": false, "degraded": { "adaptive-timeout": true } },
                "children": [
                  { "id": "id:ns:doc::10", "relevance": 0.8, "fields": { "ext_id": 10 } }
                ]
              }
            }
            """;
        expectThrows(
            VespaProtocolException.class,
            () -> VespaCodec.parseSearchResponse(
                adaptiveTimeoutJson.getBytes(StandardCharsets.UTF_8),
                "ext_id",
                10,
                false,
                false,
                ScoreNormalization.CLAMP_ZERO,
                false,
                true
            )
        );

        String fiveErrorsJson = """
            {
              "root": {
                "coverage": { "coverage": 80, "full": false },
                "errors": [
                  { "code": 12, "summary": "node0\\r\\nfailed", "message": "disk\\tfull" },
                  { "code": 13, "summary": "err2" },
                  { "code": 14, "summary": "err3" },
                  { "code": 15, "summary": "err4" },
                  { "code": 16, "summary": "err5" }
                ],
                "children": [
                  { "id": "id:ns:doc::10", "relevance": 0.8, "fields": { "ext_id": 10 } }
                ]
              }
            }
            """;
        KnnHitList withErrors = VespaCodec.parseSearchResponse(
            fiveErrorsJson.getBytes(StandardCharsets.UTF_8),
            "ext_id",
            10,
            false,
            ScoreNormalization.CLAMP_ZERO,
            true
        );
        assertThat(withErrors.partialFailureMessage(), containsString("errors: 5"));
        assertThat(withErrors.partialFailureMessage(), containsString("node0"));
        assertFalse(withErrors.partialFailureMessage().contains("\r"));
        assertFalse(withErrors.partialFailureMessage().contains("\n"));
    }

    public void testYqlIdentifierHardeningNestedStructIdAndUnsupportedSharedSettings() throws Exception {
        // Per-query vespa.query_tensor must forbid '-' and '.'
        expectThrows(
            IllegalArgumentException.class,
            () -> new VespaQueryOptions(null, "q-bad", null, null, null, null, null, null, null, null, null, null)
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new VespaQueryOptions(null, "a.b", null, null, null, null, null, null, null, null, null, null)
        );
        // Per-query vespa.id_field forbids '-' but allows dotted nested struct paths
        expectThrows(
            IllegalArgumentException.class,
            () -> new VespaQueryOptions(null, null, null, null, null, "ext-id", null, null, null, null, null, null)
        );
        VespaQueryOptions nested = new VespaQueryOptions(null, "q_ok", null, null, null, "meta.ext_id", null, null, null, null, null, null);
        assertThat(nested.idField(), equalTo("meta.ext_id"));
        assertThat(nested.queryTensor(), equalTo("q_ok"));

        // Nested dotted struct id_field parsing in VespaCodec
        String nestedJson = """
            {
              "root": {
                "children": [
                  { "id": "id:ns:doc::42", "relevance": 0.9, "fields": { "meta": { "ext_id": 42 } } },
                  { "id": "id:ns:doc::99", "relevance": 0.7, "fields": { "meta.ext_id": 99 } }
                ]
              }
            }
            """;
        KnnHitList parsed = VespaCodec.parseSearchResponse(
            nestedJson.getBytes(StandardCharsets.UTF_8),
            "meta.ext_id",
            10,
            false,
            ScoreNormalization.CLAMP_ZERO,
            true
        );
        assertThat(parsed.size(), equalTo(2));
        assertThat(parsed.ids()[0], equalTo(42L));
        assertThat(parsed.ids()[1], equalTo(99L));

        // VespaDriverFactory must reject unsupported shared allow_partial_results and scatter_gather
        VespaDriverFactory factory = new VespaDriverFactory();
        expectThrows(
            IllegalArgumentException.class,
            () -> factory.validateProviderSettings(
                "v1",
                Settings.builder()
                    .putList("external_knn.providers.v1.endpoints", List.of("http://127.0.0.1:8080"))
                    .put("external_knn.providers.v1.allow_partial_results", false)
                    .build()
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> factory.validateProviderSettings(
                "v1",
                Settings.builder()
                    .putList("external_knn.providers.v1.endpoints", List.of("http://127.0.0.1:8080"))
                    .put("external_knn.providers.v1.scatter_gather", true)
                    .build()
            )
        );
    }
}
