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

package org.elasticsearch.plugin.externalknn.benchmark;

import org.elasticsearch.plugin.externalknn.driver.vespa.VespaVectorEncoding;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class ExternalVsEsKnnLocalBenchmarkTests extends ESTestCase {

    public void testConfigParseValidation() {
        expectThrows(IllegalArgumentException.class, () -> ExternalVsEsKnnLocalBenchmark.Config.parse(new String[] { "--docs=0" }));
        expectThrows(IllegalArgumentException.class, () -> ExternalVsEsKnnLocalBenchmark.Config.parse(new String[] { "--ef-search=5" }));
        expectThrows(IllegalArgumentException.class, () -> ExternalVsEsKnnLocalBenchmark.Config.parse(new String[] { "--measure-iters=0" }));
        expectThrows(IllegalArgumentException.class, () -> ExternalVsEsKnnLocalBenchmark.Config.parse(new String[] { "--recall-sample=0" }));
        expectThrows(IllegalArgumentException.class, () -> ExternalVsEsKnnLocalBenchmark.Config.parse(new String[] { "--m=1" }));
        expectThrows(IllegalArgumentException.class, () -> ExternalVsEsKnnLocalBenchmark.Config.parse(new String[] { "--engines=unknown" }));
        expectThrows(
            IllegalArgumentException.class,
            () -> ExternalVsEsKnnLocalBenchmark.Config.parse(new String[] { "--vespa-feed-concurrency=0" })
        );

        ExternalVsEsKnnLocalBenchmark.Config valid = ExternalVsEsKnnLocalBenchmark.Config.parse(
            new String[] {
                "--engines=es,redis,vespa",
                "--docs=5",
                "--ef-search=5",
                "--measure-iters=10",
                "--recall-sample=2",
                "--vespa-urls=http://127.0.0.1:18081,http://127.0.0.1:18082,http://127.0.0.1:18083",
                "--vespa-config-url=http://127.0.0.1:19071/",
                "--vespa-vector-encoding=array"
            }
        );
        assertThat(valid.docs(), equalTo(5));
        assertThat(valid.efSearch(), equalTo(5));
        assertTrue(valid.enableEs());
        assertTrue(valid.enableRedis());
        assertTrue(valid.enableVespa());
        assertThat(valid.vespaUrls().size(), equalTo(3));
        assertThat(valid.vespaConfigUrl(), equalTo("http://127.0.0.1:19071"));
        assertThat(valid.vespaNodeHosts(), equalTo(List.of("vespa-1", "vespa-2", "vespa-3")));
        assertThat(valid.vespaVectorEncoding(), equalTo(VespaVectorEncoding.ARRAY));
    }

    public void testVespaExploreAdditionalHitsParity() {
        assertThat(ExternalVsEsKnnLocalBenchmark.vespaExploreAdditionalHits(10, 100), equalTo(90));
        assertThat(ExternalVsEsKnnLocalBenchmark.vespaExploreAdditionalHits(100, 100), equalTo(0));
        assertThat(ExternalVsEsKnnLocalBenchmark.vespaExploreAdditionalHits(100, 200), equalTo(100));
        assertThat(ExternalVsEsKnnLocalBenchmark.vespaExploreAdditionalHits(100, 50), equalTo(0));
    }

    public void testBuildVespaApplicationPackageZipMatchesHnswParameters() throws Exception {
        byte[] zipBytes = ExternalVsEsKnnLocalBenchmark.buildVespaApplicationPackageZip(
            768,
            24,
            256,
            List.of("vespa-1", "vespa-2", "vespa-3")
        );
        Map<String, String> entries = new HashMap<>();
        try (ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(zipBytes), StandardCharsets.UTF_8)) {
            ZipEntry entry;
            while ((entry = zis.getNextEntry()) != null) {
                entries.put(entry.getName(), new String(zis.readAllBytes(), StandardCharsets.UTF_8));
            }
        }

        assertTrue(entries.containsKey("hosts.xml"));
        assertTrue(entries.containsKey("services.xml"));
        assertTrue(entries.containsKey("schemas/bench_doc.sd"));
        assertTrue(entries.containsKey("search/query-profiles/default.xml"));

        assertThat(entries.get("hosts.xml"), containsString("vespa-3"));
        assertThat(entries.get("services.xml"), containsString("distribution-key=\"2\""));
        assertThat(entries.get("services.xml"), containsString("<redundancy>1</redundancy>"));
        assertThat(entries.get("services.xml"), containsString("<persearch>1</persearch>"));
        assertThat(entries.get("schemas/bench_doc.sd"), containsString("tensor<float>(x[768])"));
        assertThat(entries.get("schemas/bench_doc.sd"), containsString("max-links-per-node: 24"));
        assertThat(entries.get("schemas/bench_doc.sd"), containsString("neighbors-to-explore-at-insert: 256"));
        assertThat(entries.get("schemas/bench_doc.sd"), containsString("(1.0 + cos(distance(field, embedding))) / 2.0"));
        assertThat(entries.get("schemas/bench_doc.sd"), containsString("attribute(ext_id)"));
        assertThat(entries.get("search/query-profiles/default.xml"), containsString("<field name=\"maxHits\">10000</field>"));

        // Shard-aligned dual-mode package: 3 single-node content clusters shard_0..2 with bench_doc_0..2
        byte[] shardZip = ExternalVsEsKnnLocalBenchmark.buildVespaApplicationPackageZip(
            384,
            16,
            200,
            List.of("vespa-1", "vespa-2", "vespa-3"),
            true
        );
        Map<String, String> shardEntries = new HashMap<>();
        try (ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(shardZip), StandardCharsets.UTF_8)) {
            ZipEntry entry;
            while ((entry = zis.getNextEntry()) != null) {
                shardEntries.put(entry.getName(), new String(zis.readAllBytes(), StandardCharsets.UTF_8));
            }
        }
        assertTrue(shardEntries.containsKey("schemas/bench_doc_0.sd"));
        assertTrue(shardEntries.containsKey("schemas/bench_doc_1.sd"));
        assertTrue(shardEntries.containsKey("schemas/bench_doc_2.sd"));
        assertThat(shardEntries.get("services.xml"), containsString("<content id=\"shard_0\""));
        assertThat(shardEntries.get("services.xml"), containsString("<content id=\"shard_2\""));
        assertThat(shardEntries.get("schemas/bench_doc_2.sd"), containsString("schema bench_doc_2"));
    }

    public void testModesConfigParsing() {
        expectThrows(IllegalArgumentException.class, () -> ExternalVsEsKnnLocalBenchmark.Config.parse(new String[] { "--modes=invalid" }));
        ExternalVsEsKnnLocalBenchmark.Config both = ExternalVsEsKnnLocalBenchmark.Config.parse(
            new String[] {
                "--engines=es,redis,vespa,qdrant,milvus",
                "--modes=coordinator,shard",
                "--docs=100",
                "--shards=3",
                "--vespa-urls=http://v1:8080,http://v2:8080,http://v3:8080",
                "--qdrant-urls=http://q1:6333,http://q2:6333,http://q3:6333",
                "--milvus-urls=http://m1:19530,http://m2:19530,http://m3:19530",
                "--milvus-metrics-urls=http://m1:9091,http://m2:9091,http://m3:9091"
            }
        );
        assertTrue(both.enableCoordinator());
        assertTrue(both.enableShard());
        assertTrue(both.enableQdrant());
        assertTrue(both.enableMilvus());
        assertTrue(both.vespaShardAligned());
        assertThat(both.qdrantUrls(), equalTo(List.of("http://q1:6333", "http://q2:6333", "http://q3:6333")));
        assertThat(both.milvusUrls(), equalTo(List.of("http://m1:19530", "http://m2:19530", "http://m3:19530")));
        assertThat(both.milvusMetricsUrls(), equalTo(List.of("http://m1:9091", "http://m2:9091", "http://m3:9091")));
        assertThat(
            both.enabledEngineNames(),
            equalTo(
                List.of(
                    "es_coord",
                    "redis_coord",
                    "vespa_coord",
                    "qdrant_coord",
                    "milvus_coord",
                    "es_shard",
                    "redis_shard",
                    "vespa_shard",
                    "qdrant_shard",
                    "milvus_shard"
                )
            )
        );
    }

    public void testParseMilvusPrometheusMemoryBytes() {
        String sample = """
            # HELP go_memstats_alloc_bytes Number of bytes allocated and still in use.
            # TYPE go_memstats_alloc_bytes gauge
            go_memstats_alloc_bytes 4.15606e+07
            # HELP process_resident_memory_bytes Resident memory size in bytes.
            # TYPE process_resident_memory_bytes gauge
            process_resident_memory_bytes 2.23428608e+08
            """;
        long[] mem = ExternalVsEsKnnLocalBenchmark.parseMilvusPrometheusMemoryBytes(sample);
        assertThat(mem[0], equalTo(41560600L));
        assertThat(mem[1], equalTo(223428608L));
    }

    public void testParseQdrantPrometheusMemoryBytes() {
        String sample = """
            # HELP memory_allocated_bytes Total number of bytes allocated by the application
            # TYPE memory_allocated_bytes gauge
            memory_allocated_bytes 54785304
            # HELP memory_resident_bytes Maximum number of bytes in physically resident data pages mapped
            # TYPE memory_resident_bytes gauge
            memory_resident_bytes 83476480
            """;
        long[] mem = ExternalVsEsKnnLocalBenchmark.parseQdrantPrometheusMemoryBytes(sample);
        assertThat(mem[0], equalTo(54785304L));
        assertThat(mem[1], equalTo(83476480L));
    }

    public void testParseVespaNodeProtonMemoryBytes() throws Exception {
        String sample = """
            {
              "nodes": [
                {
                  "hostname": "vespa-1",
                  "services": [
                    {
                      "name": "vespa.searchnode",
                      "metrics": [
                        {
                          "values": {
                            "content.proton.documentdb.memory_usage.used_bytes.last": 104857600,
                            "content.proton.documentdb.memory_usage.allocated_bytes.last": 134217728
                          }
                        }
                      ]
                    }
                  ]
                }
              ]
            }
            """;
        long[] mem = ExternalVsEsKnnLocalBenchmark.parseVespaNodeProtonMemoryBytes(sample);
        assertThat(mem[0], equalTo(104857600L));
        assertThat(mem[1], equalTo(134217728L));
    }

    public void testWriteJsonReportProducesValidEscapedJsonForAllFiveEngines() throws Exception {
        Path outFile = createTempDir().resolve("report.json");
        ExternalVsEsKnnLocalBenchmark.Config cfg = ExternalVsEsKnnLocalBenchmark.Config.parse(
            new String[] {
                "--engines=es,redis,vespa,qdrant,milvus",
                "--docs=100",
                "--dims=16",
                "--vespa-urls=http://127.0.0.1:18081,http://127.0.0.1:18082,http://127.0.0.1:18083",
                "--qdrant-urls=http://127.0.0.1:16331,http://127.0.0.1:16332,http://127.0.0.1:16333",
                "--milvus-urls=http://127.0.0.1:19531,http://127.0.0.1:19532,http://127.0.0.1:19533",
                "--cpu-pin-info=es=[0\\1] \"quoted\"\nline2",
                "--output-json=" + outFile.toAbsolutePath()
            }
        );
        ExternalVsEsKnnLocalBenchmark.IndexStats idx = new ExternalVsEsKnnLocalBenchmark.IndexStats(
            1.23,
            0.05,
            1024L,
            0.45,
            0.02,
            256L,
            0.88,
            4096L,
            8192L,
            15.2,
            2.11,
            6144L,
            12288L,
            1.44,
            5120L,
            9216L,
            2.55,
            7168L,
            14336L
        );
        ExternalVsEsKnnLocalBenchmark.RecallReport recall = new ExternalVsEsKnnLocalBenchmark.RecallReport(
            1.0,
            1.0,
            1e-7,
            100,
            0.99,
            2e-7,
            98,
            1.0,
            3e-7,
            100,
            1.0,
            4e-7,
            100,
            Map.of()
        );
        List<ExternalVsEsKnnLocalBenchmark.LatencyStats> results = List.of(
            new ExternalVsEsKnnLocalBenchmark.LatencyStats("4. Hybrid 2-Hop", "es_knn", 8, 200, 0.40, 500.0, 16.0, 15.0, 22.0, 28.0, 35.0),
            new ExternalVsEsKnnLocalBenchmark.LatencyStats("4. Hybrid 2-Hop", "redis_knn", 8, 200, 0.25, 800.0, 10.0, 9.5, 15.0, 20.0, 25.0),
            new ExternalVsEsKnnLocalBenchmark.LatencyStats("4. Hybrid 2-Hop", "vespa_knn", 8, 200, 0.28, 714.3, 11.2, 10.8, 16.0, 21.0, 27.0),
            new ExternalVsEsKnnLocalBenchmark.LatencyStats("4. Hybrid 2-Hop", "qdrant_knn", 8, 200, 0.26, 769.2, 10.4, 9.8, 15.5, 20.5, 26.0),
            new ExternalVsEsKnnLocalBenchmark.LatencyStats("4. Hybrid 2-Hop", "milvus_knn", 8, 200, 0.29, 689.7, 11.6, 11.0, 16.5, 21.5, 28.0)
        );

        ExternalVsEsKnnLocalBenchmark.writeJsonReportForTest(cfg, idx, recall, results);

        String json = Files.readString(outFile);
        assertFalse("Must write JSON, not Object.toString()", json.contains("XContentBuilder@"));
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            Map<String, Object> root = parser.map();
            @SuppressWarnings("unchecked")
            Map<String, Object> configMap = (Map<String, Object>) root.get("config");
            assertThat(configMap.get("docs"), equalTo(100));
            assertThat(configMap.get("vespa_nodes"), equalTo(3));
            assertThat(configMap.get("qdrant_nodes"), equalTo(3));
            assertThat(configMap.get("milvus_nodes"), equalTo(3));
            assertThat(configMap.get("vespa_vector_encoding"), equalTo("hex"));
            assertThat(configMap.get("cpu_pin_info"), equalTo("es=[0\\1] \"quoted\"\nline2"));
            @SuppressWarnings("unchecked")
            Map<String, Object> recallMap = (Map<String, Object>) root.get("recall");
            assertThat(recallMap.get("vespa_overlapping_pairs"), equalTo(98));
            assertThat(recallMap.get("qdrant_overlapping_pairs"), equalTo(100));
            assertThat(recallMap.get("milvus_overlapping_pairs"), equalTo(100));
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> resList = (List<Map<String, Object>>) root.get("results");
            assertThat(resList.size(), equalTo(5));
            assertThat(resList.get(4).get("engine"), equalTo("milvus_knn"));
        }
    }

    public void testProductionDefaultsAndVespaTlsPackage() throws Exception {
        ExternalVsEsKnnLocalBenchmark.Config defaults = ExternalVsEsKnnLocalBenchmark.Config.parse(new String[0]);
        assertThat(defaults.docs(), equalTo(250_000));
        assertThat(defaults.dims(), equalTo(768));
        assertThat(defaults.clusters(), equalTo(256));
        assertThat(defaults.efConstruction(), equalTo(100));
        assertThat(defaults.efSearch(), equalTo(100));
        assertThat(defaults.forceMerge(), equalTo(false));
        assertThat(defaults.liveWriteRate(), equalTo(60));
        assertThat(defaults.concurrencies(), equalTo(new int[] { 1, 16, 32 }));

        ExternalVsEsKnnLocalBenchmark.Config matched = ExternalVsEsKnnLocalBenchmark.Config.parse(
            new String[] { "--engines=es_matched", "--modes=coordinator,shard", "--docs=100", "--es-processors=4" }
        );
        assertTrue(matched.enableEs());
        assertFalse(matched.enableRedis());
        assertThat(matched.esLabel(), equalTo("es_matched"));
        assertThat(matched.enabledEngineNames(), equalTo(List.of("es_matched_coord", "es_matched_shard")));

        byte[] tlsZip = ExternalVsEsKnnLocalBenchmark.buildVespaApplicationPackageZip(
            768,
            16,
            100,
            List.of("vespa-1", "vespa-2", "vespa-3"),
            true,
            "/certs/server.pem",
            "/certs/server.key"
        );
        Map<String, String> entries = new HashMap<>();
        try (ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(tlsZip), StandardCharsets.UTF_8)) {
            ZipEntry entry;
            while ((entry = zis.getNextEntry()) != null) {
                entries.put(entry.getName(), new String(zis.readAllBytes(), StandardCharsets.UTF_8));
            }
        }
        assertThat(entries.get("services.xml"), containsString("<server id=\"tls\" port=\"8443\">"));
        assertThat(entries.get("services.xml"), containsString("<certificate-file>/certs/server.pem</certificate-file>"));
        assertThat(entries.get("services.xml"), containsString("<private-key-file>/certs/server.key</private-key-file>"));
        assertThat(entries.get("schemas/bench_doc_0.sd"), containsString("field in_stock type bool"));
        assertThat(entries.get("schemas/bench_doc_0.sd"), containsString("field price type double"));
    }

    public void testRedisHybridPolicyCustomEsLabelAndResponseHealthValidation() throws Exception {
        ExternalVsEsKnnLocalBenchmark.Config defaults = ExternalVsEsKnnLocalBenchmark.Config.parse(new String[0]);
        assertNull("default --redis-hybrid-policy must be auto (null)", defaults.redisHybridPolicy());

        ExternalVsEsKnnLocalBenchmark.Config batches = ExternalVsEsKnnLocalBenchmark.Config.parse(
            new String[] { "--redis-hybrid-policy=batches", "--es-label=baseline", "--modes=coordinator,shard", "--docs=100" }
        );
        assertThat(batches.redisHybridPolicy(), equalTo("batches"));
        assertTrue(batches.isEsEngineLabel("baseline_coord"));
        assertTrue(batches.isEsEngineLabel("baseline_shard"));
        assertFalse(batches.isEsEngineLabel("redis_coord"));

        expectThrows(
            IllegalArgumentException.class,
            () -> ExternalVsEsKnnLocalBenchmark.Config.parse(new String[] { "--redis-hybrid-policy=bogus" })
        );

        // Structured _shards.failed check rejects failed shards even if doc source contains "failed":0
        ExternalVsEsKnnLocalBenchmark.verifySearchResponseHealthy(
            "{\"took\":1,\"timed_out\":false,\"_shards\":{\"total\":3,\"successful\":3,\"skipped\":0,\"failed\":0},\"hits\":{\"hits\":[]}}",
            "redis_coord"
        );
        expectThrows(
            IllegalStateException.class,
            () -> ExternalVsEsKnnLocalBenchmark.verifySearchResponseHealthy(
                "{\"took\":1,\"timed_out\":false,\"_shards\":{\"total\":3,\"successful\":2,\"failed\":1},\"hits\":{\"hits\":[{\"_source\":{\"note\":\"\\\"failed\\\":0\"}}]}}",
                "redis_coord"
            )
        );
        expectThrows(
            IllegalStateException.class,
            () -> ExternalVsEsKnnLocalBenchmark.verifySearchResponseHealthy(
                "{\"took\":1,\"timed_out\":true,\"_shards\":{\"total\":3,\"successful\":3,\"failed\":0},\"hits\":{\"hits\":[]}}",
                "redis_coord"
            )
        );
    }

    public void testBenchmarkPayloadsUseNativeEsIdField() {
        ExternalVsEsKnnLocalBenchmark.Dataset ds = new ExternalVsEsKnnLocalBenchmark.Dataset(
            new float[][] { { 1.0f, 0.0f } },
            new String[] { "wireless headphones" },
            new String[] { "cat_0" },
            new boolean[] { true },
            new double[] { 150.0 },
            new float[][] { { 1.0f, 0.0f } },
            new String[] { "headphones" },
            new String[] { "wireless" }
        );

        for (boolean shardMode : new boolean[] { false, true }) {
            String esKnn = ExternalVsEsKnnLocalBenchmark.buildEsKnnPayloads(ds, 10, 100, false, shardMode)[0];
            String esHybrid = ExternalVsEsKnnLocalBenchmark.buildEsHybridPayloads(ds, 100, 100, true, shardMode)[0];
            String redisKnn = ExternalVsEsKnnLocalBenchmark.buildRedisKnnPayloads(ds, 10, 100, false, null, null, shardMode)[0];
            String redisHybrid = ExternalVsEsKnnLocalBenchmark.buildRedisHybridPayloads(ds, 100, 100, true, shardMode)[0];
            String qdrantKnn = ExternalVsEsKnnLocalBenchmark.buildQdrantKnnPayloads(ds, 10, 100, false, null, shardMode)[0];
            String qdrantHybrid = ExternalVsEsKnnLocalBenchmark.buildQdrantHybridPayloads(ds, 100, 100, true, shardMode)[0];
            String milvusKnn = ExternalVsEsKnnLocalBenchmark.buildMilvusKnnPayloads(ds, 10, 100, false, null, shardMode)[0];
            String milvusHybrid = ExternalVsEsKnnLocalBenchmark.buildMilvusHybridPayloads(ds, 100, 100, true, shardMode)[0];
            String vespaKnn = ExternalVsEsKnnLocalBenchmark.buildVespaKnnPayloads(
                ds,
                10,
                100,
                false,
                null,
                VespaVectorEncoding.HEX,
                "bench_doc",
                shardMode
            )[0];
            String vespaHybrid = ExternalVsEsKnnLocalBenchmark.buildVespaHybridPayloads(
                ds,
                100,
                100,
                true,
                VespaVectorEncoding.HEX,
                "bench_doc",
                shardMode
            )[0];

            for (String p : List.of(esKnn, esHybrid, redisKnn, redisHybrid, qdrantKnn, qdrantHybrid, milvusKnn, milvusHybrid)) {
                assertFalse("ES _source/query must not reference ext_id: " + p, p.contains("\"ext_id\""));
            }
            for (String p : List.of(redisKnn, redisHybrid, qdrantKnn, qdrantHybrid, milvusKnn, milvusHybrid, vespaKnn, vespaHybrid)) {
                assertThat(p, containsString("\"id_field\":\"_id\""));
                assertFalse("ES _source must not request ext_id: " + p, p.contains("\"_source\":[\"ext_id\""));
            }
            for (String p : List.of(vespaKnn, vespaHybrid)) {
                assertThat(p, containsString("\"vespa\":{"));
                assertThat(p, containsString("\"id_field\":\"ext_id\",\"id_from_match_features\":true"));
            }
        }
    }

    public void testHeavyHybrid10ShardPayloads() {
        ExternalVsEsKnnLocalBenchmark.Dataset ds = new ExternalVsEsKnnLocalBenchmark.Dataset(
            new float[][] { { 1.0f, 0.0f } },
            new String[] { "wireless headphones" },
            new String[] { "cat_0" },
            new boolean[] { true },
            new double[] { 150.0 },
            new float[][] { { 1.0f, 0.0f } },
            new String[] { "headphones" },
            new String[] { "wireless" }
        );

        String esHeavy = ExternalVsEsKnnLocalBenchmark.buildEsHeavyHybridPayloads(ds, 1000, 1000, 1000, 20)[0];
        String redisHeavy = ExternalVsEsKnnLocalBenchmark.buildRedisHeavyHybridPayloads(
            ds,
            1000,
            1000,
            "@category:{cat_0}",
            null,
            1000,
            20
        )[0];
        String qdrantHeavy = ExternalVsEsKnnLocalBenchmark.buildQdrantHeavyHybridPayloads(
            ds,
            1000,
            1000,
            "{\"must\":[{\"key\":\"category\",\"match\":{\"value\":\"cat_0\"}}]}",
            1000,
            20
        )[0];
        String milvusHeavy = ExternalVsEsKnnLocalBenchmark.buildMilvusHeavyHybridPayloads(
            ds,
            1000,
            1000,
            "category == \"cat_0\"",
            1000,
            20
        )[0];
        String vespaHeavy = ExternalVsEsKnnLocalBenchmark.buildVespaHeavyHybridPayloads(
            ds,
            1000,
            1000,
            "category contains \"cat_0\"",
            VespaVectorEncoding.HEX,
            "*",
            1000,
            20
        )[0];

        for (String p : List.of(esHeavy, redisHeavy, qdrantHeavy, milvusHeavy, vespaHeavy)) {
            assertThat(p, containsString("\"size\":20"));
            assertThat(p, containsString("\"k\":1000"));
            assertThat(p, containsString("\"filter\":[{\"term\":{\"category\":\"cat_0\"}}]"));
            assertThat(p, containsString("\"by_stock\":{\"terms\":{\"field\":\"in_stock\"}}"));
            assertThat(p, containsString("\"rescore\":{\"window_size\":1000"));
        }
        assertThat(esHeavy, containsString("\"num_candidates\":1000"));
        for (String p : List.of(redisHeavy, qdrantHeavy, milvusHeavy, vespaHeavy)) {
            assertThat(p, containsString("\"execution_mode\":\"coordinator\""));
            assertThat(p, containsString("\"id_field\":\"_id\""));
            assertThat(p, containsString("\"target_index\":\"bench_ext_knn_10s\""));
        }
        assertThat(redisHeavy, containsString("\"ef_runtime\":1000"));
        assertThat(redisHeavy, containsString("\"filter\":\"@category:{cat_0}\""));
        assertThat(qdrantHeavy, containsString("\"hnsw_ef\":1000"));
        assertThat(milvusHeavy, containsString("\"ef\":1000"));
        assertThat(vespaHeavy, containsString("\"id_field\":\"ext_id\",\"id_from_match_features\":true"));
        assertThat(vespaHeavy, containsString("\"explore_additional_hits\":0"));
    }
}
