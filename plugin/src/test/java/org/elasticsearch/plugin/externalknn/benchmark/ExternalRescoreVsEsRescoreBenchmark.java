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

import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.http.HttpServerTransport;
import org.elasticsearch.node.BenchmarkNode;
import org.elasticsearch.node.Node;
import org.elasticsearch.plugin.externalknn.ExternalKnnPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.ScriptPlugin;
import org.elasticsearch.script.DocReader;
import org.elasticsearch.script.ScoreScript;
import org.elasticsearch.script.ScriptContext;
import org.elasticsearch.script.ScriptEngine;
import org.elasticsearch.script.field.vectors.DenseVector;
import org.elasticsearch.script.field.vectors.DenseVectorDocValuesField;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.transport.netty4.Netty4Plugin;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.Collection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Apples-to-apples local benchmark comparing:
 * <ol>
 *   <li><b>ES Native {@code rescore}</b>: flat {@code dense_vector} ({@code index: false}) rescored via
 *       compiled {@link NativeCosineScriptPlugin} ({@code lang: "bench_cosine"}) invoking Elasticsearch's
 *       exact Panama SIMD {@code DenseVector.cosineSimilarity(float[])} inside {@code script_score}.</li>
 *   <li><b>ES + {@code external_rescore} (Go gRPC {@code RescoreEngine})</b>: vector-less ES index
 *       ({@code _source: false}, {@code long} {@code doc_values} {@code doc_id}) using two-stage async
 *       {@code TransportInterceptor} handoff over persistent multiplexed HTTP/2 {@code h2c} gRPC to
 *       {@code examples/rescore-engine-go}.</li>
 * </ol>
 *
 * <p>Both sides score identical deterministic SplitMix64 L2-normalized float32 embeddings and validate
 * top-20 score &amp; ranking parity before measuring latency/QPS and disk footprint.
 */
public final class ExternalRescoreVsEsRescoreBenchmark {

    private static final String ES_RESCORE_INDEX = "bench_es_native_rescore";
    private static final String EXT_RESCORE_INDEX = "bench_ext_rescore";

    private static final String[] VOCAB = {
        "wireless", "headphones", "bluetooth", "noise", "cancelling", "studio",
        "portable", "speaker", "audio", "gaming", "headset", "microphone",
        "compact", "battery", "premium", "acoustic", "ergonomic", "smart",
        "stereo", "surround", "usb", "adapter", "monitor", "earbuds"
    };

    /**
     * Native compiled {@link ScoreScript} plugin invoking Elasticsearch's exact Panama SIMD
     * {@link DenseVector#cosineSimilarity(float[])} directly inside ES {@code rescore.query.script_score}
     * (giving ES native rescore its fastest zero-interpreter-overhead baseline).
     */
    public static final class NativeCosineScriptPlugin extends Plugin implements ScriptPlugin {
        @Override
        public ScriptEngine getScriptEngine(Settings settings, Collection<ScriptContext<?>> contexts) {
            return new ScriptEngine() {
                @Override
                public String getType() {
                    return "bench_cosine";
                }

                @Override
                @SuppressWarnings("unchecked")
                public <T> T compile(String scriptName, String scriptSource, ScriptContext<T> context, Map<String, String> params) {
                    if (ScoreScript.CONTEXT.equals(context) == false) {
                        throw new IllegalArgumentException("Unsupported script context: " + context.name);
                    }
                    ScoreScript.Factory factory = (scriptParams, lookup) -> {
                        List<?> rawVec = (List<?>) scriptParams.get("query_vector");
                        float[] qv = new float[rawVec.size()];
                        for (int i = 0; i < qv.length; i++) {
                            qv[i] = ((Number) rawVec.get(i)).floatValue();
                        }
                        String field = String.valueOf(scriptParams.getOrDefault("field", "embedding"));
                        return new ScoreScript.LeafFactory() {
                            @Override
                            public boolean needs_score() {
                                return false;
                            }

                            @Override
                            public boolean needs_termStats() {
                                return false;
                            }

                            @Override
                            public ScoreScript newInstance(DocReader docReader) {
                                return new ScoreScript(scriptParams, lookup, docReader) {
                                    @Override
                                    public double execute(ExplanationHolder explanation) {
                                        DenseVectorDocValuesField dvf = (DenseVectorDocValuesField) field(field);
                                        if (dvf.isEmpty()) {
                                            return 0.0d;
                                        }
                                        DenseVector vecField = dvf.get();
                                        double cos = vecField.cosineSimilarity(qv);
                                        double s = (cos + 1.0d) * 0.5d;
                                        return s <= 0.0d ? 0.0d : Math.min(1.0d, s);
                                    }
                                };
                            }
                        };
                    };
                    return (T) factory;
                }

                @Override
                public Set<ScriptContext<?>> getSupportedContexts() {
                    return Set.of(ScoreScript.CONTEXT);
                }
            };
        }
    }

    private record BenchConfig(
        int docs,
        int dims,
        int shards,
        int windowSize,
        int queryPool,
        int warmupQueries,
        int timedQueries,
        long seed,
        String rescoreEndpoint,
        String readyUrl,
        int connectionsPerEndpoint,
        int maxConcurrentRequests
    ) {
        static BenchConfig parse(String[] args) {
            int docs = 50_000;
            int dims = 768;
            int shards = 12;
            int windowSize = 1000;
            int queryPool = 64;
            int warmup = 40;
            int timed = 160;
            long seed = 42L;
            String endpoint = "http://127.0.0.1:50051";
            String readyUrl = "";
            int conns = 2;
            int maxConc = 512;

            for (int i = 0; i < args.length; i++) {
                String raw = args[i];
                String key;
                String val;
                int eq = raw.indexOf('=');
                if (eq > 0 && raw.startsWith("--")) {
                    key = raw.substring(0, eq);
                    val = raw.substring(eq + 1);
                } else {
                    key = raw;
                    if (i + 1 >= args.length) {
                        throw new IllegalArgumentException("Missing value for argument [" + raw + "]");
                    }
                    val = args[++i];
                }
                switch (key) {
                    case "--docs" -> docs = Integer.parseInt(val);
                    case "--dims" -> dims = Integer.parseInt(val);
                    case "--shards" -> shards = Integer.parseInt(val);
                    case "--window-size" -> windowSize = Integer.parseInt(val);
                    case "--warmup" -> warmup = Integer.parseInt(val);
                    case "--queries" -> timed = Integer.parseInt(val);
                    case "--seed" -> seed = Long.parseLong(val);
                    case "--rescore-endpoint" -> endpoint = val;
                    case "--ready-url" -> readyUrl = val;
                    case "--connections" -> conns = Integer.parseInt(val);
                    case "--max-concurrent" -> maxConc = Integer.parseInt(val);
                    default -> throw new IllegalArgumentException("Unknown benchmark argument [" + key + "]");
                }
            }
            if (docs <= 0) {
                throw new IllegalArgumentException("--docs must be > 0, got [" + docs + "]");
            }
            if (dims <= 0) {
                throw new IllegalArgumentException("--dims must be > 0, got [" + dims + "]");
            }
            if (shards <= 0) {
                throw new IllegalArgumentException("--shards must be > 0, got [" + shards + "]");
            }
            if (windowSize <= 0) {
                throw new IllegalArgumentException("--window-size must be > 0, got [" + windowSize + "]");
            }
            if (warmup < 0) {
                throw new IllegalArgumentException("--warmup must be >= 0, got [" + warmup + "]");
            }
            if (timed <= 0) {
                throw new IllegalArgumentException("--queries must be > 0, got [" + timed + "]");
            }
            if (conns <= 0) {
                throw new IllegalArgumentException("--connections must be > 0, got [" + conns + "]");
            }
            if (maxConc <= 0) {
                throw new IllegalArgumentException("--max-concurrent must be > 0, got [" + maxConc + "]");
            }
            return new BenchConfig(docs, dims, shards, windowSize, queryPool, warmup, timed, seed, endpoint, readyUrl, conns, maxConc);
        }
    }

    private record BenchStats(String scenario, String engine, int concurrency, int totalQueries, double qps, double p50Ms, double p95Ms, double p99Ms, double avgMs) {}

    private record BatchResult(long[] latenciesNanos, double wallSec) {}

    private record HitSummary(List<String> ids, List<Double> scores, long totalHits) {}

    public static void main(String[] args) throws Exception {
        BenchConfig cfg = BenchConfig.parse(args);
        System.out.printf(
            Locale.ROOT,
            "=== ES Native Rescore vs Shard-Local external_rescore (Go gRPC) ===%n"
                + "docs=%d  dims=%d  shards=%d  window_size=%d  warmup=%d  timed=%d  endpoint=%s  conns=%d%n%n",
            cfg.docs(), cfg.dims(), cfg.shards(), cfg.windowSize(), cfg.warmupQueries(), cfg.timedQueries(), cfg.rescoreEndpoint(), cfg.connectionsPerEndpoint()
        );

        HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .version(HttpClient.Version.HTTP_1_1)
            .build();
        Path tempRoot = null;
        Node node = null;
        try {
            if (cfg.readyUrl().isEmpty() == false) {
                waitForHttpReady(http, cfg.readyUrl());
            }

            tempRoot = Files.createTempDirectory("es-rescore-bench-");
            Path homeDir = Files.createDirectories(tempRoot.resolve("home"));
            Path dataDir = Files.createDirectories(tempRoot.resolve("data"));
            Path logsDir = Files.createDirectories(tempRoot.resolve("logs"));
            Path configDir = Files.createDirectories(tempRoot.resolve("config"));
            LogConfigurator.configureWithoutConfig(
                Settings.builder()
                    .put("path.home", homeDir.toString())
                    .put("path.logs", logsDir.toString())
                    .build()
            );

            Settings nodeSettings = Settings.builder()
                .put("cluster.name", "rescore-bench-cluster")
                .put("node.name", "rescore-bench-node-0")
                .put("path.home", homeDir.toString())
                .put("path.data", dataDir.toString())
                .put("path.logs", logsDir.toString())
                .put("discovery.type", "single-node")
                .put("http.host", "127.0.0.1")
                .put("http.port", "0")
                .put("transport.host", "127.0.0.1")
                .put("transport.port", "0")
                .put("http.type", "netty4")
                .put("transport.type", "netty4")
                .put("external_rescore.default_provider", "go_cosine")
                .put("external_rescore.providers.go_cosine.type", "grpc")
                .putList("external_rescore.providers.go_cosine.endpoints", List.of(cfg.rescoreEndpoint()))
                .put("external_rescore.providers.go_cosine.id_field", "doc_id")
                .put("external_rescore.providers.go_cosine.timeout", "5s")
                .put("external_rescore.providers.go_cosine.connections_per_endpoint", cfg.connectionsPerEndpoint())
                .put("external_rescore.providers.go_cosine.max_concurrent_requests", cfg.maxConcurrentRequests())
                .put("external_rescore.providers.go_cosine.score_normalization", "cosine_es")
                .put("external_rescore.fallback_on_error", false)
                .build();

            node = new BenchmarkNode(
                nodeSettings,
                configDir,
                List.of(Netty4Plugin.class, NativeCosineScriptPlugin.class, ExternalKnnPlugin.class)
            );
            node.start();
            HttpServerTransport httpTransport = node.injector().getInstance(HttpServerTransport.class);
            int httpPort = httpTransport.boundAddress().publishAddress().getPort();
            String esBase = "http://127.0.0.1:" + httpPort;
            waitForEsGreen(http, esBase);

            // 1. Create both 12-shard indices (_source: false on both)
            createIndices(http, esBase, cfg);

            // 2. Bulk index identical documents (ES native includes flat dense_vector; external_rescore omits dense_vector)
            long esIndexStart = System.nanoTime();
            bulkIndex(http, esBase, ES_RESCORE_INDEX, cfg, true);
            double esIndexSec = (System.nanoTime() - esIndexStart) / 1e9d;

            long extIndexStart = System.nanoTime();
            bulkIndex(http, esBase, EXT_RESCORE_INDEX, cfg, false);
            double extIndexSec = (System.nanoTime() - extIndexStart) / 1e9d;

            postJson(http, esBase + "/" + ES_RESCORE_INDEX + "/_refresh", "");
            postJson(http, esBase + "/" + EXT_RESCORE_INDEX + "/_refresh", "");
            postJson(http, esBase + "/" + ES_RESCORE_INDEX + "/_flush", "");
            postJson(http, esBase + "/" + EXT_RESCORE_INDEX + "/_flush", "");

            long esDiskBytes = fetchIndexStoreSizeBytes(http, esBase, ES_RESCORE_INDEX);
            long extDiskBytes = fetchIndexStoreSizeBytes(http, esBase, EXT_RESCORE_INDEX);

            System.out.printf(
                Locale.ROOT,
                "Index Footprint & Build (%d docs, %dd, %d shards, _source: false):%n"
                    + "  ES Native Rescore (dense_vector flat) : %7.2f MiB  (indexed in %.2fs)%n"
                    + "  ES + external_rescore (vector-less)   : %7.2f MiB  (indexed in %.2fs)  [%.1f%% smaller ES disk]%n%n",
                cfg.docs(), cfg.dims(), cfg.shards(),
                esDiskBytes / (1024.0 * 1024.0), esIndexSec,
                extDiskBytes / (1024.0 * 1024.0), extIndexSec,
                100.0 * (1.0 - (double) extDiskBytes / Math.max(1L, esDiskBytes))
            );

            // 3. Generate query vectors & query payloads
            float[][] queryVectors = new float[cfg.queryPool()][cfg.dims()];
            String[] queryTerms = new String[cfg.queryPool()];
            String[] queryCategories = new String[cfg.queryPool()];
            for (int q = 0; q < cfg.queryPool(); q++) {
                fillNormalizedVector(queryVectors[q], cfg.seed() + 999_999L, q + 1L);
                queryTerms[q] = VOCAB[q % VOCAB.length] + " " + VOCAB[(q * 7 + 3) % VOCAB.length];
                queryCategories[q] = "cat_" + (q % 2); // 50% selectivity so each of 12 shards has >= 1,000 candidates
            }

            // 4. Verify strict ranking & score parity between ES native rescore and Go external_rescore
            verifyParity(http, esBase, cfg, queryVectors, queryTerms, queryCategories);

            // 5. Run sequential apples-to-apples scenarios
            List<BenchStats> results = new ArrayList<>();
            int[][] scenarios = new int[][] {
                // { size, includeAggs, concurrency }
                { 1000, 0, 1 },
                { 1000, 0, 8 },
                { 1000, 0, 16 },
                { 20,   1, 8 }
            };

            for (int[] sc : scenarios) {
                int respSize = sc[0];
                boolean withAggs = sc[1] == 1;
                int conc = sc[2];
                String label = String.format(
                    Locale.ROOT,
                    "%ds win=%d size=%d%s c=%d",
                    cfg.shards(), cfg.windowSize(), respSize, withAggs ? "+agg" : "", conc
                );

                String[] esPayloads = buildPayloads(cfg, queryVectors, queryTerms, queryCategories, respSize, withAggs, true);
                String[] extPayloads = buildPayloads(cfg, queryVectors, queryTerms, queryCategories, respSize, withAggs, false);

                BenchStats esStats = runScenario(http, esBase + "/" + ES_RESCORE_INDEX + "/_search", label, "ES Native Rescore", esPayloads, conc, cfg.warmupQueries(), cfg.timedQueries());
                BenchStats extStats = runScenario(http, esBase + "/" + EXT_RESCORE_INDEX + "/_search", label, "ES + external_rescore (Go)", extPayloads, conc, cfg.warmupQueries(), cfg.timedQueries());
                results.add(esStats);
                results.add(extStats);
            }

            printSummaryTable(results);
        } finally {
            if (node != null) {
                IOUtils.closeWhileHandlingException(node);
                try {
                    node.awaitClose(10, TimeUnit.SECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                } catch (Throwable ignored) {}
            }
            try {
                http.close();
            } catch (Throwable ignored) {}
            if (tempRoot != null) {
                deleteTreeQuietly(tempRoot);
            }
        }
    }

    private static void createIndices(HttpClient http, String esBase, BenchConfig cfg) throws Exception {
        String esMapping = String.format(
            Locale.ROOT,
            """
            {
              "settings": {
                "number_of_shards": %d,
                "number_of_replicas": 0,
                "refresh_interval": "-1",
                "index.requests.cache.enable": false
              },
              "mappings": {
                "_source": { "enabled": false },
                "properties": {
                  "doc_id":    { "type": "long", "index": false, "doc_values": true },
                  "category":  { "type": "keyword" },
                  "title":     { "type": "text" },
                  "embedding": { "type": "dense_vector", "dims": %d, "element_type": "float", "index": false }
                }
              }
            }
            """,
            cfg.shards(), cfg.dims()
        );
        putJson(http, esBase + "/" + ES_RESCORE_INDEX, esMapping);

        String extMapping = String.format(
            Locale.ROOT,
            """
            {
              "settings": {
                "number_of_shards": %d,
                "number_of_replicas": 0,
                "refresh_interval": "-1",
                "index.requests.cache.enable": false
              },
              "mappings": {
                "_source": { "enabled": false },
                "properties": {
                  "doc_id":   { "type": "long", "index": false, "doc_values": true },
                  "category": { "type": "keyword" },
                  "title":    { "type": "text" }
                }
              }
            }
            """,
            cfg.shards()
        );
        putJson(http, esBase + "/" + EXT_RESCORE_INDEX, extMapping);
    }

    private static void bulkIndex(HttpClient http, String esBase, String index, BenchConfig cfg, boolean includeVector) throws Exception {
        int batchSize = includeVector ? 250 : 2000;
        float[] vec = includeVector ? new float[cfg.dims()] : null;
        StringBuilder sb = new StringBuilder(includeVector ? 2 * 1024 * 1024 : 512 * 1024);

        for (int docId = 1; docId <= cfg.docs(); docId++) {
            sb.append("{\"index\":{\"_index\":\"").append(index).append("\",\"_id\":\"").append(docId).append("\"}}\n");
            sb.append("{\"doc_id\":").append(docId)
                .append(",\"category\":\"cat_").append(docId & 1).append('"')
                .append(",\"title\":\"");
            // 6 deterministic terms per doc so BM25 queries match generously across all 12 shards
            for (int t = 0; t < 6; t++) {
                if (t > 0) sb.append(' ');
                sb.append(VOCAB[(docId * (t + 3) + t * 5) % VOCAB.length]);
            }
            sb.append('"');
            if (includeVector) {
                fillNormalizedVector(vec, cfg.seed(), docId);
                sb.append(",\"embedding\":[");
                for (int d = 0; d < vec.length; d++) {
                    if (d > 0) sb.append(',');
                    sb.append(vec[d]);
                }
                sb.append(']');
            }
            sb.append("}\n");

            if (docId % batchSize == 0 || docId == cfg.docs()) {
                String resp = postNdjson(http, esBase + "/_bulk", sb.toString());
                if (resp.contains("\"errors\":true")) {
                    throw new IOException("Bulk indexing error on " + index + ": " + resp.substring(0, Math.min(500, resp.length())));
                }
                sb.setLength(0);
            }
        }
    }

    private static void verifyParity(
        HttpClient http,
        String esBase,
        BenchConfig cfg,
        float[][] queryVectors,
        String[] queryTerms,
        String[] queryCategories
    ) throws Exception {
        String[] esPayloads = buildPayloads(cfg, queryVectors, queryTerms, queryCategories, 20, false, true);
        String[] extPayloads = buildPayloads(cfg, queryVectors, queryTerms, queryCategories, 20, false, false);

        double maxScoreDiff = 0.0;
        int exactTopMatches = 0;
        int totalCompared = 0;
        int checked = Math.min(10, cfg.queryPool());
        for (int q = 0; q < checked; q++) {
            HitSummary esHits = parseHits(postSearchChecked(http, esBase + "/" + ES_RESCORE_INDEX + "/_search", esPayloads[q]));
            HitSummary extHits = parseHits(postSearchChecked(http, esBase + "/" + EXT_RESCORE_INDEX + "/_search", extPayloads[q]));
            if (esHits.ids().size() != extHits.ids().size() || esHits.ids().isEmpty()) {
                throw new IllegalStateException(
                    "Parity mismatch on query " + q + ": es=" + esHits.ids().size() + " ext=" + extHits.ids().size()
                );
            }
            for (int i = 0; i < esHits.ids().size(); i++) {
                totalCompared++;
                if (esHits.ids().get(i).equals(extHits.ids().get(i))) {
                    exactTopMatches++;
                }
                maxScoreDiff = Math.max(maxScoreDiff, Math.abs(esHits.scores().get(i) - extHits.scores().get(i)));
            }
        }
        double matchPct = totalCompared == 0 ? 0.0 : (100.0 * exactTopMatches) / totalCompared;
        System.out.printf(
            Locale.ROOT,
            "Parity Check (%d queries x top-20): exact ID matches=%d/%d (%.1f%%), max score diff=%.2e%n%n",
            checked, exactTopMatches, totalCompared, matchPct, maxScoreDiff
        );
        if (maxScoreDiff > 1e-4 || exactTopMatches < totalCompared) {
            throw new IllegalStateException(
                "Parity check failed: exactMatches=" + exactTopMatches + "/" + totalCompared + ", maxScoreDiff=" + maxScoreDiff
            );
        }
    }

    private static String[] buildPayloads(
        BenchConfig cfg,
        float[][] queryVectors,
        String[] queryTerms,
        String[] queryCategories,
        int size,
        boolean withAggs,
        boolean nativeEsRescore
    ) {
        String[] payloads = new String[queryVectors.length];
        for (int q = 0; q < queryVectors.length; q++) {
            StringBuilder sb = new StringBuilder(16 * 1024);
            sb.append("{\"size\":").append(size)
                .append(",\"track_total_hits\":false")
                .append(",\"query\":{\"bool\":{")
                .append("\"filter\":[{\"term\":{\"category\":\"").append(queryCategories[q]).append("\"}}],")
                .append("\"must\":[{\"match\":{\"title\":\"").append(queryTerms[q]).append("\"}}]")
                .append("}}");
            if (withAggs) {
                sb.append(",\"aggs\":{\"by_cat\":{\"terms\":{\"field\":\"category\"}}}");
            }
            sb.append(",\"rescore\":{\"window_size\":").append(cfg.windowSize()).append(',');
            if (nativeEsRescore) {
                sb.append("\"query\":{\"query_weight\":0.0,\"rescore_query_weight\":1.0,\"rescore_query\":{")
                    .append("\"script_score\":{\"query\":{\"match_all\":{}},\"script\":{")
                    .append("\"lang\":\"bench_cosine\",\"source\":\"cosine_es\",")
                    .append("\"params\":{\"field\":\"embedding\",\"query_vector\":[");
                appendFloatArray(sb, queryVectors[q]);
                sb.append("]}}}}}}");
            } else {
                sb.append("\"external_rescore\":{\"provider\":\"go_cosine\",\"vector\":[");
                appendFloatArray(sb, queryVectors[q]);
                sb.append("],\"score_normalization\":\"cosine_es\",\"score_mode\":\"replace\"}}");
            }
            sb.append('}');
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    private static BenchStats runScenario(
        HttpClient http,
        String url,
        String scenarioLabel,
        String engineLabel,
        String[] payloads,
        int concurrency,
        int warmupQueries,
        int timedQueries
    ) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        try {
            // Warmup
            if (warmupQueries > 0) {
                executeBatch(http, pool, url, payloads, concurrency, warmupQueries);
            }
            // Timed
            BatchResult batch = executeBatch(http, pool, url, payloads, concurrency, timedQueries);
            long[] latenciesNanos = batch.latenciesNanos();
            double wallSec = batch.wallSec();

            Arrays.sort(latenciesNanos);
            double sumMs = 0.0;
            for (long ns : latenciesNanos) {
                sumMs += ns / 1e6d;
            }
            double avgMs = sumMs / latenciesNanos.length;
            double p50Ms = percentileMs(latenciesNanos, 0.50);
            double p95Ms = percentileMs(latenciesNanos, 0.95);
            double p99Ms = percentileMs(latenciesNanos, 0.99);
            double qps = timedQueries / wallSec;

            System.out.printf(
                Locale.ROOT,
                "  [%-24s] %-28s | QPS: %7.1f | p50: %6.2f ms | p95: %6.2f ms | p99: %6.2f ms | avg: %6.2f ms%n",
                scenarioLabel, engineLabel, qps, p50Ms, p95Ms, p99Ms, avgMs
            );
            return new BenchStats(scenarioLabel, engineLabel, concurrency, timedQueries, qps, p50Ms, p95Ms, p99Ms, avgMs);
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static BatchResult executeBatch(
        HttpClient http,
        ExecutorService pool,
        String url,
        String[] payloads,
        int concurrency,
        int totalQueries
    ) throws Exception {
        long[] latencies = new long[totalQueries];
        AtomicInteger nextIdx = new AtomicInteger(0);
        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(concurrency);

        for (int w = 0; w < concurrency; w++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                go.await();
                while (true) {
                    int idx = nextIdx.getAndIncrement();
                    if (idx >= totalQueries) {
                        return null;
                    }
                    String body = payloads[idx % payloads.length];
                    long t0 = System.nanoTime();
                    HttpResponse<String> resp = sendSearch(http, url, body);
                    long elapsed = System.nanoTime() - t0;
                    verifySearchResponse(url, resp);
                    latencies[idx] = elapsed;
                }
            }));
        }
        ready.await();
        long startWall = System.nanoTime();
        go.countDown();
        for (Future<?> f : futures) {
            f.get();
        }
        double wallSec = Math.max(1e-9d, (System.nanoTime() - startWall) / 1e9d);
        return new BatchResult(latencies, wallSec);
    }

    private static void printSummaryTable(List<BenchStats> results) {
        System.out.println("\n=== Summary ===");
        System.out.printf(
            Locale.ROOT,
            "%-26s | %-28s | %8s | %8s | %8s | %8s%n",
            "Scenario", "Engine", "QPS", "p50 (ms)", "p95 (ms)", "p99 (ms)"
        );
        System.out.println("-".repeat(102));
        for (BenchStats s : results) {
            System.out.printf(
                Locale.ROOT,
                "%-26s | %-28s | %8.1f | %8.2f | %8.2f | %8.2f%n",
                s.scenario(), s.engine(), s.qps(), s.p50Ms(), s.p95Ms(), s.p99Ms()
            );
        }
    }

    private static double percentileMs(long[] sortedNanos, double p) {
        int idx = Math.min(sortedNanos.length - 1, Math.max(0, (int) Math.ceil(p * sortedNanos.length) - 1));
        return sortedNanos[idx] / 1e6d;
    }

    private static void appendFloatArray(StringBuilder sb, float[] vec) {
        for (int i = 0; i < vec.length; i++) {
            if (i > 0) sb.append(',');
            sb.append(vec[i]);
        }
    }

    /**
     * Exact SplitMix64 vector generator matching {@code examples/rescore-engine-go/engine.go} bit-for-bit.
     */
    static void fillNormalizedVector(float[] dst, long seed, long key) {
        long state = seed + key * 0x9e3779b97f4a7c15L;
        double sumSq = 0.0d;
        for (int i = 0; i < dst.length; i++) {
            state += 0x9e3779b97f4a7c15L;
            long z = state;
            z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
            z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
            z = z ^ (z >>> 31);
            float u = (float) (z >>> 40) / (float) (1 << 24);
            float val = u * 2.0f - 1.0f;
            dst[i] = val;
            sumSq += (double) val * (double) val;
        }
        float invNorm = (float) (1.0d / Math.sqrt(sumSq));
        for (int i = 0; i < dst.length; i++) {
            dst[i] *= invNorm;
        }
    }

    @SuppressWarnings("unchecked")
    private static HitSummary parseHits(String json) throws IOException {
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            Map<String, Object> root = parser.map();
            Map<String, Object> hitsObj = (Map<String, Object>) root.get("hits");
            List<Map<String, Object>> hitList = (List<Map<String, Object>>) hitsObj.get("hits");
            List<String> ids = new ArrayList<>(hitList.size());
            List<Double> scores = new ArrayList<>(hitList.size());
            for (Map<String, Object> h : hitList) {
                ids.add(String.valueOf(h.get("_id")));
                scores.add(((Number) h.get("_score")).doubleValue());
            }
            return new HitSummary(ids, scores, hitList.size());
        }
    }

    @SuppressWarnings("unchecked")
    private static long fetchIndexStoreSizeBytes(HttpClient http, String esBase, String index) throws Exception {
        String json = getJson(http, esBase + "/" + index + "/_stats/store");
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            Map<String, Object> root = parser.map();
            Map<String, Object> indices = (Map<String, Object>) root.get("indices");
            Map<String, Object> idx = (Map<String, Object>) indices.get(index);
            Map<String, Object> total = (Map<String, Object>) idx.get("total");
            Map<String, Object> store = (Map<String, Object>) total.get("store");
            return ((Number) store.get("size_in_bytes")).longValue();
        }
    }

    private static void waitForHttpReady(HttpClient http, String url) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < deadline) {
            try {
                HttpResponse<String> resp = http.send(
                    HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(2)).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
                );
                if (resp.statusCode() == 200) {
                    return;
                }
            } catch (Exception ignored) {}
            Thread.sleep(200);
        }
        throw new IOException("Timed out waiting for Go RescoreEngine readiness at " + url);
    }

    private static void waitForEsGreen(HttpClient http, String esBase) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            try {
                HttpResponse<String> resp = http.send(
                    HttpRequest.newBuilder(URI.create(esBase + "/_cluster/health?wait_for_status=green&timeout=5s"))
                        .timeout(Duration.ofSeconds(10)).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
                );
                if (resp.statusCode() == 200) {
                    return;
                }
            } catch (Exception ignored) {}
            Thread.sleep(200);
        }
        throw new IOException("Timed out waiting for ES node to turn green");
    }

    private static String getJson(HttpClient http, String url) throws Exception {
        HttpResponse<String> resp = http.send(
            HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30)).GET().build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)
        );
        if (resp.statusCode() >= 300) {
            throw new IOException("GET " + url + " failed (" + resp.statusCode() + "): " + resp.body());
        }
        return resp.body();
    }

    private static String putJson(HttpClient http, String url, String body) throws Exception {
        HttpResponse<String> resp = http.send(
            HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(60))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)
        );
        if (resp.statusCode() >= 300) {
            throw new IOException("PUT " + url + " failed (" + resp.statusCode() + "): " + resp.body());
        }
        return resp.body();
    }

    private static HttpResponse<String> sendSearch(HttpClient http, String url, String body) throws Exception {
        return http.send(
            HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(60))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)
        );
    }

    private static String verifySearchResponse(String url, HttpResponse<String> resp) throws Exception {
        if (resp.statusCode() >= 300) {
            throw new IOException("POST " + url + " failed (" + resp.statusCode() + "): " + resp.body());
        }
        if (resp.headers().firstValue("X-External-Knn-Degraded").isPresent()) {
            throw new IOException(
                "Search returned degraded response header: " + resp.headers().allValues("X-External-Knn-Degraded-Reason")
            );
        }
        String json = resp.body();
        // Lightweight streaming header check stopping immediately after timed_out + _shards (avoids DOM parsing 1000 hits).
        boolean sawTimedOut = false;
        boolean sawShards = false;
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                throw new IOException("Invalid JSON search response: " + json.substring(0, Math.min(400, json.length())));
            }
            while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
                String field = parser.currentName();
                XContentParser.Token tok = parser.nextToken();
                if ("timed_out".equals(field)) {
                    sawTimedOut = true;
                    if (parser.booleanValue()) {
                        throw new IOException("Search timed out: " + json.substring(0, Math.min(400, json.length())));
                    }
                } else if ("_shards".equals(field) && tok == XContentParser.Token.START_OBJECT) {
                    sawShards = true;
                    int failed = -1;
                    while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
                        String sf = parser.currentName();
                        XContentParser.Token st = parser.nextToken();
                        if ("failed".equals(sf)) {
                            failed = parser.intValue();
                        } else if (st == XContentParser.Token.START_OBJECT || st == XContentParser.Token.START_ARRAY) {
                            parser.skipChildren();
                        }
                    }
                    if (failed != 0) {
                        throw new IOException("Search returned failed shards (" + failed + "): " + json.substring(0, Math.min(400, json.length())));
                    }
                } else if (tok == XContentParser.Token.START_OBJECT || tok == XContentParser.Token.START_ARRAY) {
                    parser.skipChildren();
                }
                if (sawTimedOut && sawShards) {
                    break;
                }
            }
        }
        if (sawShards == false) {
            throw new IOException("Search response missing _shards block: " + json.substring(0, Math.min(400, json.length())));
        }
        return json;
    }

    private static String postSearchChecked(HttpClient http, String url, String body) throws Exception {
        return verifySearchResponse(url, sendSearch(http, url, body));
    }

    private static String postJson(HttpClient http, String url, String body) throws Exception {
        HttpResponse<String> resp = http.send(
            HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(60))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)
        );
        if (resp.statusCode() >= 300) {
            throw new IOException("POST " + url + " failed (" + resp.statusCode() + "): " + resp.body());
        }
        return resp.body();
    }

    private static String postNdjson(HttpClient http, String url, String body) throws Exception {
        HttpResponse<String> resp = http.send(
            HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(120))
                .header("Content-Type", "application/x-ndjson")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)
        );
        if (resp.statusCode() >= 300) {
            throw new IOException("POST " + url + " failed (" + resp.statusCode() + "): " + resp.body());
        }
        return resp.body();
    }

    private static void deleteTreeQuietly(Path root) {
        try (var stream = Files.walk(root)) {
            stream.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {}
            });
        } catch (IOException ignored) {}
    }
}
