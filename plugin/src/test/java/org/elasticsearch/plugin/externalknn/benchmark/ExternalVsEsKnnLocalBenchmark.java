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

import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.transport.TransportAddress;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.env.Environment;
import org.elasticsearch.http.HttpServerTransport;
import org.elasticsearch.node.BenchmarkNode;
import org.elasticsearch.node.Node;
import org.elasticsearch.plugin.externalknn.ExternalKnnPlugin;
import org.elasticsearch.plugin.externalknn.driver.redis.RedisEndpoint;
import org.elasticsearch.plugin.externalknn.driver.redis.Resp2Codec;
import org.elasticsearch.plugin.externalknn.driver.vespa.VespaVectorEncoding;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnService;
import org.elasticsearch.plugin.externalknn.es.ShardPartitioner;
import org.elasticsearch.transport.netty4.Netty4Plugin;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * Local apples-to-apples performance benchmark comparing up to five engines over identical
 * clustered unit-normalized float32 datasets, HNSW parameters, sharding symmetry, and scoring:
 * <ol>
 *   <li><b>Elasticsearch Native KNN ({@code es_knn})</b>: {@code dense_vector} ({@code element_type=float},
 *       {@code index_options.type=hnsw}, {@code similarity=cosine}, {@code m}, {@code ef_construction},
 *       multi-segment by default or single forced-merged segment with {@code --force-merge}) queried via
 *       ES {@code knn} query ({@code num_candidates=ef_search}).</li>
 *   <li><b>Elasticsearch + {@code external_knn} Redis Driver ({@code redis_knn})</b>:
 *       Vector-less ES index (native {@code _id} + lexical/filter fields) paired with RediSearch HNSW
 *       ({@code TYPE FLOAT32}, {@code DISTANCE_METRIC COSINE}, durable AOF {@code everysec}, identical {@code M},
 *       {@code EF_CONSTRUCTION}, {@code EF_RUNTIME=ef_search}, {@code key_id_prefix="doc:"}, automatic
 *       {@code hybrid_policy} by default).</li>
 *   <li><b>Elasticsearch + {@code external_knn} Vespa Driver ({@code vespa_knn})</b>:
 *       Same vector-less ES index paired with distributed Vespa 8 HNSW over HTTPS/HTTP2 ({@code tensor<float>},
 *       {@code distance-metric: angular}, identical {@code max-links-per-node=M},
 *       {@code neighbors-to-explore-at-insert=ef_construction}, per-content-node
 *       {@code targetHits=k + hnsw.exploreAdditionalHits=max(0, ef_search-k)}, exact ES cosine
 *       {@code rank-profile es_cosine}, {@code id_from_match_features=true} Phase-1 zero-fill).</li>
 *   <li><b>Elasticsearch + {@code external_knn} Qdrant Driver ({@code qdrant_knn})</b>:
 *       Same vector-less ES index paired with standalone Qdrant HNSW shards over HTTPS/HTTP2 ({@code distance=Cosine},
 *       {@code on_disk=false}, multi-segment by default, identical {@code m}, {@code ef_construct},
 *       {@code hnsw_ef=ef_search}, {@code id_from_point_id=true}, Murmur3 shard-aligned).</li>
 *   <li><b>Elasticsearch + {@code external_knn} Milvus Driver ({@code milvus_knn})</b>:
 *       Same vector-less ES index paired with standalone Milvus 2.5 HNSW shards over HTTPS TLS
 *       ({@code metricType=COSINE}, {@code shardsNum=1}, identical {@code M}, {@code efConstruction},
 *       {@code ef=ef_search}, {@code consistencyLevel=Eventually}, {@code id_from_primary_key=true},
 *       Murmur3 shard-aligned).</li>
 * </ol>
 */
public final class ExternalVsEsKnnLocalBenchmark {

    private static final String ES_KNN_INDEX = "bench_es_knn";
    private static final String EXT_KNN_INDEX = "bench_ext_knn";
    private static final String ES_KNN_10S_INDEX = "bench_es_knn_10s";
    private static final String EXT_KNN_10S_INDEX = "bench_ext_knn_10s";
    private static final int HEAVY_HYBRID_SHARDS = 10;
    private static final int HEAVY_HYBRID_K = 1000;
    private static final int HEAVY_HYBRID_RESCORE_WINDOW = 1000;
    private static final int HEAVY_HYBRID_SIZE = 20;
    private static final String REDIS_FT_INDEX = "redis_bench";
    private static final String VESPA_NAMESPACE = "bench";
    private static final String VESPA_SCHEMA = "bench_doc";
    private static final String VESPA_CONTENT_CLUSTER = "bench_content";
    private static final String VESPA_RANK_PROFILE = "es_cosine";
    private static final String VESPA_QUERY_TENSOR = "q_embedding";
    private static final String VESPA_SUMMARY = "id_only";
    private static final String QDRANT_COLLECTION = "bench_qdrant";
    private static final int QDRANT_UPSERT_BATCH = 250;
    private static final String MILVUS_COLLECTION = "bench_milvus";
    private static final int MILVUS_INSERT_BATCH = 250;
    private static final int NUM_CATEGORIES = 10;
    private static final int BULK_BATCH_SIZE = 250;
    private static final int REDIS_PIPELINE_BATCH = 500;
    private static final double FILTER_PRICE_MIN = 100.0;
    private static final double FILTER_PRICE_MAX = 300.0;
    private static final double LIVE_WRITE_MIN_DURATION_SEC = 5.0;

    private static final String[] VOCAB = new String[] {
        "running",
        "marathon",
        "trail",
        "lightweight",
        "carbon",
        "cushion",
        "waterproof",
        "breathable",
        "insulated",
        "durable",
        "ergonomic",
        "wireless",
        "portable",
        "compact",
        "precision",
        "titanium",
        "ceramic",
        "organic",
        "thermal",
        "modular",
        "synthetic",
        "ultralight",
        "aero",
        "hybrid",
        "pro",
        "elite",
        "classic",
        "studio",
        "urban",
        "alpine" };

    private static final String[] QUERY_TERMS = new String[] {
        "running trail",
        "lightweight carbon",
        "waterproof durable",
        "wireless portable",
        "insulated alpine",
        "ergonomic studio",
        "ultralight marathon",
        "thermal breathable" };

    private static final String[] RESCORE_TERMS = new String[] {
        "marathon",
        "carbon",
        "waterproof",
        "portable",
        "alpine",
        "studio",
        "trail",
        "breathable" };

    private ExternalVsEsKnnLocalBenchmark() {}

    record Config(
        boolean enableEs,
        boolean enableRedis,
        boolean enableVespa,
        boolean enableQdrant,
        boolean enableMilvus,
        String esLabel,
        boolean enableCoordinator,
        boolean enableShard,
        int docs,
        int dims,
        int clusters,
        int shards,
        int hnswM,
        int efConstruction,
        int efSearch,
        int queryCount,
        int warmupIters,
        int measureIters,
        int[] concurrencies,
        int recallSample,
        long seed,
        boolean forceMerge,
        int liveWriteRate,
        Path tlsCaCert,
        String vespaTlsCert,
        String vespaTlsKey,
        List<RedisEndpoint> redisNodes,
        int channelsPerNode,
        String redisHybridPolicy,
        List<String> vespaUrls,
        String vespaConfigUrl,
        List<String> vespaNodeHosts,
        List<String> vespaMetricsUrls,
        VespaVectorEncoding vespaVectorEncoding,
        int vespaFeedConcurrency,
        List<String> qdrantUrls,
        List<String> milvusUrls,
        List<String> milvusMetricsUrls,
        int esProcessors,
        List<String> externalEsUrls,
        boolean skipIndex,
        double minRecall,
        double maxScoreDelta,
        String cpuPinInfo,
        Path outputJson
    ) {
        boolean anyExternal() {
            return enableRedis || enableVespa || enableQdrant || enableMilvus;
        }

        boolean vespaShardAligned() {
            return enableShard && vespaNodeHosts.size() == shards;
        }

        boolean vespaTlsEnabled() {
            return vespaTlsCert != null && vespaTlsCert.isBlank() == false && vespaTlsKey != null && vespaTlsKey.isBlank() == false;
        }

        List<String> enabledModeNames() {
            List<String> modes = new ArrayList<>(2);
            if (enableCoordinator) {
                modes.add("coordinator");
            }
            if (enableShard) {
                modes.add("shard");
            }
            return List.copyOf(modes);
        }

        List<String> enabledEngineNames() {
            List<String> names = new ArrayList<>(10);
            if (enableCoordinator && enableShard == false) {
                if (enableEs) {
                    names.add(esLabel + "_knn");
                }
                if (enableRedis) {
                    names.add("redis_knn");
                }
                if (enableVespa) {
                    names.add("vespa_knn");
                }
                if (enableQdrant) {
                    names.add("qdrant_knn");
                }
                if (enableMilvus) {
                    names.add("milvus_knn");
                }
                return List.copyOf(names);
            }
            if (enableCoordinator) {
                if (enableEs) {
                    names.add(esLabel + "_coord");
                }
                if (enableRedis) {
                    names.add("redis_coord");
                }
                if (enableVespa) {
                    names.add("vespa_coord");
                }
                if (enableQdrant) {
                    names.add("qdrant_coord");
                }
                if (enableMilvus) {
                    names.add("milvus_coord");
                }
            }
            if (enableShard) {
                if (enableEs) {
                    names.add(esLabel + "_shard");
                }
                if (enableRedis) {
                    names.add("redis_shard");
                }
                if (enableVespa) {
                    names.add("vespa_shard");
                }
                if (enableQdrant) {
                    names.add("qdrant_shard");
                }
                if (enableMilvus) {
                    names.add("milvus_shard");
                }
            }
            return List.copyOf(names);
        }

        String label(String baseEngine, boolean shardMode) {
            String resolvedBase = "es".equals(baseEngine) ? esLabel : baseEngine;
            if (enableCoordinator && enableShard == false && shardMode == false) {
                return resolvedBase + "_knn";
            }
            return resolvedBase + (shardMode ? "_shard" : "_coord");
        }

        boolean isEsEngineLabel(String engineLabel) {
            return engineLabel.equals(esLabel + "_knn")
                || engineLabel.equals(esLabel + "_coord")
                || engineLabel.equals(esLabel + "_shard");
        }

        static Config parse(String[] args) {
            Boolean explicitEs = null;
            Boolean explicitRedis = null;
            Boolean explicitVespa = null;
            Boolean explicitQdrant = null;
            Boolean explicitMilvus = null;
            String esLabel = "es";
            Boolean explicitCoord = null;
            Boolean explicitShard = null;
            int docs = 250_000;
            int dims = 768;
            int clusters = 256;
            int shards = 3;
            int hnswM = 16;
            int efConstruction = 100;
            int efSearch = 100;
            int queryCount = 200;
            int warmupIters = 50;
            int measureIters = 500;
            int[] concurrencies = new int[] { 1, 16, 32 };
            int recallSample = 50;
            long seed = 42L;
            boolean forceMerge = false;
            int liveWriteRate = 60;
            Path tlsCaCert = null;
            String vespaTlsCert = null;
            String vespaTlsKey = null;
            String redisHost = "127.0.0.1";
            int redisPort = 16379;
            List<RedisEndpoint> explicitRedisNodes = null;
            int channelsPerNode = 4;
            String redisHybridPolicy = null; // null => RediSearch auto hybrid policy
            List<String> explicitVespaUrls = new ArrayList<>();
            String vespaConfigUrl = null;
            List<String> vespaNodeHosts = new ArrayList<>();
            List<String> vespaMetricsUrls = new ArrayList<>();
            VespaVectorEncoding vespaVectorEncoding = VespaVectorEncoding.HEX;
            int vespaFeedConcurrency = 64;
            List<String> explicitQdrantUrls = new ArrayList<>();
            List<String> explicitMilvusUrls = new ArrayList<>();
            List<String> milvusMetricsUrls = new ArrayList<>();
            int esProcessors = 2;
            List<String> externalEsUrls = new ArrayList<>();
            boolean skipIndex = false;
            double minRecall = 0.70;
            double maxScoreDelta = 1e-4;
            String cpuPinInfo = "";
            Path outputJson = null;

            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                String key;
                String val;
                int eq = arg.indexOf('=');
                if (eq > 0) {
                    key = arg.substring(0, eq);
                    val = arg.substring(eq + 1);
                } else if (arg.equals("--skip-index")) {
                    skipIndex = true;
                    continue;
                } else if (arg.equals("--force-merge")) {
                    forceMerge = true;
                    continue;
                } else if (arg.equals("--no-force-merge")) {
                    forceMerge = false;
                    continue;
                } else if (i + 1 < args.length) {
                    key = arg;
                    val = args[++i];
                } else {
                    throw new IllegalArgumentException("Missing value for argument: " + arg);
                }

                switch (key) {
                    case "--engines" -> {
                        explicitEs = false;
                        explicitRedis = false;
                        explicitVespa = false;
                        explicitQdrant = false;
                        explicitMilvus = false;
                        for (String part : val.split(",")) {
                            String tok = part.trim().toLowerCase(Locale.ROOT);
                            if (tok.isEmpty()) {
                                continue;
                            }
                            switch (tok) {
                                case "es", "es_knn" -> explicitEs = true;
                                case "es_matched" -> {
                                    explicitEs = true;
                                    esLabel = "es_matched";
                                }
                                case "redis", "redis_knn" -> explicitRedis = true;
                                case "vespa", "vespa_knn" -> explicitVespa = true;
                                case "qdrant", "qdrant_knn" -> explicitQdrant = true;
                                case "milvus", "milvus_knn" -> explicitMilvus = true;
                                case "all" -> {
                                    explicitEs = true;
                                    explicitRedis = true;
                                    explicitVespa = true;
                                    explicitQdrant = true;
                                    explicitMilvus = true;
                                }
                                default -> throw new IllegalArgumentException(
                                    "Unknown engine ["
                                        + part
                                        + "] in --engines (supported: es, es_matched, redis, vespa, qdrant, milvus, all)"
                                );
                            }
                        }
                    }
                    case "--es-label" -> {
                        String trimmed = val.trim().toLowerCase(Locale.ROOT);
                        if (trimmed.isEmpty() || trimmed.matches("[a-z0-9_]+") == false) {
                            throw new IllegalArgumentException("--es-label must match [a-z0-9_]+, got [" + val + "]");
                        }
                        esLabel = trimmed;
                    }
                    case "--modes" -> {
                        explicitCoord = false;
                        explicitShard = false;
                        for (String part : val.split(",")) {
                            String tok = part.trim().toLowerCase(Locale.ROOT);
                            if (tok.isEmpty()) {
                                continue;
                            }
                            switch (tok) {
                                case "coordinator", "coord" -> explicitCoord = true;
                                case "shard" -> explicitShard = true;
                                case "both", "all" -> {
                                    explicitCoord = true;
                                    explicitShard = true;
                                }
                                default -> throw new IllegalArgumentException(
                                    "Unknown mode [" + part + "] in --modes (supported: coordinator, shard, both)"
                                );
                            }
                        }
                    }
                    case "--docs" -> docs = Integer.parseInt(val);
                    case "--dims" -> dims = Integer.parseInt(val);
                    case "--clusters" -> clusters = Integer.parseInt(val);
                    case "--shards" -> shards = Integer.parseInt(val);
                    case "--m" -> hnswM = Integer.parseInt(val);
                    case "--ef-construction" -> efConstruction = Integer.parseInt(val);
                    case "--ef-search" -> efSearch = Integer.parseInt(val);
                    case "--queries" -> queryCount = Integer.parseInt(val);
                    case "--warmup-iters" -> warmupIters = Integer.parseInt(val);
                    case "--measure-iters" -> measureIters = Integer.parseInt(val);
                    case "--concurrency" -> {
                        String[] parts = val.split(",");
                        concurrencies = new int[parts.length];
                        for (int c = 0; c < parts.length; c++) {
                            concurrencies[c] = Integer.parseInt(parts[c].trim());
                        }
                    }
                    case "--recall-sample" -> recallSample = Integer.parseInt(val);
                    case "--seed" -> seed = Long.parseLong(val);
                    case "--force-merge" -> forceMerge = Boolean.parseBoolean(val);
                    case "--live-write-rate" -> liveWriteRate = Integer.parseInt(val);
                    case "--tls-ca-cert" -> {
                        String trimmed = val.trim();
                        tlsCaCert = trimmed.isEmpty() ? null : PathUtils.get(trimmed);
                    }
                    case "--vespa-tls-cert" -> {
                        String trimmed = val.trim();
                        vespaTlsCert = trimmed.isEmpty() ? null : trimmed;
                    }
                    case "--vespa-tls-key" -> {
                        String trimmed = val.trim();
                        vespaTlsKey = trimmed.isEmpty() ? null : trimmed;
                    }
                    case "--redis-host" -> redisHost = val;
                    case "--redis-port" -> redisPort = Integer.parseInt(val);
                    case "--redis-nodes" -> {
                        List<String> specs = splitCsv(val);
                        explicitRedisNodes = RedisEndpoint.parseList(specs);
                    }
                    case "--channels-per-node" -> channelsPerNode = Integer.parseInt(val);
                    case "--redis-hybrid-policy" -> {
                        String pol = val.trim().toLowerCase(Locale.ROOT);
                        if (pol.isEmpty() || "auto".equals(pol)) {
                            redisHybridPolicy = null;
                        } else if ("batches".equals(pol) || "adhoc_bf".equals(pol)) {
                            redisHybridPolicy = pol;
                        } else {
                            throw new IllegalArgumentException(
                                "--redis-hybrid-policy must be one of [auto, batches, adhoc_bf], got [" + val + "]"
                            );
                        }
                    }
                    case "--vespa-url", "--vespa-urls" -> {
                        for (String u : splitCsv(val)) {
                            explicitVespaUrls.add(stripTrailingSlash(u));
                        }
                    }
                    case "--vespa-config-url" -> {
                        String trimmed = val.trim();
                        vespaConfigUrl = trimmed.isEmpty() ? null : stripTrailingSlash(trimmed);
                    }
                    case "--vespa-node-hosts" -> vespaNodeHosts.addAll(splitCsv(val));
                    case "--vespa-metrics-urls" -> {
                        for (String u : splitCsv(val)) {
                            vespaMetricsUrls.add(stripTrailingSlash(u));
                        }
                    }
                    case "--vespa-vector-encoding" -> vespaVectorEncoding = VespaVectorEncoding.fromString(val);
                    case "--vespa-feed-concurrency" -> vespaFeedConcurrency = Integer.parseInt(val);
                    case "--qdrant-url", "--qdrant-urls" -> {
                        for (String u : splitCsv(val)) {
                            explicitQdrantUrls.add(stripTrailingSlash(u));
                        }
                    }
                    case "--milvus-url", "--milvus-urls" -> {
                        for (String u : splitCsv(val)) {
                            explicitMilvusUrls.add(stripTrailingSlash(u));
                        }
                    }
                    case "--milvus-metrics-urls" -> {
                        for (String u : splitCsv(val)) {
                            milvusMetricsUrls.add(stripTrailingSlash(u));
                        }
                    }
                    case "--es-processors" -> esProcessors = Integer.parseInt(val);
                    case "--es-url", "--es-urls" -> {
                        for (String u : splitCsv(val)) {
                            externalEsUrls.add(stripTrailingSlash(u));
                        }
                    }
                    case "--min-recall" -> minRecall = Double.parseDouble(val);
                    case "--max-score-delta" -> maxScoreDelta = Double.parseDouble(val);
                    case "--cpu-pin-info" -> cpuPinInfo = val;
                    case "--output-json" -> outputJson = PathUtils.get(val);
                    default -> throw new IllegalArgumentException("Unknown argument: " + key);
                }
            }

            boolean enableEs = explicitEs != null ? explicitEs : true;
            boolean enableRedis = explicitRedis != null ? explicitRedis : true;
            boolean enableVespa = explicitVespa != null ? explicitVespa : (explicitVespaUrls.isEmpty() == false);
            boolean enableQdrant = explicitQdrant != null ? explicitQdrant : (explicitQdrantUrls.isEmpty() == false);
            boolean enableMilvus = explicitMilvus != null ? explicitMilvus : (explicitMilvusUrls.isEmpty() == false);
            if (enableEs == false && enableRedis == false && enableVespa == false && enableQdrant == false && enableMilvus == false) {
                throw new IllegalArgumentException("--engines must select at least one engine (es, es_matched, redis, vespa, qdrant, milvus)");
            }
            boolean enableCoordinator = explicitCoord != null ? explicitCoord : true;
            boolean enableShard = explicitShard != null ? explicitShard : false;
            if (enableCoordinator == false && enableShard == false) {
                throw new IllegalArgumentException("--modes must select at least one execution mode (coordinator, shard)");
            }

            List<RedisEndpoint> resolvedRedisNodes = explicitRedisNodes != null && explicitRedisNodes.isEmpty() == false
                ? explicitRedisNodes
                : List.of(new RedisEndpoint(redisHost, redisPort));
            List<String> resolvedVespaUrls = explicitVespaUrls.isEmpty() == false
                ? List.copyOf(explicitVespaUrls)
                : List.of("http://127.0.0.1:18081");
            List<String> resolvedQdrantUrls = explicitQdrantUrls.isEmpty() == false
                ? List.copyOf(explicitQdrantUrls)
                : List.of("http://127.0.0.1:16331");
            List<String> resolvedMilvusUrls = explicitMilvusUrls.isEmpty() == false
                ? List.copyOf(explicitMilvusUrls)
                : List.of("http://127.0.0.1:19531");
            List<String> resolvedVespaNodeHosts;
            if (vespaNodeHosts.isEmpty() == false) {
                resolvedVespaNodeHosts = List.copyOf(vespaNodeHosts);
            } else if (resolvedVespaUrls.size() == 1) {
                resolvedVespaNodeHosts = List.of("localhost");
            } else {
                List<String> generated = new ArrayList<>(resolvedVespaUrls.size());
                for (int idx = 1; idx <= resolvedVespaUrls.size(); idx++) {
                    generated.add("vespa-" + idx);
                }
                resolvedVespaNodeHosts = List.copyOf(generated);
            }

            if (docs < 1) {
                throw new IllegalArgumentException("--docs must be >= 1, got [" + docs + "]");
            }
            if (dims < 1 || dims > 4096) {
                throw new IllegalArgumentException("--dims must be in [1, 4096], got [" + dims + "]");
            }
            if (clusters < 1) {
                throw new IllegalArgumentException("--clusters must be >= 1, got [" + clusters + "]");
            }
            if (shards < 1) {
                throw new IllegalArgumentException("--shards must be >= 1, got [" + shards + "]");
            }
            if (hnswM < 2) {
                throw new IllegalArgumentException("--m must be >= 2, got [" + hnswM + "]");
            }
            if (efConstruction < 1) {
                throw new IllegalArgumentException("--ef-construction must be >= 1, got [" + efConstruction + "]");
            }
            int minEfSearch = Math.min(10, docs);
            if (efSearch < minEfSearch) {
                throw new IllegalArgumentException("--ef-search must be >= " + minEfSearch + ", got [" + efSearch + "]");
            }
            if (queryCount < 1) {
                throw new IllegalArgumentException("--queries must be >= 1, got [" + queryCount + "]");
            }
            if (warmupIters < 0) {
                throw new IllegalArgumentException("--warmup-iters must be >= 0, got [" + warmupIters + "]");
            }
            if (measureIters < 1) {
                throw new IllegalArgumentException("--measure-iters must be >= 1, got [" + measureIters + "]");
            }
            if (recallSample < 1) {
                throw new IllegalArgumentException("--recall-sample must be >= 1, got [" + recallSample + "]");
            }
            if (liveWriteRate < 0 || liveWriteRate > 10_000) {
                throw new IllegalArgumentException("--live-write-rate must be in [0, 10000], got [" + liveWriteRate + "]");
            }
            if (concurrencies.length == 0) {
                throw new IllegalArgumentException("--concurrency must contain at least one positive integer");
            }
            for (int c : concurrencies) {
                if (c < 1) {
                    throw new IllegalArgumentException("--concurrency values must be >= 1, got [" + c + "]");
                }
            }
            if (channelsPerNode < 1) {
                throw new IllegalArgumentException("--channels-per-node must be >= 1, got [" + channelsPerNode + "]");
            }
            if (vespaFeedConcurrency < 1 || vespaFeedConcurrency > 512) {
                throw new IllegalArgumentException("--vespa-feed-concurrency must be in [1, 512], got [" + vespaFeedConcurrency + "]");
            }
            if (esProcessors < 1) {
                throw new IllegalArgumentException("--es-processors must be >= 1, got [" + esProcessors + "]");
            }
            return new Config(
                enableEs,
                enableRedis,
                enableVespa,
                enableQdrant,
                enableMilvus,
                esLabel,
                enableCoordinator,
                enableShard,
                docs,
                dims,
                clusters,
                shards,
                hnswM,
                efConstruction,
                efSearch,
                queryCount,
                warmupIters,
                measureIters,
                concurrencies,
                Math.min(recallSample, queryCount),
                seed,
                forceMerge,
                liveWriteRate,
                tlsCaCert,
                vespaTlsCert,
                vespaTlsKey,
                resolvedRedisNodes,
                channelsPerNode,
                redisHybridPolicy,
                resolvedVespaUrls,
                vespaConfigUrl,
                resolvedVespaNodeHosts,
                List.copyOf(vespaMetricsUrls),
                vespaVectorEncoding,
                vespaFeedConcurrency,
                resolvedQdrantUrls,
                resolvedMilvusUrls,
                List.copyOf(milvusMetricsUrls),
                esProcessors,
                List.copyOf(externalEsUrls),
                skipIndex,
                minRecall,
                maxScoreDelta,
                cpuPinInfo,
                outputJson
            );
        }

        private static List<String> splitCsv(String val) {
            List<String> out = new ArrayList<>();
            for (String part : val.split(",")) {
                String trimmed = part.trim();
                if (trimmed.isEmpty() == false) {
                    out.add(trimmed);
                }
            }
            return out;
        }

        private static String stripTrailingSlash(String url) {
            return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
        }
    }

    record Dataset(
        float[][] docVectors,
        String[] titles,
        String[] categories,
        boolean[] inStock,
        double[] prices,
        float[][] queryVectors,
        String[] queryLexical,
        String[] queryRescore
    ) {}

    record LatencyStats(
        String scenario,
        String engine,
        int concurrency,
        int requests,
        double elapsedSec,
        double qps,
        double avgMs,
        double p50Ms,
        double p95Ms,
        double p99Ms,
        double maxMs
    ) {}

    record EngineRecall(double recallAt10, double maxScoreDelta, int overlappingPairs) {}

    record RecallReport(
        double esRecallAt10,
        double redisRecallAt10,
        double redisMaxScoreDelta,
        int redisOverlappingPairs,
        double vespaRecallAt10,
        double vespaMaxScoreDelta,
        int vespaOverlappingPairs,
        double qdrantRecallAt10,
        double qdrantMaxScoreDelta,
        int qdrantOverlappingPairs,
        double milvusRecallAt10,
        double milvusMaxScoreDelta,
        int milvusOverlappingPairs,
        Map<String, EngineRecall> byEngine
    ) {
        RecallReport(
            double esRecallAt10,
            double redisRecallAt10,
            double redisMaxScoreDelta,
            int redisOverlappingPairs,
            double vespaRecallAt10,
            double vespaMaxScoreDelta,
            int vespaOverlappingPairs
        ) {
            this(
                esRecallAt10,
                redisRecallAt10,
                redisMaxScoreDelta,
                redisOverlappingPairs,
                vespaRecallAt10,
                vespaMaxScoreDelta,
                vespaOverlappingPairs,
                0.0,
                0.0,
                0,
                0.0,
                0.0,
                0,
                Map.of()
            );
        }
    }

    record IndexStats(
        double esKnnIndexSec,
        double esKnnForceMergeSec,
        long esKnnStoreBytes,
        double esExtIndexSec,
        double esExtForceMergeSec,
        long esExtStoreBytes,
        double redisIndexSec,
        long redisUsedMemoryBytes,
        long redisRssMemoryBytes,
        double vespaDeploySec,
        double vespaIndexSec,
        long vespaUsedMemoryBytes,
        long vespaAllocatedMemoryBytes,
        double qdrantIndexSec,
        long qdrantUsedMemoryBytes,
        long qdrantRssMemoryBytes,
        double milvusIndexSec,
        long milvusUsedMemoryBytes,
        long milvusRssMemoryBytes
    ) {
        IndexStats(
            double esKnnIndexSec,
            double esKnnForceMergeSec,
            long esKnnStoreBytes,
            double esExtIndexSec,
            double esExtForceMergeSec,
            long esExtStoreBytes,
            double redisIndexSec,
            long redisUsedMemoryBytes,
            long redisRssMemoryBytes,
            double vespaDeploySec,
            double vespaIndexSec,
            long vespaUsedMemoryBytes,
            long vespaAllocatedMemoryBytes
        ) {
            this(
                esKnnIndexSec,
                esKnnForceMergeSec,
                esKnnStoreBytes,
                esExtIndexSec,
                esExtForceMergeSec,
                esExtStoreBytes,
                redisIndexSec,
                redisUsedMemoryBytes,
                redisRssMemoryBytes,
                vespaDeploySec,
                vespaIndexSec,
                vespaUsedMemoryBytes,
                vespaAllocatedMemoryBytes,
                0.0,
                0L,
                0L,
                0.0,
                0L,
                0L
            );
        }
    }

    @SuppressForbidden(reason = "CLI benchmark tool writes formatted progress and tables to stdout")
    public static void main(String[] args) throws Exception {
        LogConfigurator.configureWithoutConfig(Settings.builder().put("logger.level", "WARN").build());
        Config cfg = Config.parse(args);

        printBanner(cfg);

        // 1. Verify enabled external backends are reachable
        boolean redisClusterMode = cfg.enableRedis() && verifyRedisReady(cfg.redisNodes());

        // 2. Connect to external ES cluster (--es-urls) or fall back to an embedded local ES node
        Node embeddedNode = null;
        HttpClient http = null;
        HttpClient vespaHttp = null;
        Path tempHome = null;
        List<String> esUrls;
        try {
            if (cfg.externalEsUrls().isEmpty() == false) {
                esUrls = cfg.externalEsUrls();
                System.out.printf(Locale.ROOT, "Using external Elasticsearch cluster (%d node(s)): %s%n", esUrls.size(), esUrls);
            } else {
                tempHome = Files.createTempDirectory("es-external-knn-bench-");
                embeddedNode = startEmbeddedNode(tempHome, cfg, redisClusterMode);
                TransportAddress httpAddr = embeddedNode.injector().getInstance(HttpServerTransport.class).boundAddress().publishAddress();
                String localUrl = "http://" + httpAddr.getAddress() + ":" + httpAddr.getPort();
                esUrls = List.of(localUrl);
                System.out.printf(
                    Locale.ROOT,
                    "Started embedded Elasticsearch node (%s, node.processors=%d, Netty4 HTTP + ExternalKnnPlugin)%n",
                    localUrl,
                    cfg.esProcessors()
                );
            }

            String primaryEsUrl = esUrls.get(0);
            SSLContext sslContext = cfg.tlsCaCert() != null ? buildSslContextFromPem(cfg.tlsCaCert()) : null;
            HttpClient.Builder httpBuilder = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10));
            if (sslContext != null) {
                httpBuilder.sslContext(sslContext);
            }
            http = httpBuilder.build();
            boolean vespaUsesHttps = cfg.vespaUrls().stream().anyMatch(u -> u.toLowerCase(Locale.ROOT).startsWith("https://"));
            HttpClient.Builder vespaHttpBuilder = HttpClient.newBuilder()
                .version(vespaUsesHttps ? HttpClient.Version.HTTP_2 : HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10));
            if (sslContext != null) {
                vespaHttpBuilder.sslContext(sslContext);
            }
            vespaHttp = vespaHttpBuilder.build();

            waitForEsGreen(http, esUrls);
            if (cfg.enableQdrant()) {
                verifyQdrantReady(http, cfg.qdrantUrls());
            }
            if (cfg.enableMilvus()) {
                verifyMilvusReady(http, cfg.milvusUrls(), cfg.milvusMetricsUrls());
            }

            // 3. Generate deterministic clustered unit-normalized dataset & query pool
            System.out.printf(
                Locale.ROOT,
                "Generating deterministic dataset: %,d docs x %dd float32 (%d Gaussian clusters) + %d unseen queries...%n",
                cfg.docs(),
                cfg.dims(),
                cfg.clusters(),
                cfg.queryCount()
            );
            long genStart = System.nanoTime();
            Dataset data = generateDataset(cfg);
            System.out.printf(Locale.ROOT, "Dataset generated in %.2fs%n%n", nanosToSec(System.nanoTime() - genStart));

            // 4. Create indices & load identical data into enabled engines
            IndexStats indexStats;
            int[] docEsShard = null;
            if (cfg.skipIndex()) {
                long esKnnBytes = cfg.enableEs() ? fetchStoreSizeBytes(http, primaryEsUrl, ES_KNN_INDEX) : 0L;
                long esExtBytes = cfg.anyExternal() ? fetchStoreSizeBytes(http, primaryEsUrl, EXT_KNN_INDEX) : 0L;
                long[] redisMem = cfg.enableRedis() ? fetchRedisMemoryBytes(cfg.redisNodes()) : new long[] { 0L, 0L };
                if (cfg.enableVespa()) {
                    waitForVespaContainersReady(http, cfg.vespaUrls(), cfg.vespaShardAligned());
                }
                long[] vespaMem = cfg.enableVespa() ? fetchVespaMemoryBytes(http, cfg.vespaMetricsUrls()) : new long[] { 0L, 0L };
                long[] qdrantMem = cfg.enableQdrant() ? fetchQdrantMemoryBytes(http, cfg.qdrantUrls()) : new long[] { 0L, 0L };
                long[] milvusMem = cfg.enableMilvus() ? fetchMilvusMemoryBytes(http, cfg.milvusMetricsUrls()) : new long[] { 0L, 0L };
                if (cfg.anyExternal()) {
                    docEsShard = computeDocEsShards(http, primaryEsUrl, EXT_KNN_INDEX, cfg.docs(), cfg.shards());
                }
                indexStats = new IndexStats(
                    0,
                    0,
                    esKnnBytes,
                    0,
                    0,
                    esExtBytes,
                    0,
                    redisMem[0],
                    redisMem[1],
                    0,
                    0,
                    vespaMem[0],
                    vespaMem[1],
                    0,
                    qdrantMem[0],
                    qdrantMem[1],
                    0,
                    milvusMem[0],
                    milvusMem[1]
                );
                System.out.println("Skipping indexing (--skip-index). Reusing existing indices.");
            } else {
                PopulateOutcome pop = buildAndPopulateIndices(http, vespaHttp, esUrls, cfg, data);
                indexStats = pop.stats();
                docEsShard = pop.docEsShard();
            }
            printIndexSummary(cfg, indexStats);

            // 5. Verify exact brute-force ground-truth Recall@10 and score parity across all enabled engines
            RecallReport recall = verifyRecallAndScoreParity(http, esUrls, cfg, data);
            printRecallSummary(cfg, recall, cfg.recallSample());
            enforceCorrectnessGate(cfg, recall);

            // 6. Pre-build identical HTTP JSON payloads for all production scenarios across enabled engines & modes
            int lowK = Math.min(10, cfg.docs());
            int highK = Math.min(100, cfg.docs());
            int highEf = Math.max(cfg.efSearch(), highK);
            String vespaCoordIndex = cfg.vespaShardAligned() ? "*" : VESPA_SCHEMA;
            String vespaShardIndex = cfg.vespaShardAligned() ? VESPA_SCHEMA + "_{shard_id}" : VESPA_SCHEMA;

            String s1 = String.format(Locale.ROOT, "1. Pure KNN (k=%d, ef=%d)", lowK, cfg.efSearch());
            String s2 = String.format(Locale.ROOT, "2. High-K KNN (k=%d, ef=%d)", highK, highEf);
            String s3 = String.format(Locale.ROOT, "3. Filtered 1%% (cat+stock+price, k=%d)", lowK);
            String s4 = String.format(Locale.ROOT, "4. Hybrid (BM25+KNN, k=%d)", highK);
            String s5 = String.format(Locale.ROOT, "5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=%d)", highK);
            String s6 = cfg.liveWriteRate() > 0
                ? String.format(Locale.ROOT, "6. Live Traffic (Hybrid Full + %d writes/s)", cfg.liveWriteRate())
                : null;

            List<String> readScenarios = List.of(s1, s2, s3, s4, s5);

            String redisFilter1Pct = String.format(
                Locale.ROOT,
                "@category:{cat_0} @in_stock:{true} @price:[%.0f %.0f]",
                FILTER_PRICE_MIN,
                FILTER_PRICE_MAX
            );
            String vespaFilter1Pct = String.format(
                Locale.ROOT,
                "category contains \"cat_0\" and in_stock = true and price >= %.1f and price <= %.1f",
                FILTER_PRICE_MIN,
                FILTER_PRICE_MAX
            );
            String qdrantFilter1Pct = String.format(
                Locale.ROOT,
                "{\"must\":[{\"key\":\"category\",\"match\":{\"value\":\"cat_0\"}},"
                    + "{\"key\":\"in_stock\",\"match\":{\"value\":true}},"
                    + "{\"key\":\"price\",\"range\":{\"gte\":%.1f,\"lte\":%.1f}}]}",
                FILTER_PRICE_MIN,
                FILTER_PRICE_MAX
            );
            String milvusFilter1Pct = String.format(
                Locale.ROOT,
                "category == \"cat_0\" and in_stock == true and price >= %.1f and price <= %.1f",
                FILTER_PRICE_MIN,
                FILTER_PRICE_MAX
            );

            List<EngineRunSpec> engineSpecs = new ArrayList<>(6);
            String esSearchPath = "/" + ES_KNN_INDEX + "/_search";
            String extSearchPath = "/" + EXT_KNN_INDEX + "/_search";

            if (cfg.enableCoordinator()) {
                if (cfg.enableEs()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(s1, buildEsKnnPayloads(data, lowK, cfg.efSearch(), false, false));
                    p.put(s2, buildEsKnnPayloads(data, highK, highEf, false, false));
                    p.put(s3, buildEsKnnPayloads(data, lowK, cfg.efSearch(), true, false));
                    p.put(s4, buildEsHybridPayloads(data, highK, highEf, false, false));
                    p.put(s5, buildEsHybridPayloads(data, highK, highEf, true, false));
                    if (s6 != null) {
                        p.put(s6, p.get(s5));
                    }
                    engineSpecs.add(new EngineRunSpec(cfg.label("es", false), esSearchPath, p));
                }
                if (cfg.enableRedis()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(s1, buildRedisKnnPayloads(data, lowK, cfg.efSearch(), false, null, null, false));
                    p.put(s2, buildRedisKnnPayloads(data, highK, highEf, false, null, null, false));
                    p.put(s3, buildRedisKnnPayloads(data, lowK, cfg.efSearch(), false, redisFilter1Pct, cfg.redisHybridPolicy(), false));
                    p.put(s4, buildRedisHybridPayloads(data, highK, highEf, false, false));
                    p.put(s5, buildRedisHybridPayloads(data, highK, highEf, true, false));
                    if (s6 != null) {
                        p.put(s6, p.get(s5));
                    }
                    engineSpecs.add(new EngineRunSpec(cfg.label("redis", false), extSearchPath, p));
                }
                if (cfg.enableVespa()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(s1, buildVespaKnnPayloads(data, lowK, cfg.efSearch(), false, null, cfg.vespaVectorEncoding(), vespaCoordIndex, false));
                    p.put(s2, buildVespaKnnPayloads(data, highK, highEf, false, null, cfg.vespaVectorEncoding(), vespaCoordIndex, false));
                    p.put(
                        s3,
                        buildVespaKnnPayloads(
                            data,
                            lowK,
                            cfg.efSearch(),
                            false,
                            vespaFilter1Pct,
                            cfg.vespaVectorEncoding(),
                            vespaCoordIndex,
                            false
                        )
                    );
                    p.put(s4, buildVespaHybridPayloads(data, highK, highEf, false, cfg.vespaVectorEncoding(), vespaCoordIndex, false));
                    p.put(s5, buildVespaHybridPayloads(data, highK, highEf, true, cfg.vespaVectorEncoding(), vespaCoordIndex, false));
                    if (s6 != null) {
                        p.put(s6, p.get(s5));
                    }
                    engineSpecs.add(new EngineRunSpec(cfg.label("vespa", false), extSearchPath, p));
                }
                if (cfg.enableQdrant()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(s1, buildQdrantKnnPayloads(data, lowK, cfg.efSearch(), false, null, false));
                    p.put(s2, buildQdrantKnnPayloads(data, highK, highEf, false, null, false));
                    p.put(s3, buildQdrantKnnPayloads(data, lowK, cfg.efSearch(), false, qdrantFilter1Pct, false));
                    p.put(s4, buildQdrantHybridPayloads(data, highK, highEf, false, false));
                    p.put(s5, buildQdrantHybridPayloads(data, highK, highEf, true, false));
                    if (s6 != null) {
                        p.put(s6, p.get(s5));
                    }
                    engineSpecs.add(new EngineRunSpec(cfg.label("qdrant", false), extSearchPath, p));
                }
                if (cfg.enableMilvus()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(s1, buildMilvusKnnPayloads(data, lowK, cfg.efSearch(), false, null, false));
                    p.put(s2, buildMilvusKnnPayloads(data, highK, highEf, false, null, false));
                    p.put(s3, buildMilvusKnnPayloads(data, lowK, cfg.efSearch(), false, milvusFilter1Pct, false));
                    p.put(s4, buildMilvusHybridPayloads(data, highK, highEf, false, false));
                    p.put(s5, buildMilvusHybridPayloads(data, highK, highEf, true, false));
                    if (s6 != null) {
                        p.put(s6, p.get(s5));
                    }
                    engineSpecs.add(new EngineRunSpec(cfg.label("milvus", false), extSearchPath, p));
                }
            }
            if (cfg.enableShard()) {
                if (cfg.enableEs()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(s1, buildEsKnnPayloads(data, lowK, cfg.efSearch(), false, true));
                    p.put(s2, buildEsKnnPayloads(data, highK, highEf, false, true));
                    p.put(s3, buildEsKnnPayloads(data, lowK, cfg.efSearch(), true, true));
                    p.put(s4, buildEsHybridPayloads(data, highK, highEf, false, true));
                    p.put(s5, buildEsHybridPayloads(data, highK, highEf, true, true));
                    if (s6 != null) {
                        p.put(s6, p.get(s5));
                    }
                    engineSpecs.add(new EngineRunSpec(cfg.label("es", true), esSearchPath, p));
                }
                if (cfg.enableRedis()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(s1, buildRedisKnnPayloads(data, lowK, cfg.efSearch(), false, null, null, true));
                    p.put(s2, buildRedisKnnPayloads(data, highK, highEf, false, null, null, true));
                    p.put(s3, buildRedisKnnPayloads(data, lowK, cfg.efSearch(), false, redisFilter1Pct, cfg.redisHybridPolicy(), true));
                    p.put(s4, buildRedisHybridPayloads(data, highK, highEf, false, true));
                    p.put(s5, buildRedisHybridPayloads(data, highK, highEf, true, true));
                    if (s6 != null) {
                        p.put(s6, p.get(s5));
                    }
                    engineSpecs.add(new EngineRunSpec(cfg.label("redis", true), extSearchPath, p));
                }
                if (cfg.enableVespa()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(s1, buildVespaKnnPayloads(data, lowK, cfg.efSearch(), false, null, cfg.vespaVectorEncoding(), vespaShardIndex, true));
                    p.put(s2, buildVespaKnnPayloads(data, highK, highEf, false, null, cfg.vespaVectorEncoding(), vespaShardIndex, true));
                    p.put(
                        s3,
                        buildVespaKnnPayloads(
                            data,
                            lowK,
                            cfg.efSearch(),
                            false,
                            vespaFilter1Pct,
                            cfg.vespaVectorEncoding(),
                            vespaShardIndex,
                            true
                        )
                    );
                    p.put(s4, buildVespaHybridPayloads(data, highK, highEf, false, cfg.vespaVectorEncoding(), vespaShardIndex, true));
                    p.put(s5, buildVespaHybridPayloads(data, highK, highEf, true, cfg.vespaVectorEncoding(), vespaShardIndex, true));
                    if (s6 != null) {
                        p.put(s6, p.get(s5));
                    }
                    engineSpecs.add(new EngineRunSpec(cfg.label("vespa", true), extSearchPath, p));
                }
                if (cfg.enableQdrant()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(s1, buildQdrantKnnPayloads(data, lowK, cfg.efSearch(), false, null, true));
                    p.put(s2, buildQdrantKnnPayloads(data, highK, highEf, false, null, true));
                    p.put(s3, buildQdrantKnnPayloads(data, lowK, cfg.efSearch(), false, qdrantFilter1Pct, true));
                    p.put(s4, buildQdrantHybridPayloads(data, highK, highEf, false, true));
                    p.put(s5, buildQdrantHybridPayloads(data, highK, highEf, true, true));
                    if (s6 != null) {
                        p.put(s6, p.get(s5));
                    }
                    engineSpecs.add(new EngineRunSpec(cfg.label("qdrant", true), extSearchPath, p));
                }
                if (cfg.enableMilvus()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(s1, buildMilvusKnnPayloads(data, lowK, cfg.efSearch(), false, null, true));
                    p.put(s2, buildMilvusKnnPayloads(data, highK, highEf, false, null, true));
                    p.put(s3, buildMilvusKnnPayloads(data, lowK, cfg.efSearch(), false, milvusFilter1Pct, true));
                    p.put(s4, buildMilvusHybridPayloads(data, highK, highEf, false, true));
                    p.put(s5, buildMilvusHybridPayloads(data, highK, highEf, true, true));
                    if (s6 != null) {
                        p.put(s6, p.get(s5));
                    }
                    engineSpecs.add(new EngineRunSpec(cfg.label("milvus", true), extSearchPath, p));
                }
            }

            // 7. Verify 1% multi-predicate range filter returns valid matching hits across all enabled engines
            verifyFilteredSanity(http, esUrls, engineSpecs, s3, data);

            // 8. Global JVM/JIT + HNSW page-cache warmup across all ES nodes before timing Scenario 1
            int globalWarmup = cfg.warmupIters() > 0 ? Math.max(150 * esUrls.size(), cfg.warmupIters() * 3) : 0;
            System.out.printf(
                Locale.ROOT,
                "%nRunning global JIT & cache warmup (%d requests/engine-mode across pure + hybrid queries)...%n",
                globalWarmup
            );
            for (EngineRunSpec spec : engineSpecs) {
                runWorkload(http, esUrls, spec.searchPath(), spec.payloads().get(s1), 4, globalWarmup, spec.label());
                runWorkload(http, esUrls, spec.searchPath(), spec.payloads().get(s5), 4, globalWarmup / 2, spec.label());
            }

            // 9. Run per-scenario warmup & timed measurements across read-only Scenarios 1..5
            List<LatencyStats> results = new ArrayList<>();
            for (String scenario : readScenarios) {
                for (EngineRunSpec spec : engineSpecs) {
                    runWorkload(http, esUrls, spec.searchPath(), spec.payloads().get(scenario), 4, cfg.warmupIters(), spec.label());
                }
                for (int conc : cfg.concurrencies()) {
                    int iters = conc == 1 ? Math.min(cfg.measureIters(), 200) : cfg.measureIters();
                    for (EngineRunSpec spec : engineSpecs) {
                        results.add(
                            measureWorkload(
                                scenario,
                                spec.label(),
                                http,
                                esUrls,
                                spec.searchPath(),
                                spec.payloads().get(scenario),
                                conc,
                                iters,
                                0.0
                            )
                        );
                    }
                }
            }

            // 9b. Scenario 7 (read-only, run before Live Traffic mutates backends): dedicated 10-shard ES index,
            // coordinator mode, k=1000, 10% category pre-filter, BM25 + aggs + rescore(window=1000), size=20
            List<LatencyStats> heavyResults = new ArrayList<>();
            if (cfg.enableCoordinator()) {
                int heavyK = Math.min(HEAVY_HYBRID_K, cfg.docs());
                int heavyEf = Math.max(cfg.efSearch(), heavyK);
                int heavyRescoreWindow = Math.min(HEAVY_HYBRID_RESCORE_WINDOW, cfg.docs());
                int heavySize = Math.min(HEAVY_HYBRID_SIZE, cfg.docs());
                String s7 = String.format(
                    Locale.ROOT,
                    "7. Heavy Hybrid 10s (k=%d, 10%% filter, rescore=%d, size=%d)",
                    heavyK,
                    heavyRescoreWindow,
                    heavySize
                );

                String redisFilter10Pct = "@category:{cat_0}";
                String vespaFilter10Pct = "category contains \"cat_0\"";
                String qdrantFilter10Pct = "{\"must\":[{\"key\":\"category\",\"match\":{\"value\":\"cat_0\"}}]}";
                String milvusFilter10Pct = "category == \"cat_0\"";

                String es10sSearchPath = "/" + ES_KNN_10S_INDEX + "/_search";
                String ext10sSearchPath = "/" + EXT_KNN_10S_INDEX + "/_search";
                List<EngineRunSpec> heavySpecs = new ArrayList<>(5);
                if (cfg.enableEs()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(s7, buildEsHeavyHybridPayloads(data, heavyK, heavyEf, heavyRescoreWindow, heavySize));
                    heavySpecs.add(new EngineRunSpec(cfg.label("es", false), es10sSearchPath, p));
                }
                if (cfg.enableRedis()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(
                        s7,
                        buildRedisHeavyHybridPayloads(
                            data,
                            heavyK,
                            heavyEf,
                            redisFilter10Pct,
                            cfg.redisHybridPolicy(),
                            heavyRescoreWindow,
                            heavySize
                        )
                    );
                    heavySpecs.add(new EngineRunSpec(cfg.label("redis", false), ext10sSearchPath, p));
                }
                if (cfg.enableVespa()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(
                        s7,
                        buildVespaHeavyHybridPayloads(
                            data,
                            heavyK,
                            heavyEf,
                            vespaFilter10Pct,
                            cfg.vespaVectorEncoding(),
                            vespaCoordIndex,
                            heavyRescoreWindow,
                            heavySize
                        )
                    );
                    heavySpecs.add(new EngineRunSpec(cfg.label("vespa", false), ext10sSearchPath, p));
                }
                if (cfg.enableQdrant()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(s7, buildQdrantHeavyHybridPayloads(data, heavyK, heavyEf, qdrantFilter10Pct, heavyRescoreWindow, heavySize));
                    heavySpecs.add(new EngineRunSpec(cfg.label("qdrant", false), ext10sSearchPath, p));
                }
                if (cfg.enableMilvus()) {
                    Map<String, String[]> p = new LinkedHashMap<>();
                    p.put(s7, buildMilvusHeavyHybridPayloads(data, heavyK, heavyEf, milvusFilter10Pct, heavyRescoreWindow, heavySize));
                    heavySpecs.add(new EngineRunSpec(cfg.label("milvus", false), ext10sSearchPath, p));
                }

                boolean needCreateHeavy10s = cfg.skipIndex() == false;
                if (cfg.skipIndex()) {
                    boolean esReady = cfg.enableEs() == false || indexExists(http, primaryEsUrl, ES_KNN_10S_INDEX);
                    boolean extReady = cfg.anyExternal() == false || indexExists(http, primaryEsUrl, EXT_KNN_10S_INDEX);
                    needCreateHeavy10s = (esReady == false || extReady == false);
                }
                if (needCreateHeavy10s) {
                    populateHeavyHybrid10ShardIndices(http, esUrls, cfg, data);
                }
                try {
                    verifyHeavyHybridSanity(http, esUrls, heavySpecs, s7, data, heavySize);
                    int heavyWarmup = cfg.warmupIters() > 0 ? Math.max(cfg.warmupIters(), 50) : 0;
                    for (EngineRunSpec spec : heavySpecs) {
                        runWorkload(http, esUrls, spec.searchPath(), spec.payloads().get(s7), 4, heavyWarmup, spec.label());
                    }
                    for (int conc : cfg.concurrencies()) {
                        int iters = conc == 1 ? Math.min(cfg.measureIters(), 200) : cfg.measureIters();
                        for (EngineRunSpec spec : heavySpecs) {
                            heavyResults.add(
                                measureWorkload(
                                    s7,
                                    spec.label(),
                                    http,
                                    esUrls,
                                    spec.searchPath(),
                                    spec.payloads().get(s7),
                                    conc,
                                    iters,
                                    0.0
                                )
                            );
                        }
                    }
                } finally {
                    if (needCreateHeavy10s) {
                        cleanupHeavyHybrid10ShardIndices(http, primaryEsUrl, cfg);
                    }
                }
            }

            // 10. Run Scenario 6: Live Traffic (Hybrid Full + concurrent background upserts into ES + external backend)
            double liveWriteAchievedWps = 0.0;
            if (s6 != null) {
                System.out.printf(
                    Locale.ROOT,
                    "%nStarting Scenario 6 background live writer (%d docs/sec concurrent upserts, ES refresh_interval=1s)...%n",
                    cfg.liveWriteRate()
                );
                try (LiveWriteDriver writer = LiveWriteDriver.start(http, vespaHttp, esUrls, cfg, data, docEsShard, redisClusterMode)) {
                    // Let background writes run for 2s so ES refresh & WAL/AOF pipelines are active before warmup
                    Thread.sleep(2000L);
                    writer.checkHealthy();
                    for (EngineRunSpec spec : engineSpecs) {
                        runWorkload(http, esUrls, spec.searchPath(), spec.payloads().get(s6), 4, cfg.warmupIters(), spec.label());
                        writer.checkHealthy();
                    }
                    for (int conc : cfg.concurrencies()) {
                        int iters = conc == 1 ? Math.min(cfg.measureIters(), 150) : cfg.measureIters();
                        double minDurSec = conc >= 8 ? LIVE_WRITE_MIN_DURATION_SEC : 0.0;
                        for (EngineRunSpec spec : engineSpecs) {
                            results.add(
                                measureWorkload(
                                    s6,
                                    spec.label(),
                                    http,
                                    esUrls,
                                    spec.searchPath(),
                                    spec.payloads().get(s6),
                                    conc,
                                    iters,
                                    minDurSec
                                )
                            );
                            writer.checkHealthy();
                        }
                    }
                    writer.checkHealthy();
                    liveWriteAchievedWps = writer.achievedWritesPerSec();
                    System.out.printf(
                        Locale.ROOT,
                        "Scenario 6 live writer completed %,d concurrent doc upserts cleanly (%.1f writes/s vs target %d writes/s, 0 errors).%n",
                        writer.totalDocsWritten(),
                        liveWriteAchievedWps,
                        cfg.liveWriteRate()
                    );
                }
            }

            results.addAll(heavyResults);

            printComparisonTable(cfg, results);

            if (cfg.outputJson() != null) {
                writeJsonReport(cfg, indexStats, recall, results, liveWriteAchievedWps);
                System.out.printf(Locale.ROOT, "%nSaved JSON benchmark report to: %s%n", cfg.outputJson().toAbsolutePath());
            }
        } finally {
            if (http != null) {
                http.close();
            }
            if (vespaHttp != null) {
                vespaHttp.close();
            }
            if (embeddedNode != null) {
                IOUtils.closeWhileHandlingException(embeddedNode);
                embeddedNode.awaitClose(15, TimeUnit.SECONDS);
            }
            if (tempHome != null) {
                deleteRecursively(tempHome);
            }
        }
    }

    private static Node startEmbeddedNode(Path tempHome, Config cfg, boolean redisClusterMode) throws Exception {
        Path configDir = tempHome.resolve("config");
        Files.createDirectories(configDir);

        Settings.Builder builder = Settings.builder()
            .put("cluster.name", "external-knn-local-benchmark")
            .put("node.name", "bench-node-0")
            .put(Environment.PATH_HOME_SETTING.getKey(), tempHome.toAbsolutePath().toString())
            .put("path.data", tempHome.resolve("data").toAbsolutePath().toString())
            .put("node.processors", cfg.esProcessors())
            .put("discovery.type", "single-node")
            .put("transport.type", "netty4")
            .put("transport.port", "0")
            .put("http.type", "netty4")
            .put("http.host", "127.0.0.1")
            .put("http.port", "0")
            .put("cluster.routing.allocation.disk.threshold_enabled", false)
            .put("indices.breaker.total.use_real_memory", false)
            .put("external_knn.fallback_on_error", false);

        if (cfg.enableRedis()) {
            RedisEndpoint firstRedis = cfg.redisNodes().get(0);
            builder.put("external_knn.default_provider", "redis")
                .put("external_knn.providers.redis.type", "redis")
                .put("external_knn.providers.redis.host", firstRedis.host())
                .put("external_knn.providers.redis.port", firstRedis.port())
                .put("external_knn.providers.redis.timeout", "15s")
                .put("external_knn.providers.redis.channels_per_node", cfg.channelsPerNode())
                .put("external_knn.providers.redis.max_in_flight_per_channel", 256)
                .put("external_knn.providers.redis.max_connections", Math.max(16, cfg.channelsPerNode() * 2))
                .put("external_knn.providers.redis.cluster.allow_partial_results", false);
            if (redisClusterMode || cfg.redisNodes().size() > 1) {
                List<String> nodeSpecs = cfg.redisNodes().stream().map(RedisEndpoint::toString).toList();
                builder.put("external_knn.providers.redis.cluster.enabled", redisClusterMode)
                    .putList("external_knn.providers.redis.nodes", nodeSpecs);
            }
        }

        if (cfg.enableVespa()) {
            if (cfg.enableRedis() == false) {
                builder.put("external_knn.default_provider", "vespa");
            }
            builder.put("external_knn.providers.vespa.type", "vespa")
                .putList("external_knn.providers.vespa.endpoints", cfg.vespaUrls())
                .put("external_knn.providers.vespa.http_version", "http2")
                .put("external_knn.providers.vespa.timeout", "15s")
                .put("external_knn.providers.vespa.connect_timeout", "5s")
                .put("external_knn.providers.vespa.max_concurrent_requests", 256)
                .put("external_knn.providers.vespa.ranking_profile", VESPA_RANK_PROFILE)
                .put("external_knn.providers.vespa.query_tensor", VESPA_QUERY_TENSOR)
                .put("external_knn.providers.vespa.summary", VESPA_SUMMARY)
                .put("external_knn.providers.vespa.allow_partial_coverage", false)
                .put("external_knn.providers.vespa.score_mode", "clamp_zero")
                .put("external_knn.providers.vespa.vector_encoding", cfg.vespaVectorEncoding().getValue())
                .put("external_knn.providers.vespa.target_hits_mode", "target_hits");
        }

        if (cfg.enableQdrant()) {
            if (cfg.enableRedis() == false && cfg.enableVespa() == false) {
                builder.put("external_knn.default_provider", "qdrant");
            }
            builder.put("external_knn.providers.qdrant.type", "qdrant")
                .putList("external_knn.providers.qdrant.endpoints", cfg.qdrantUrls())
                .put("external_knn.providers.qdrant.http_version", "http2")
                .put("external_knn.providers.qdrant.timeout", "15s")
                .put("external_knn.providers.qdrant.connect_timeout", "5s")
                .put("external_knn.providers.qdrant.max_concurrent_requests", 256)
                .put("external_knn.providers.qdrant.scatter_gather", cfg.qdrantUrls().size() > 1)
                .put("external_knn.providers.qdrant.allow_partial_results", false)
                .put("external_knn.providers.qdrant.hnsw_ef", cfg.efSearch())
                .put("external_knn.providers.qdrant.id_from_point_id", true);
        }

        if (cfg.enableMilvus()) {
            if (cfg.enableRedis() == false && cfg.enableVespa() == false && cfg.enableQdrant() == false) {
                builder.put("external_knn.default_provider", "milvus");
            }
            builder.put("external_knn.providers.milvus.type", "milvus")
                .putList("external_knn.providers.milvus.endpoints", cfg.milvusUrls())
                .put("external_knn.providers.milvus.http_version", "http2")
                .put("external_knn.providers.milvus.timeout", "15s")
                .put("external_knn.providers.milvus.connect_timeout", "5s")
                .put("external_knn.providers.milvus.max_concurrent_requests", 256)
                .put("external_knn.providers.milvus.scatter_gather", cfg.milvusUrls().size() > 1)
                .put("external_knn.providers.milvus.allow_partial_results", false)
                .put("external_knn.providers.milvus.ef", cfg.efSearch())
                .put("external_knn.providers.milvus.consistency_level", "Eventually")
                .put("external_knn.providers.milvus.id_from_primary_key", true);
        }

        if (cfg.tlsCaCert() != null) {
            String caPem = Files.readString(cfg.tlsCaCert(), StandardCharsets.UTF_8);
            MockSecureSettings secureSettings = new MockSecureSettings();
            if (cfg.enableVespa()) {
                secureSettings.setString("external_knn.providers.vespa.tls.ca_cert", caPem);
            }
            if (cfg.enableQdrant()) {
                secureSettings.setString("external_knn.providers.qdrant.tls.ca_cert", caPem);
            }
            if (cfg.enableMilvus()) {
                secureSettings.setString("external_knn.providers.milvus.tls.ca_cert", caPem);
            }
            builder.setSecureSettings(secureSettings);
        }

        Node node = new BenchmarkNode(builder.build(), configDir, List.of(Netty4Plugin.class, ExternalKnnPlugin.class));
        node.start();
        return node;
    }

    private static Dataset generateDataset(Config cfg) {
        Random rnd = new Random(cfg.seed());
        int dims = cfg.dims();
        int clusters = cfg.clusters();

        float[][] centroids = new float[clusters][dims];
        for (int c = 0; c < clusters; c++) {
            for (int d = 0; d < dims; d++) {
                centroids[c][d] = (float) rnd.nextGaussian();
            }
            normalizeInPlace(centroids[c]);
        }

        float[][] docVectors = new float[cfg.docs()][dims];
        String[] titles = new String[cfg.docs()];
        String[] categories = new String[cfg.docs()];
        boolean[] inStock = new boolean[cfg.docs()];
        double[] prices = new double[cfg.docs()];

        // Dimension-scaled Gaussian noise so intra-cluster cosine similarity stays realistic (~0.75-0.90)
        // regardless of vector dimension (128d, 384d, 768d, etc.).
        double noiseSigma = 0.75 / Math.sqrt(dims);
        for (int i = 0; i < cfg.docs(); i++) {
            float[] center = centroids[i % clusters];
            float[] vec = docVectors[i];
            for (int d = 0; d < dims; d++) {
                vec[d] = center[d] + (float) (rnd.nextGaussian() * noiseSigma);
            }
            normalizeInPlace(vec);

            categories[i] = "cat_" + (i % NUM_CATEGORIES);
            // Independent of category (i % 10): exact 50% true / 50% false within every category
            inStock[i] = ((i / NUM_CATEGORIES) % 2) == 0;
            // Uniform [10.0, 1000.0] rounded to 2 decimals so [100.0, 300.0] is ~20.2% (combined ~1.01% filter selectivity)
            prices[i] = Math.round((10.0 + rnd.nextDouble() * 990.0) * 100.0) / 100.0;
            String w1 = VOCAB[rnd.nextInt(VOCAB.length)];
            String w2 = VOCAB[rnd.nextInt(VOCAB.length)];
            String w3 = VOCAB[rnd.nextInt(VOCAB.length)];
            String w4 = VOCAB[rnd.nextInt(VOCAB.length)];
            titles[i] = w1 + " " + w2 + " " + w3 + " " + w4 + " item " + i;
        }

        float[][] queryVectors = new float[cfg.queryCount()][dims];
        String[] queryLexical = new String[cfg.queryCount()];
        String[] queryRescore = new String[cfg.queryCount()];
        for (int q = 0; q < cfg.queryCount(); q++) {
            float[] center = centroids[rnd.nextInt(clusters)];
            float[] vec = queryVectors[q];
            for (int d = 0; d < dims; d++) {
                vec[d] = center[d] + (float) (rnd.nextGaussian() * noiseSigma);
            }
            normalizeInPlace(vec);
            queryLexical[q] = QUERY_TERMS[q % QUERY_TERMS.length];
            queryRescore[q] = RESCORE_TERMS[q % RESCORE_TERMS.length];
        }

        return new Dataset(docVectors, titles, categories, inStock, prices, queryVectors, queryLexical, queryRescore);
    }

    private static void normalizeInPlace(float[] v) {
        double sumSq = 0.0;
        for (float f : v) {
            sumSq += (double) f * f;
        }
        float invNorm = sumSq > 0.0 ? (float) (1.0 / Math.sqrt(sumSq)) : 1.0f;
        for (int i = 0; i < v.length; i++) {
            v[i] *= invNorm;
        }
    }

    private record PopulateOutcome(IndexStats stats, int[] docEsShard) {}

    @SuppressForbidden(reason = "CLI benchmark tool prints indexing progress to stdout")
    private static PopulateOutcome buildAndPopulateIndices(
        HttpClient http,
        HttpClient vespaHttp,
        List<String> esUrls,
        Config cfg,
        Dataset data
    ) throws Exception {
        String esBaseUrl = esUrls.get(0);
        // Enforce strict 1-shard-per-node placement whenever ES node count matches shard count (e.g. 3 nodes / 3 shards)
        String perNodePlacement = esUrls.size() >= cfg.shards()
            ? ",\n                \"index.routing.allocation.total_shards_per_node\": 1"
            : "";

        double esKnnIndexSec = 0.0;
        double esKnnForceMergeSec = 0.0;
        long esKnnStoreBytes = 0L;
        if (cfg.enableEs()) {
            httpRequest(http, "DELETE", esBaseUrl + "/" + ES_KNN_INDEX, null, true);
            String esKnnMapping = String.format(Locale.ROOT, """
                {
                  "settings": {
                    "index.number_of_shards": %d,
                    "index.number_of_replicas": 0,
                    "index.refresh_interval": "-1",
                    "index.requests.cache.enable": false%s
                  },
                  "mappings": {
                    "properties": {
                      "title": { "type": "text" },
                      "category": { "type": "keyword" },
                      "in_stock": { "type": "boolean" },
                      "price": { "type": "double" },
                      "embedding": {
                        "type": "dense_vector",
                        "dims": %d,
                        "element_type": "float",
                        "index": true,
                        "similarity": "cosine",
                        "index_options": {
                          "type": "hnsw",
                          "m": %d,
                          "ef_construction": %d
                        }
                      }
                    }
                  }
                }
                """, cfg.shards(), perNodePlacement, cfg.dims(), cfg.hnswM(), cfg.efConstruction());
            httpRequest(http, "PUT", esBaseUrl + "/" + ES_KNN_INDEX, esKnnMapping, false);

            System.out.printf(
                Locale.ROOT,
                "Indexing %,d docs into [%s] (%d ES shards, native HNSW, forceMerge=%s)...%n",
                cfg.docs(),
                ES_KNN_INDEX,
                cfg.shards(),
                cfg.forceMerge()
            );
            long t0 = System.nanoTime();
            bulkIndexEs(http, esUrls, ES_KNN_INDEX, data, true);
            httpRequest(http, "POST", esBaseUrl + "/" + ES_KNN_INDEX + "/_refresh", "", false);
            esKnnIndexSec = nanosToSec(System.nanoTime() - t0);

            if (cfg.forceMerge()) {
                long tFm0 = System.nanoTime();
                httpRequest(http, "POST", esBaseUrl + "/" + ES_KNN_INDEX + "/_forcemerge?max_num_segments=1", "", false);
                esKnnForceMergeSec = nanosToSec(System.nanoTime() - tFm0);
            }
            // Restore production 1s refresh interval for live writes (Scenario 6)
            httpRequest(http, "PUT", esBaseUrl + "/" + ES_KNN_INDEX + "/_settings", "{\"index.refresh_interval\":\"1s\"}", false);
            esKnnStoreBytes = fetchStoreSizeBytes(http, esBaseUrl, ES_KNN_INDEX);
        }

        double esExtIndexSec = 0.0;
        double esExtForceMergeSec = 0.0;
        long esExtStoreBytes = 0L;
        if (cfg.anyExternal()) {
            httpRequest(http, "DELETE", esBaseUrl + "/" + EXT_KNN_INDEX, null, true);
            String esExtMapping = String.format(Locale.ROOT, """
                {
                  "settings": {
                    "index.external_knn.routing_id_field": "_id",
                    "index.number_of_shards": %d,
                    "index.number_of_replicas": 0,
                    "index.refresh_interval": "-1",
                    "index.requests.cache.enable": false%s
                  },
                  "mappings": {
                    "properties": {
                      "title": { "type": "text" },
                      "category": { "type": "keyword" },
                      "in_stock": { "type": "boolean" },
                      "price": { "type": "double" }
                    }
                  }
                }
                """, cfg.shards(), perNodePlacement);
            httpRequest(http, "PUT", esBaseUrl + "/" + EXT_KNN_INDEX, esExtMapping, false);

            System.out.printf(
                Locale.ROOT,
                "Indexing %,d docs into [%s] (%d ES shards, vector-less shared by external_knn, forceMerge=%s)...%n",
                cfg.docs(),
                EXT_KNN_INDEX,
                cfg.shards(),
                cfg.forceMerge()
            );
            long t1 = System.nanoTime();
            bulkIndexEs(http, esUrls, EXT_KNN_INDEX, data, false);
            httpRequest(http, "POST", esBaseUrl + "/" + EXT_KNN_INDEX + "/_refresh", "", false);
            esExtIndexSec = nanosToSec(System.nanoTime() - t1);

            if (cfg.forceMerge()) {
                long tFm1 = System.nanoTime();
                httpRequest(http, "POST", esBaseUrl + "/" + EXT_KNN_INDEX + "/_forcemerge?max_num_segments=1", "", false);
                esExtForceMergeSec = nanosToSec(System.nanoTime() - tFm1);
            }
            // Restore production 1s refresh interval for live writes (Scenario 6)
            httpRequest(http, "PUT", esBaseUrl + "/" + EXT_KNN_INDEX + "/_settings", "{\"index.refresh_interval\":\"1s\"}", false);
            esExtStoreBytes = fetchStoreSizeBytes(http, esBaseUrl, EXT_KNN_INDEX);
        }

        int[] docEsShard = cfg.anyExternal()
            ? computeDocEsShards(http, esBaseUrl, EXT_KNN_INDEX, cfg.docs(), cfg.shards())
            : null;

        double redisIndexSec = 0.0;
        long[] redisMem = new long[] { 0L, 0L };
        if (cfg.enableRedis()) {
            System.out.printf(
                Locale.ROOT,
                "Indexing %,d vectors into %d Redis shard(s) [%s] (FLOAT32 HNSW M=%d EF_CONSTRUCTION=%d EF_RUNTIME=%d, Murmur3 aligned=%s)...%n",
                cfg.docs(),
                cfg.redisNodes().size(),
                REDIS_FT_INDEX,
                cfg.hnswM(),
                cfg.efConstruction(),
                cfg.efSearch(),
                cfg.redisNodes().size() == cfg.shards()
            );
            long t2 = System.nanoTime();
            populateRedis(cfg, data, docEsShard);
            redisIndexSec = nanosToSec(System.nanoTime() - t2);
            redisMem = fetchRedisMemoryBytes(cfg.redisNodes());
        }

        double vespaDeploySec = 0.0;
        double vespaIndexSec = 0.0;
        long[] vespaMem = new long[] { 0L, 0L };
        if (cfg.enableVespa()) {
            boolean shardAligned = cfg.vespaShardAligned();
            if (cfg.vespaConfigUrl() != null) {
                System.out.printf(
                    Locale.ROOT,
                    "Deploying Vespa 8 application package [%s] (%d node(s), %dd FLOAT32 HNSW M=%d EF_CONSTRUCTION=%d, shardAligned=%s)...%n",
                    shardAligned ? VESPA_SCHEMA + "_0.." + (cfg.shards() - 1) : VESPA_SCHEMA,
                    cfg.vespaNodeHosts().size(),
                    cfg.dims(),
                    cfg.hnswM(),
                    cfg.efConstruction(),
                    shardAligned
                );
                long tDep = System.nanoTime();
                deployVespaApplication(http, cfg);
                vespaDeploySec = nanosToSec(System.nanoTime() - tDep);
                System.out.printf(Locale.ROOT, "Vespa application deployed and ready in %.2fs%n", vespaDeploySec);
            } else {
                waitForVespaContainersReady(http, cfg.vespaUrls(), shardAligned);
            }

            System.out.printf(
                Locale.ROOT,
                "Feeding %,d vectors into %d Vespa node(s) [%s] (HTTP/2 concurrency=%d, shardAligned=%s)...%n",
                cfg.docs(),
                cfg.vespaUrls().size(),
                shardAligned ? VESPA_SCHEMA + "_0.." + (cfg.shards() - 1) : VESPA_SCHEMA,
                cfg.vespaFeedConcurrency(),
                shardAligned
            );
            long tV = System.nanoTime();
            populateVespa(http, vespaHttp, cfg, data, docEsShard);
            vespaIndexSec = nanosToSec(System.nanoTime() - tV);
            vespaMem = fetchVespaMemoryBytes(http, cfg.vespaMetricsUrls());
        }

        double qdrantIndexSec = 0.0;
        long[] qdrantMem = new long[] { 0L, 0L };
        if (cfg.enableQdrant()) {
            System.out.printf(
                Locale.ROOT,
                "Indexing %,d vectors into %d Qdrant shard(s) [%s] (FLOAT32 Cosine HNSW M=%d ef_construct=%d hnsw_ef=%d, Murmur3 aligned=%s)...%n",
                cfg.docs(),
                cfg.qdrantUrls().size(),
                QDRANT_COLLECTION,
                cfg.hnswM(),
                cfg.efConstruction(),
                cfg.efSearch(),
                cfg.qdrantUrls().size() == cfg.shards()
            );
            long tQ = System.nanoTime();
            populateQdrant(http, cfg, data, docEsShard);
            qdrantIndexSec = nanosToSec(System.nanoTime() - tQ);
            qdrantMem = fetchQdrantMemoryBytes(http, cfg.qdrantUrls());
        }

        double milvusIndexSec = 0.0;
        long[] milvusMem = new long[] { 0L, 0L };
        if (cfg.enableMilvus()) {
            System.out.printf(
                Locale.ROOT,
                "Indexing %,d vectors into %d Milvus shard(s) [%s] (FLOAT32 COSINE HNSW M=%d efConstruction=%d ef=%d, Murmur3 aligned=%s)...%n",
                cfg.docs(),
                cfg.milvusUrls().size(),
                MILVUS_COLLECTION,
                cfg.hnswM(),
                cfg.efConstruction(),
                cfg.efSearch(),
                cfg.milvusUrls().size() == cfg.shards()
            );
            long tM = System.nanoTime();
            populateMilvus(http, cfg, data, docEsShard);
            milvusIndexSec = nanosToSec(System.nanoTime() - tM);
            milvusMem = fetchMilvusMemoryBytes(http, cfg.milvusMetricsUrls());
        }

        return new PopulateOutcome(
            new IndexStats(
                esKnnIndexSec,
                esKnnForceMergeSec,
                esKnnStoreBytes,
                esExtIndexSec,
                esExtForceMergeSec,
                esExtStoreBytes,
                redisIndexSec,
                redisMem[0],
                redisMem[1],
                vespaDeploySec,
                vespaIndexSec,
                vespaMem[0],
                vespaMem[1],
                qdrantIndexSec,
                qdrantMem[0],
                qdrantMem[1],
                milvusIndexSec,
                milvusMem[0],
                milvusMem[1]
            ),
            docEsShard
        );
    }

    @SuppressForbidden(reason = "CLI benchmark tool prints 10-shard indexing progress to stdout")
    private static void populateHeavyHybrid10ShardIndices(HttpClient http, List<String> esUrls, Config cfg, Dataset data) throws Exception {
        String esBaseUrl = esUrls.get(0);
        if (cfg.enableEs()) {
            httpRequest(http, "DELETE", esBaseUrl + "/" + ES_KNN_10S_INDEX, null, true);
            String es10sMapping = String.format(Locale.ROOT, """
                {
                  "settings": {
                    "index.number_of_shards": %d,
                    "index.number_of_replicas": 0,
                    "index.refresh_interval": "-1",
                    "index.requests.cache.enable": false
                  },
                  "mappings": {
                    "properties": {
                      "title": { "type": "text" },
                      "category": { "type": "keyword" },
                      "in_stock": { "type": "boolean" },
                      "price": { "type": "double" },
                      "embedding": {
                        "type": "dense_vector",
                        "dims": %d,
                        "element_type": "float",
                        "index": true,
                        "similarity": "cosine",
                        "index_options": {
                          "type": "hnsw",
                          "m": %d,
                          "ef_construction": %d
                        }
                      }
                    }
                  }
                }
                """, HEAVY_HYBRID_SHARDS, cfg.dims(), cfg.hnswM(), cfg.efConstruction());
            httpRequest(http, "PUT", esBaseUrl + "/" + ES_KNN_10S_INDEX, es10sMapping, false);
            System.out.printf(
                Locale.ROOT,
                "%nIndexing %,d docs into Scenario 7 [%s] (%d ES shards, native HNSW, forceMerge=%s)...%n",
                cfg.docs(),
                ES_KNN_10S_INDEX,
                HEAVY_HYBRID_SHARDS,
                cfg.forceMerge()
            );
            long t0 = System.nanoTime();
            bulkIndexEs(http, esUrls, ES_KNN_10S_INDEX, data, true);
            httpRequest(http, "POST", esBaseUrl + "/" + ES_KNN_10S_INDEX + "/_refresh", "", false);
            if (cfg.forceMerge()) {
                httpRequest(http, "POST", esBaseUrl + "/" + ES_KNN_10S_INDEX + "/_forcemerge?max_num_segments=1", "", false);
            }
            System.out.printf(
                Locale.ROOT,
                "Indexed Scenario 7 [%s] in %.2fs%n",
                ES_KNN_10S_INDEX,
                nanosToSec(System.nanoTime() - t0)
            );
        }

        if (cfg.anyExternal()) {
            httpRequest(http, "DELETE", esBaseUrl + "/" + EXT_KNN_10S_INDEX, null, true);
            String ext10sMapping = String.format(Locale.ROOT, """
                {
                  "settings": {
                    "index.external_knn.routing_id_field": "_id",
                    "index.number_of_shards": %d,
                    "index.number_of_replicas": 0,
                    "index.refresh_interval": "-1",
                    "index.requests.cache.enable": false
                  },
                  "mappings": {
                    "properties": {
                      "title": { "type": "text" },
                      "category": { "type": "keyword" },
                      "in_stock": { "type": "boolean" },
                      "price": { "type": "double" }
                    }
                  }
                }
                """, HEAVY_HYBRID_SHARDS);
            httpRequest(http, "PUT", esBaseUrl + "/" + EXT_KNN_10S_INDEX, ext10sMapping, false);
            System.out.printf(
                Locale.ROOT,
                "%nIndexing %,d docs into Scenario 7 [%s] (%d ES shards, vector-less, forceMerge=%s)...%n",
                cfg.docs(),
                EXT_KNN_10S_INDEX,
                HEAVY_HYBRID_SHARDS,
                cfg.forceMerge()
            );
            long t1 = System.nanoTime();
            bulkIndexEs(http, esUrls, EXT_KNN_10S_INDEX, data, false);
            httpRequest(http, "POST", esBaseUrl + "/" + EXT_KNN_10S_INDEX + "/_refresh", "", false);
            if (cfg.forceMerge()) {
                httpRequest(http, "POST", esBaseUrl + "/" + EXT_KNN_10S_INDEX + "/_forcemerge?max_num_segments=1", "", false);
            }
            System.out.printf(
                Locale.ROOT,
                "Indexed Scenario 7 [%s] in %.2fs%n",
                EXT_KNN_10S_INDEX,
                nanosToSec(System.nanoTime() - t1)
            );
        }
    }

    private static boolean indexExists(HttpClient http, String esBaseUrl, String indexName) {
        try {
            HttpResponse<Void> resp = http.send(
                HttpRequest.newBuilder(URI.create(esBaseUrl + "/" + indexName))
                    .timeout(Duration.ofSeconds(10))
                    .method("HEAD", HttpRequest.BodyPublishers.noBody())
                    .build(),
                HttpResponse.BodyHandlers.discarding()
            );
            return resp.statusCode() == 200;
        } catch (Exception ignored) {
            return false;
        }
    }

    private static void cleanupHeavyHybrid10ShardIndices(HttpClient http, String esBaseUrl, Config cfg) throws Exception {
        if (cfg.enableEs()) {
            httpRequest(http, "DELETE", esBaseUrl + "/" + ES_KNN_10S_INDEX, null, true);
        }
        if (cfg.anyExternal()) {
            httpRequest(http, "DELETE", esBaseUrl + "/" + EXT_KNN_10S_INDEX, null, true);
        }
    }

    private static int[] computeDocEsShards(HttpClient http, String esBaseUrl, String indexName, int docs, int numShards)
        throws Exception {
        int routingNumShards = fetchRoutingNumShards(http, esBaseUrl, indexName);
        IndexMetadata meta = IndexMetadata.builder(indexName)
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numShards)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "bench-" + indexName)
            )
            .setRoutingNumShards(routingNumShards)
            .build();
        int[] shards = new int[docs];
        for (int i = 0; i < docs; i++) {
            shards[i] = ShardPartitioner.computeShardId(meta, Integer.toString(i));
        }
        // Verify local Murmur3 routing matches live Elasticsearch _search_shards for sample doc IDs
        int verifyCount = Math.min(10, docs);
        for (int i = 0; i < verifyCount; i++) {
            int liveShard = fetchLiveShardForRouting(http, esBaseUrl, indexName, Integer.toString(i));
            if (liveShard != shards[i]) {
                throw new IllegalStateException(
                    "Shard routing mismatch for _id="
                        + i
                        + ": computed shard="
                        + shards[i]
                        + " (routingNumShards="
                        + routingNumShards
                        + ") vs live ES shard="
                        + liveShard
                );
            }
        }
        return shards;
    }

    @SuppressWarnings("unchecked")
    private static int fetchRoutingNumShards(HttpClient http, String esBaseUrl, String indexName) throws Exception {
        String json = httpRequest(http, "GET", esBaseUrl + "/_cluster/state/metadata/" + indexName, null, false);
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            Map<String, Object> root = parser.map();
            Map<String, Object> metadata = (Map<String, Object>) root.get("metadata");
            if (metadata != null) {
                Map<String, Object> indices = (Map<String, Object>) metadata.get("indices");
                if (indices != null) {
                    Map<String, Object> idx = (Map<String, Object>) indices.get(indexName);
                    if (idx != null && idx.get("routing_num_shards") != null) {
                        return ((Number) idx.get("routing_num_shards")).intValue();
                    }
                }
            }
        }
        throw new IllegalStateException("Could not resolve routing_num_shards from /_cluster/state/metadata/" + indexName);
    }

    @SuppressWarnings("unchecked")
    private static int fetchLiveShardForRouting(HttpClient http, String esBaseUrl, String indexName, String routing) throws Exception {
        String json = httpRequest(http, "GET", esBaseUrl + "/" + indexName + "/_search_shards?routing=" + routing, null, false);
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            Map<String, Object> root = parser.map();
            List<List<Map<String, Object>>> shards = (List<List<Map<String, Object>>>) root.get("shards");
            if (shards != null && shards.isEmpty() == false && shards.get(0).isEmpty() == false) {
                return ((Number) shards.get(0).get(0).get("shard")).intValue();
            }
        }
        throw new IllegalStateException("Could not resolve live shard from /_search_shards?routing=" + routing);
    }

    static byte[] buildVespaApplicationPackageZip(int dims, int hnswM, int efConstruction, List<String> nodeHosts) throws IOException {
        return buildVespaApplicationPackageZip(dims, hnswM, efConstruction, nodeHosts, false, null, null);
    }

    static byte[] buildVespaApplicationPackageZip(
        int dims,
        int hnswM,
        int efConstruction,
        List<String> nodeHosts,
        boolean shardAligned
    ) throws IOException {
        return buildVespaApplicationPackageZip(dims, hnswM, efConstruction, nodeHosts, shardAligned, null, null);
    }

    static byte[] buildVespaApplicationPackageZip(
        int dims,
        int hnswM,
        int efConstruction,
        List<String> nodeHosts,
        boolean shardAligned,
        String tlsCertPath,
        String tlsKeyPath
    ) throws IOException {
        if (nodeHosts == null || nodeHosts.isEmpty()) {
            throw new IllegalArgumentException("nodeHosts must not be empty");
        }
        StringBuilder hostsXml = new StringBuilder();
        hostsXml.append("<?xml version=\"1.0\" encoding=\"utf-8\" ?>\n<hosts>\n");
        for (int i = 0; i < nodeHosts.size(); i++) {
            hostsXml.append("  <host name=\"")
                .append(nodeHosts.get(i))
                .append("\"><alias>node")
                .append(i + 1)
                .append("</alias></host>\n");
        }
        hostsXml.append("</hosts>\n");

        StringBuilder containerNodesXml = new StringBuilder();
        for (int i = 0; i < nodeHosts.size(); i++) {
            containerNodesXml.append("      <node hostalias=\"node").append(i + 1).append("\" />\n");
        }

        StringBuilder contentBlocksXml = new StringBuilder();
        if (shardAligned) {
            for (int s = 0; s < nodeHosts.size(); s++) {
                contentBlocksXml.append(
                    String.format(
                        Locale.ROOT,
                        """
                          <content id="shard_%d" version="1.0">
                            <redundancy>1</redundancy>
                            <documents>
                              <document type="%s_%d" mode="index" />
                            </documents>
                            <nodes>
                              <node hostalias="node%d" distribution-key="0" />
                            </nodes>
                            <engine>
                              <proton>
                                <tuning>
                                  <searchnode>
                                    <requestthreads>
                                      <persearch>1</persearch>
                                    </requestthreads>
                                  </searchnode>
                                </tuning>
                              </proton>
                            </engine>
                            <tuning>
                              <resource-limits>
                                <disk>0.95</disk>
                                <memory>0.88</memory>
                              </resource-limits>
                            </tuning>
                          </content>
                        """,
                        s,
                        VESPA_SCHEMA,
                        s,
                        s + 1
                    )
                );
            }
        } else {
            StringBuilder contentNodesXml = new StringBuilder();
            for (int i = 0; i < nodeHosts.size(); i++) {
                contentNodesXml.append("      <node hostalias=\"node")
                    .append(i + 1)
                    .append("\" distribution-key=\"")
                    .append(i)
                    .append("\" />\n");
            }
            contentBlocksXml.append(
                String.format(
                    Locale.ROOT,
                    """
                      <content id="%s" version="1.0">
                        <redundancy>1</redundancy>
                        <documents>
                          <document type="%s" mode="index" />
                        </documents>
                        <nodes>
                    %s    </nodes>
                        <engine>
                          <proton>
                            <tuning>
                              <searchnode>
                                <requestthreads>
                                  <persearch>1</persearch>
                                </requestthreads>
                              </searchnode>
                            </tuning>
                          </proton>
                        </engine>
                        <tuning>
                          <resource-limits>
                            <disk>0.95</disk>
                            <memory>0.88</memory>
                          </resource-limits>
                        </tuning>
                      </content>
                    """,
                    VESPA_CONTENT_CLUSTER,
                    VESPA_SCHEMA,
                    contentNodesXml
                )
            );
        }

        String httpBlockXml = "";
        if (tlsCertPath != null && tlsCertPath.isBlank() == false && tlsKeyPath != null && tlsKeyPath.isBlank() == false) {
            httpBlockXml = String.format(
                Locale.ROOT,
                """
                    <http>
                      <server id="default" port="8080" />
                      <server id="tls" port="8443">
                        <ssl>
                          <private-key-file>%s</private-key-file>
                          <certificate-file>%s</certificate-file>
                          <client-authentication>disabled</client-authentication>
                        </ssl>
                      </server>
                    </http>
                """,
                tlsKeyPath,
                tlsCertPath
            );
        }

        String servicesXml = String.format(
            Locale.ROOT,
            """
            <?xml version="1.0" encoding="utf-8" ?>
            <services version="1.0">
              <admin version="2.0">
                <configservers>
                  <configserver hostalias="node1" />
                </configservers>
                <cluster-controllers>
                  <cluster-controller hostalias="node1" />
                </cluster-controllers>
                <slobroks>
                  <slobrok hostalias="node1" />
                </slobroks>
                <adminserver hostalias="node1" />
              </admin>
              <container id="default" version="1.0">
            %s    <document-api />
                <search />
                <nodes>
                  <jvm options="-Xms768m -Xmx768m" />
            %s    </nodes>
              </container>
            %s</services>
            """,
            httpBlockXml,
            containerNodesXml,
            contentBlocksXml
        );

        String queryProfileXml = """
            <query-profile id="default">
              <field name="maxHits">10000</field>
            </query-profile>
            """;

        ByteArrayOutputStream baos = new ByteArrayOutputStream(4096);
        try (ZipOutputStream zos = new ZipOutputStream(baos, StandardCharsets.UTF_8)) {
            writeZipEntry(zos, "hosts.xml", hostsXml.toString());
            writeZipEntry(zos, "services.xml", servicesXml);
            if (shardAligned) {
                for (int s = 0; s < nodeHosts.size(); s++) {
                    String schemaName = VESPA_SCHEMA + "_" + s;
                    writeZipEntry(zos, "schemas/" + schemaName + ".sd", buildVespaSchemaSd(schemaName, dims, hnswM, efConstruction));
                }
            } else {
                writeZipEntry(zos, "schemas/" + VESPA_SCHEMA + ".sd", buildVespaSchemaSd(VESPA_SCHEMA, dims, hnswM, efConstruction));
            }
            writeZipEntry(zos, "search/query-profiles/default.xml", queryProfileXml);
        }
        return baos.toByteArray();
    }

    private static String buildVespaSchemaSd(String schemaName, int dims, int hnswM, int efConstruction) {
        return String.format(
            Locale.ROOT,
            """
            schema %s {
                document %s {
                    field ext_id type long {
                        indexing: summary | attribute
                    }
                    field category type string {
                        indexing: attribute
                        attribute: fast-search
                    }
                    field in_stock type bool {
                        indexing: attribute
                        attribute: fast-search
                    }
                    field price type double {
                        indexing: attribute
                        attribute: fast-search
                    }
                    field embedding type tensor<float>(x[%d]) {
                        indexing: attribute | index
                        attribute {
                            distance-metric: angular
                        }
                        index {
                            hnsw {
                                max-links-per-node: %d
                                neighbors-to-explore-at-insert: %d
                            }
                        }
                    }
                }
                document-summary %s {
                    summary documentid {}
                    omit-summary-features
                }
                rank-profile %s {
                    inputs {
                        query(%s) tensor<float>(x[%d])
                    }
                    first-phase {
                        expression: (1.0 + cos(distance(field, embedding))) / 2.0
                    }
                    match-features {
                        attribute(ext_id)
                    }
                }
            }
            """,
            schemaName,
            schemaName,
            dims,
            hnswM,
            efConstruction,
            VESPA_SUMMARY,
            VESPA_RANK_PROFILE,
            VESPA_QUERY_TENSOR,
            dims
        );
    }

    private static void writeZipEntry(ZipOutputStream zos, String name, String content) throws IOException {
        zos.putNextEntry(new ZipEntry(name));
        zos.write(content.getBytes(StandardCharsets.UTF_8));
        zos.closeEntry();
    }

    private static void deployVespaApplication(HttpClient http, Config cfg) throws Exception {
        waitForHttp200(http, cfg.vespaConfigUrl() + "/state/v1/health", 90);
        boolean shardAligned = cfg.vespaShardAligned();
        byte[] zipBytes = buildVespaApplicationPackageZip(
            cfg.dims(),
            cfg.hnswM(),
            cfg.efConstruction(),
            cfg.vespaNodeHosts(),
            shardAligned,
            cfg.vespaTlsCert(),
            cfg.vespaTlsKey()
        );
        HttpRequest req = HttpRequest.newBuilder(
            URI.create(cfg.vespaConfigUrl() + "/application/v2/tenant/default/prepareandactivate")
        )
            .timeout(Duration.ofSeconds(120))
            .header("Content-Type", "application/zip")
            .POST(HttpRequest.BodyPublishers.ofByteArray(zipBytes))
            .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException(
                "Vespa prepareandactivate failed (" + resp.statusCode() + "): " + resp.body()
            );
        }
        waitForVespaContainersReady(http, cfg.vespaUrls(), shardAligned);
    }

    private static void waitForHttp200(HttpClient http, String url, int maxWaitSec) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(maxWaitSec);
        Throwable lastErr = null;
        while (System.nanoTime() < deadline) {
            try {
                HttpRequest req = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(3)).GET().build();
                HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                if (resp.statusCode() == 200) {
                    return;
                }
                lastErr = new IllegalStateException("HTTP " + resp.statusCode() + ": " + resp.body());
            } catch (Exception ex) {
                lastErr = ex;
            }
            Thread.sleep(1000L);
        }
        throw new IllegalStateException("Timed out waiting for HTTP 200 from " + url, lastErr);
    }

    private static void waitForVespaContainersReady(HttpClient http, List<String> vespaUrls, boolean shardAligned) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(240);
        for (String baseUrl : vespaUrls) {
            boolean up = false;
            Throwable lastErr = null;
            while (System.nanoTime() < deadline) {
                try {
                    HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/state/v1/health"))
                        .timeout(Duration.ofSeconds(3))
                        .GET()
                        .build();
                    HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                    if (resp.statusCode() == 200 && resp.body().replace(" ", "").contains("\"code\":\"up\"")) {
                        up = true;
                        break;
                    }
                    lastErr = new IllegalStateException("Health HTTP " + resp.statusCode() + ": " + resp.body());
                } catch (Exception ex) {
                    lastErr = ex;
                }
                Thread.sleep(1000L);
            }
            if (up == false) {
                throw new IllegalStateException("Timed out waiting for Vespa container [" + baseUrl + "] health=up", lastErr);
            }
        }

        // Verify search/content readiness with a lightweight count query across all content nodes
        String fromClause = shardAligned ? "sources *" : VESPA_SCHEMA;
        String probeBody = "{\"yql\":\"select documentid from " + fromClause + " where true\",\"hits\":0,\"timeout\":\"5000ms\"}";
        Throwable lastErr = null;
        while (System.nanoTime() < deadline) {
            try {
                HttpRequest req = HttpRequest.newBuilder(URI.create(vespaUrls.get(0) + "/search/"))
                    .timeout(Duration.ofSeconds(5))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(probeBody, StandardCharsets.UTF_8))
                    .build();
                HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                if (resp.statusCode() == 200 && resp.body().contains("\"full\":true")) {
                    return;
                }
                lastErr = new IllegalStateException("Probe HTTP " + resp.statusCode() + ": " + resp.body());
            } catch (Exception ex) {
                lastErr = ex;
            }
            Thread.sleep(1000L);
        }
        throw new IllegalStateException("Timed out waiting for Vespa content cluster full search coverage", lastErr);
    }

    private static void clearVespaDocuments(HttpClient http, String vespaBaseUrl, String schemaName, String clusterName) throws Exception {
        String continuation = null;
        while (true) {
            StringBuilder url = new StringBuilder(vespaBaseUrl)
                .append("/document/v1/")
                .append(VESPA_NAMESPACE)
                .append('/')
                .append(schemaName)
                .append("/docid?selection=true&cluster=")
                .append(clusterName);
            if (continuation != null && continuation.isEmpty() == false) {
                url.append("&continuation=").append(URLEncoder.encode(continuation, StandardCharsets.UTF_8));
            }
            HttpRequest req = HttpRequest.newBuilder(URI.create(url.toString()))
                .timeout(Duration.ofMinutes(2))
                .DELETE()
                .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (resp.statusCode() == 404) {
                return;
            }
            if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                throw new IllegalStateException("Vespa bulk delete failed (" + resp.statusCode() + "): " + resp.body());
            }
            try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, resp.body())) {
                Map<String, Object> root = parser.map();
                Object contObj = root.get("continuation");
                if (contObj == null || contObj.toString().isBlank()) {
                    return;
                }
                continuation = contObj.toString();
            }
        }
    }

    private static void populateVespa(HttpClient http, HttpClient vespaHttp, Config cfg, Dataset data, int[] docEsShard) throws Exception {
        List<String> vespaUrls = cfg.vespaUrls();
        boolean shardAligned = cfg.vespaShardAligned() && docEsShard != null;
        // Clear any pre-existing documents cleanly (important for --external-cluster re-runs)
        if (shardAligned) {
            for (int s = 0; s < cfg.shards(); s++) {
                clearVespaDocuments(http, vespaUrls.get(s % vespaUrls.size()), VESPA_SCHEMA + "_" + s, "shard_" + s);
            }
        } else {
            clearVespaDocuments(http, vespaUrls.get(0), VESPA_SCHEMA, VESPA_CONTENT_CLUSTER);
        }

        int totalDocs = data.docVectors().length;
        int concurrency = cfg.vespaFeedConcurrency();
        Semaphore permits = new Semaphore(concurrency);
        CountDownLatch remaining = new CountDownLatch(totalDocs);
        AtomicReference<Throwable> firstError = new AtomicReference<>();

        List<CompletableFuture<Void>> pending = new ArrayList<>(Math.min(totalDocs, 1024));
        try {
            for (int i = 0; i < totalDocs; i++) {
                Throwable err = firstError.get();
                if (err != null) {
                    throw new IllegalStateException("Vespa feeding aborted due to earlier failure", err);
                }
                permits.acquire();
                final int docId = i;
                final String baseUrl;
                final String schemaName;
                if (shardAligned) {
                    int shard = docEsShard[docId];
                    baseUrl = vespaUrls.get(shard % vespaUrls.size());
                    schemaName = VESPA_SCHEMA + "_" + shard;
                } else {
                    baseUrl = vespaUrls.get(docId % vespaUrls.size());
                    schemaName = VESPA_SCHEMA;
                }
                String docUrl = baseUrl + "/document/v1/" + VESPA_NAMESPACE + "/" + schemaName + "/docid/" + docId;
                String payload = buildVespaFeedDocJson(
                    docId,
                    data.categories()[docId],
                    data.inStock()[docId],
                    data.prices()[docId],
                    data.docVectors()[docId]
                );

                CompletableFuture<Void> fut = sendVespaFeedWithRetry(vespaHttp, docUrl, payload, 0);
                pending.add(fut);
                fut.whenComplete((ok, ex) -> {
                    if (ex != null) {
                        firstError.compareAndSet(null, ex);
                    }
                    permits.release();
                    remaining.countDown();
                });
                if (pending.size() >= concurrency * 4) {
                    pending.removeIf(CompletableFuture::isDone);
                }
            }
            remaining.await();
        } finally {
            if (firstError.get() != null) {
                for (CompletableFuture<Void> f : pending) {
                    f.cancel(true);
                }
            }
        }
        Throwable err = firstError.get();
        if (err != null) {
            throw new IllegalStateException("Vespa feeding failed", err);
        }

        // Verify all documents are visible and searchable across all Vespa content nodes
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        String fromClause = shardAligned ? "sources *" : VESPA_SCHEMA;
        String countQuery = "{\"yql\":\"select documentid from " + fromClause + " where true\",\"hits\":0,\"timeout\":\"5000ms\"}";
        long lastCount = -1L;
        while (System.nanoTime() < deadline) {
            String resp = httpRequest(http, "POST", vespaUrls.get(0) + "/search/", countQuery, false);
            lastCount = parseVespaTotalCount(resp);
            if (lastCount == totalDocs) {
                return;
            }
            Thread.sleep(200L);
        }
        throw new IllegalStateException(
            "Vespa document count mismatch after feeding: expected [" + totalDocs + "], got [" + lastCount + "]"
        );
    }

    private static CompletableFuture<Void> sendVespaFeedWithRetry(HttpClient vespaHttp, String url, String payload, int attempt) {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
            .timeout(Duration.ofSeconds(30))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8))
            .build();
        return vespaHttp.sendAsync(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)).handle((resp, ex) -> {
            if (ex != null) {
                if (attempt < 5) {
                    return retryFeedAfterBackoff(vespaHttp, url, payload, attempt);
                }
                return CompletableFuture.<Void>failedFuture(new IOException("Vespa feed failed for " + url, ex));
            }
            int code = resp.statusCode();
            if (code >= 200 && code < 300) {
                return CompletableFuture.<Void>completedFuture(null);
            }
            if ((code == 429 || code == 503 || code == 504) && attempt < 5) {
                return retryFeedAfterBackoff(vespaHttp, url, payload, attempt);
            }
            return CompletableFuture.<Void>failedFuture(
                new IllegalStateException("Vespa feed returned HTTP " + code + " for " + url + ": " + resp.body())
            );
        }).thenCompose(f -> f);
    }

    private static CompletableFuture<Void> retryFeedAfterBackoff(HttpClient vespaHttp, String url, String payload, int attempt) {
        long delayMs = 50L << Math.min(attempt, 4);
        return CompletableFuture.runAsync(() -> {}, CompletableFuture.delayedExecutor(delayMs, TimeUnit.MILLISECONDS))
            .thenCompose(ignored -> sendVespaFeedWithRetry(vespaHttp, url, payload, attempt + 1));
    }

    private static String buildVespaFeedDocJson(int docId, String category, boolean inStock, double price, float[] vec) {
        StringBuilder sb = new StringBuilder(160 + vec.length * 8);
        sb.append("{\"fields\":{\"ext_id\":")
            .append(docId)
            .append(",\"category\":\"")
            .append(category)
            .append("\",\"in_stock\":")
            .append(inStock)
            .append(",\"price\":")
            .append(price)
            .append(",\"embedding\":{\"values\":\"")
            .append(VespaVectorEncoding.encodeHex(vec))
            .append("\"}}}");
        return sb.toString();
    }

    private static long parseVespaTotalCount(String json) throws IOException {
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            Map<String, Object> root = parser.map();
            @SuppressWarnings("unchecked")
            Map<String, Object> r = (Map<String, Object>) root.get("root");
            if (r == null) {
                return -1L;
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> fields = (Map<String, Object>) r.get("fields");
            if (fields == null || fields.get("totalCount") == null) {
                return -1L;
            }
            return ((Number) fields.get("totalCount")).longValue();
        }
    }

    private static long[] fetchVespaMemoryBytes(HttpClient http, List<String> metricsUrls) {
        if (metricsUrls == null || metricsUrls.isEmpty()) {
            return new long[] { 0L, 0L };
        }
        long totalUsed = 0L;
        long totalAllocated = 0L;
        for (String baseUrl : metricsUrls) {
            try {
                HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/metrics/v2/values?consumer=Vespa"))
                    .timeout(Duration.ofSeconds(5))
                    .GET()
                    .build();
                HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                if (resp.statusCode() != 200) {
                    HttpRequest fallback = HttpRequest.newBuilder(URI.create(baseUrl + "/metrics/v2/values"))
                        .timeout(Duration.ofSeconds(5))
                        .GET()
                        .build();
                    resp = http.send(fallback, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                }
                if (resp.statusCode() != 200) {
                    continue;
                }
                long[] nodeMem = parseVespaNodeProtonMemoryBytes(resp.body());
                totalUsed += nodeMem[0];
                totalAllocated += nodeMem[1];
            } catch (Exception ignored) {
                // Best-effort metrics collection for external clusters where 19092 may not be exposed
            }
        }
        return new long[] { totalUsed, totalAllocated };
    }

    @SuppressWarnings("unchecked")
    static long[] parseVespaNodeProtonMemoryBytes(String metricsJson) throws IOException {
        long used = 0L;
        long allocated = 0L;
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, metricsJson)) {
            Map<String, Object> root = parser.map();
            List<Map<String, Object>> nodes = (List<Map<String, Object>>) root.get("nodes");
            if (nodes == null) {
                return new long[] { 0L, 0L };
            }
            for (Map<String, Object> node : nodes) {
                List<Map<String, Object>> services = (List<Map<String, Object>>) node.get("services");
                if (services == null) {
                    continue;
                }
                for (Map<String, Object> svc : services) {
                    String name = String.valueOf(svc.get("name"));
                    if (name.contains("searchnode") == false) {
                        continue;
                    }
                    List<Map<String, Object>> metrics = (List<Map<String, Object>>) svc.get("metrics");
                    if (metrics == null) {
                        continue;
                    }
                    long docDbUsed = 0L;
                    long docDbAlloc = 0L;
                    long attrUsed = 0L;
                    long attrAlloc = 0L;
                    for (Map<String, Object> m : metrics) {
                        Map<String, Object> values = (Map<String, Object>) m.get("values");
                        if (values == null) {
                            continue;
                        }
                        for (Map.Entry<String, Object> e : values.entrySet()) {
                            if (!(e.getValue() instanceof Number num)) {
                                continue;
                            }
                            String k = e.getKey();
                            if (matchesMetric(k, "content.proton.documentdb.memory_usage.used_bytes")) {
                                docDbUsed = Math.max(docDbUsed, num.longValue());
                            } else if (matchesMetric(k, "content.proton.documentdb.memory_usage.allocated_bytes")) {
                                docDbAlloc = Math.max(docDbAlloc, num.longValue());
                            } else if (matchesMetric(k, "content.proton.documentdb.ready.attribute.memory_usage.used_bytes")) {
                                attrUsed = Math.max(attrUsed, num.longValue());
                            } else if (matchesMetric(k, "content.proton.documentdb.ready.attribute.memory_usage.allocated_bytes")) {
                                attrAlloc = Math.max(attrAlloc, num.longValue());
                            }
                        }
                    }
                    used += docDbUsed > 0L ? docDbUsed : attrUsed;
                    allocated += docDbAlloc > 0L ? docDbAlloc : attrAlloc;
                }
            }
        }
        return new long[] { used, allocated };
    }

    private static boolean matchesMetric(String key, String baseName) {
        return baseName.equals(key)
            || (baseName + ".last").equals(key)
            || (baseName + ".max").equals(key)
            || (baseName + ".average").equals(key);
    }

    private static void verifyQdrantReady(HttpClient http, List<String> qdrantUrls) throws Exception {
        for (String baseUrl : qdrantUrls) {
            try {
                waitForHttp200(http, baseUrl + "/readyz", 30);
            } catch (Exception e) {
                throw new IllegalStateException(
                    "Cannot reach Qdrant at "
                        + baseUrl
                        + ". Start the stack via ./benchmark/run-benchmark.sh or docker compose --profile qdrant -f benchmark/docker-compose.yml up -d.",
                    e
                );
            }
        }
    }

    private static void populateQdrant(HttpClient http, Config cfg, Dataset data, int[] docEsShard) throws Exception {
        List<String> urls = cfg.qdrantUrls();
        int numNodes = urls.size();
        int capPerNode = Math.max(100, (cfg.docs() + numNodes - 1) / numNodes);
        List<List<Integer>> docsPerNode = new ArrayList<>(numNodes);
        for (int n = 0; n < numNodes; n++) {
            docsPerNode.add(new ArrayList<>(capPerNode));
        }
        int totalDocs = data.docVectors().length;
        for (int i = 0; i < totalDocs; i++) {
            int nodeIdx = (docEsShard != null && numNodes == cfg.shards()) ? docEsShard[i] : (i % numNodes);
            docsPerNode.get(nodeIdx).add(i);
        }

        ExecutorService loaderPool = Executors.newFixedThreadPool(numNodes);
        try {
            List<Callable<Void>> tasks = new ArrayList<>(numNodes);
            for (int n = 0; n < numNodes; n++) {
                final String baseUrl = urls.get(n);
                final List<Integer> docIds = docsPerNode.get(n);
                tasks.add(() -> {
                    populateSingleQdrantNode(http, baseUrl, cfg, docIds, data);
                    return null;
                });
            }
            for (Future<Void> f : loaderPool.invokeAll(tasks)) {
                f.get();
            }
        } finally {
            loaderPool.shutdown();
            if (loaderPool.awaitTermination(10, TimeUnit.SECONDS) == false) {
                loaderPool.shutdownNow();
            }
        }
    }

    private static void populateSingleQdrantNode(HttpClient http, String baseUrl, Config cfg, List<Integer> docIds, Dataset data)
        throws Exception {
        String colUrl = baseUrl + "/collections/" + QDRANT_COLLECTION;
        httpRequest(http, "DELETE", colUrl, null, true);

        long approxPerShardBytes = (long) docIds.size() * cfg.dims() * Float.BYTES;
        int indexingThresholdKb = approxPerShardBytes < 200_000L ? 1 : 100;
        String createBody = String.format(
            Locale.ROOT,
            """
            {
              "vectors": {
                "embedding": {
                  "size": %d,
                  "distance": "Cosine",
                  "on_disk": false
                }
              },
              "hnsw_config": {
                "m": %d,
                "ef_construct": %d,
                "full_scan_threshold": 100,
                "on_disk": false
              },
              "optimizers_config": {
                "default_segment_number": %d,
                "indexing_threshold": %d
              },
              "on_disk_payload": false
            }
            """,
            cfg.dims(),
            cfg.hnswM(),
            cfg.efConstruction(),
            cfg.forceMerge() ? 1 : 0,
            indexingThresholdKb
        );
        httpRequest(http, "PUT", colUrl, createBody, false);

        // Create payload indexes on category, in_stock, and price for apples-to-apples multi-predicate filtered HNSW
        httpRequest(
            http,
            "PUT",
            colUrl + "/index?wait=true",
            "{\"field_name\":\"category\",\"field_schema\":\"keyword\"}",
            false
        );
        httpRequest(
            http,
            "PUT",
            colUrl + "/index?wait=true",
            "{\"field_name\":\"in_stock\",\"field_schema\":\"bool\"}",
            false
        );
        httpRequest(
            http,
            "PUT",
            colUrl + "/index?wait=true",
            "{\"field_name\":\"price\",\"field_schema\":\"float\"}",
            false
        );

        StringBuilder sb = new StringBuilder(QDRANT_UPSERT_BATCH * 8192);
        int count = docIds.size();
        for (int idx = 0; idx < count; idx++) {
            int docId = docIds.get(idx);
            if (idx % QDRANT_UPSERT_BATCH == 0) {
                sb.setLength(0);
                sb.append("{\"points\":[");
            } else {
                sb.append(',');
            }
            sb.append("{\"id\":").append(docId).append(",\"vector\":{\"embedding\":");
            appendFloatArrayJson(sb, data.docVectors()[docId]);
            sb.append("},\"payload\":{\"ext_id\":")
                .append(docId)
                .append(",\"category\":\"")
                .append(data.categories()[docId])
                .append("\",\"in_stock\":")
                .append(data.inStock()[docId])
                .append(",\"price\":")
                .append(data.prices()[docId])
                .append("}}");

            if ((idx + 1) % QDRANT_UPSERT_BATCH == 0 || idx == count - 1) {
                sb.append("]}");
                httpRequest(http, "PUT", colUrl + "/points?wait=true", sb.toString(), false);
            }
        }

        waitForQdrantCollectionGreen(http, colUrl, count);
    }

    @SuppressWarnings("unchecked")
    private static void waitForQdrantCollectionGreen(HttpClient http, String colUrl, int expectedPoints) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(600);
        String lastBody = "";
        while (System.nanoTime() < deadline) {
            lastBody = httpRequest(http, "GET", colUrl, null, false);
            try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, lastBody)) {
                Map<String, Object> root = parser.map();
                Map<String, Object> result = (Map<String, Object>) root.get("result");
                if (result != null) {
                    String status = String.valueOf(result.get("status"));
                    long points = result.get("points_count") instanceof Number n ? n.longValue() : -1L;
                    long indexed = result.get("indexed_vectors_count") instanceof Number n ? n.longValue() : 0L;
                    boolean hnswReady = expectedPoints < 1000 || indexed >= expectedPoints;
                    if ("green".equals(status) && points == expectedPoints && hnswReady) {
                        return;
                    }
                }
            }
            Thread.sleep(250L);
        }
        throw new IllegalStateException(
            "Timed out waiting for Qdrant collection [" + colUrl + "] green & indexed (expected=" + expectedPoints + "): " + lastBody
        );
    }

    private static long[] fetchQdrantMemoryBytes(HttpClient http, List<String> qdrantUrls) {
        if (qdrantUrls == null || qdrantUrls.isEmpty()) {
            return new long[] { 0L, 0L };
        }
        long totalUsed = 0L;
        long totalRss = 0L;
        for (String baseUrl : qdrantUrls) {
            try {
                HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/metrics"))
                    .timeout(Duration.ofSeconds(5))
                    .GET()
                    .build();
                HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                if (resp.statusCode() == 200) {
                    long[] mem = parseQdrantPrometheusMemoryBytes(resp.body());
                    totalUsed += mem[0];
                    totalRss += mem[1];
                }
            } catch (Exception ignored) {
                // Best-effort metrics collection
            }
        }
        return new long[] { totalUsed, totalRss };
    }

    static long[] parseQdrantPrometheusMemoryBytes(String metricsText) {
        long allocated = 0L;
        long resident = 0L;
        if (metricsText == null || metricsText.isEmpty()) {
            return new long[] { 0L, 0L };
        }
        for (String line : metricsText.split("\r?\n")) {
            String trimmed = line.trim();
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                continue;
            }
            int sp = trimmed.lastIndexOf(' ');
            if (sp <= 0) {
                continue;
            }
            String metric = trimmed.substring(0, sp).trim();
            int brace = metric.indexOf('{');
            if (brace > 0) {
                metric = metric.substring(0, brace);
            }
            String valStr = trimmed.substring(sp + 1).trim();
            if ("memory_allocated_bytes".equals(metric)) {
                allocated = (long) Double.parseDouble(valStr);
            } else if ("memory_resident_bytes".equals(metric)) {
                resident = (long) Double.parseDouble(valStr);
            }
        }
        return new long[] { allocated, resident };
    }

    private static void verifyMilvusReady(HttpClient http, List<String> milvusUrls, List<String> milvusMetricsUrls) throws Exception {
        if (milvusMetricsUrls != null && milvusMetricsUrls.isEmpty() == false) {
            for (String mUrl : milvusMetricsUrls) {
                try {
                    waitForHttp200(http, mUrl + "/healthz", 60);
                } catch (Exception e) {
                    throw new IllegalStateException(
                        "Cannot reach Milvus health endpoint at "
                            + mUrl
                            + ". Start the stack via ./benchmark/run-benchmark.sh or docker compose --profile milvus -f benchmark/docker-compose.yml up -d.",
                        e
                    );
                }
            }
            return;
        }
        for (String baseUrl : milvusUrls) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            Throwable lastErr = null;
            boolean ok = false;
            while (System.nanoTime() < deadline) {
                try {
                    milvusPostJson(http, baseUrl + "/v2/vectordb/collections/list", "{}");
                    ok = true;
                    break;
                } catch (Exception ex) {
                    lastErr = ex;
                }
                Thread.sleep(500L);
            }
            if (ok == false) {
                throw new IllegalStateException("Cannot reach Milvus REST API at " + baseUrl, lastErr);
            }
        }
    }

    private static void populateMilvus(HttpClient http, Config cfg, Dataset data, int[] docEsShard) throws Exception {
        List<String> urls = cfg.milvusUrls();
        int numNodes = urls.size();
        int capPerNode = Math.max(100, (cfg.docs() + numNodes - 1) / numNodes);
        List<List<Integer>> docsPerNode = new ArrayList<>(numNodes);
        for (int n = 0; n < numNodes; n++) {
            docsPerNode.add(new ArrayList<>(capPerNode));
        }
        int totalDocs = data.docVectors().length;
        for (int i = 0; i < totalDocs; i++) {
            int nodeIdx = (docEsShard != null && numNodes == cfg.shards()) ? docEsShard[i] : (i % numNodes);
            docsPerNode.get(nodeIdx).add(i);
        }

        ExecutorService loaderPool = Executors.newFixedThreadPool(numNodes);
        try {
            List<Callable<Void>> tasks = new ArrayList<>(numNodes);
            for (int n = 0; n < numNodes; n++) {
                final String baseUrl = urls.get(n);
                final List<Integer> docIds = docsPerNode.get(n);
                tasks.add(() -> {
                    populateSingleMilvusNode(http, baseUrl, cfg, docIds, data);
                    return null;
                });
            }
            for (Future<Void> f : loaderPool.invokeAll(tasks)) {
                f.get();
            }
        } finally {
            loaderPool.shutdown();
            if (loaderPool.awaitTermination(10, TimeUnit.SECONDS) == false) {
                loaderPool.shutdownNow();
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static void populateSingleMilvusNode(HttpClient http, String baseUrl, Config cfg, List<Integer> docIds, Dataset data)
        throws Exception {
        // 1. Drop any previous collection cleanly
        milvusPostJson(http, baseUrl + "/v2/vectordb/collections/drop", "{\"collectionName\":\"" + MILVUS_COLLECTION + "\"}");

        // 2. Create collection without auto-load so we insert -> flush -> build sealed HNSW + scalar indexes -> load
        String createBody = String.format(
            Locale.ROOT,
            """
            {
              "collectionName": "%s",
              "schema": {
                "autoId": false,
                "enableDynamicField": false,
                "fields": [
                  { "fieldName": "ext_id", "dataType": "Int64", "isPrimary": true },
                  { "fieldName": "category", "dataType": "VarChar", "elementTypeParams": { "max_length": "32" } },
                  { "fieldName": "in_stock", "dataType": "Bool" },
                  { "fieldName": "price", "dataType": "Double" },
                  { "fieldName": "embedding", "dataType": "FloatVector", "elementTypeParams": { "dim": "%d" } }
                ]
              },
              "params": {
                "shardsNum": 1,
                "consistencyLevel": "Eventually"
              }
            }
            """,
            MILVUS_COLLECTION,
            cfg.dims()
        );
        milvusPostJson(http, baseUrl + "/v2/vectordb/collections/create", createBody);

        // 3. Batch-insert Murmur3-aligned entities
        StringBuilder sb = new StringBuilder(MILVUS_INSERT_BATCH * 8192);
        int count = docIds.size();
        for (int idx = 0; idx < count; idx++) {
            int docId = docIds.get(idx);
            if (idx % MILVUS_INSERT_BATCH == 0) {
                sb.setLength(0);
                sb.append("{\"collectionName\":\"").append(MILVUS_COLLECTION).append("\",\"data\":[");
            } else {
                sb.append(',');
            }
            sb.append("{\"ext_id\":")
                .append(docId)
                .append(",\"category\":\"")
                .append(data.categories()[docId])
                .append("\",\"in_stock\":")
                .append(data.inStock()[docId])
                .append(",\"price\":")
                .append(data.prices()[docId])
                .append(",\"embedding\":");
            appendFloatArrayJson(sb, data.docVectors()[docId]);
            sb.append('}');

            if ((idx + 1) % MILVUS_INSERT_BATCH == 0 || idx == count - 1) {
                sb.append("]}");
                milvusPostJson(http, baseUrl + "/v2/vectordb/entities/insert", sb.toString());
            }
        }

        // 4. Flush segments so all inserted entities are sealed before building HNSW index
        milvusPostJson(http, baseUrl + "/v2/vectordb/collections/flush", "{\"collectionName\":\"" + MILVUS_COLLECTION + "\"}");
        long flushDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(300);
        while (System.nanoTime() < flushDeadline) {
            Map<String, Object> stats = milvusPostJson(
                http,
                baseUrl + "/v2/vectordb/collections/get_stats",
                "{\"collectionName\":\"" + MILVUS_COLLECTION + "\"}"
            );
            Map<String, Object> stData = (Map<String, Object>) stats.get("data");
            long rows = stData != null && stData.get("rowCount") instanceof Number n ? n.longValue() : 0L;
            if (rows >= count) {
                break;
            }
            Thread.sleep(250L);
        }

        // 5. Build HNSW vector index (M, efConstruction, COSINE) + scalar indexes (INVERTED category/in_stock, STL_SORT price)
        String idxBody = String.format(
            Locale.ROOT,
            """
            {
              "collectionName": "%s",
              "indexParams": [
                {
                  "fieldName": "embedding",
                  "indexName": "idx_vec",
                  "metricType": "COSINE",
                  "indexType": "HNSW",
                  "params": { "M": %d, "efConstruction": %d }
                },
                {
                  "fieldName": "category",
                  "indexName": "idx_cat",
                  "indexType": "INVERTED"
                },
                {
                  "fieldName": "in_stock",
                  "indexName": "idx_stock",
                  "indexType": "INVERTED"
                },
                {
                  "fieldName": "price",
                  "indexName": "idx_price",
                  "indexType": "STL_SORT"
                }
              ]
            }
            """,
            MILVUS_COLLECTION,
            cfg.hnswM(),
            cfg.efConstruction()
        );
        milvusPostJson(http, baseUrl + "/v2/vectordb/indexes/create", idxBody);

        // 6. Wait for HNSW index build to reach Finished with all rows indexed
        long idxDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(600);
        Map<String, Object> lastDesc = null;
        boolean idxReady = false;
        while (System.nanoTime() < idxDeadline) {
            lastDesc = milvusPostJson(
                http,
                baseUrl + "/v2/vectordb/indexes/describe",
                "{\"collectionName\":\"" + MILVUS_COLLECTION + "\",\"indexName\":\"idx_vec\"}"
            );
            List<Map<String, Object>> descList = (List<Map<String, Object>>) lastDesc.get("data");
            if (descList != null && descList.isEmpty() == false) {
                Map<String, Object> info = descList.get(0);
                String state = String.valueOf(info.get("indexState"));
                long indexedRows = info.get("indexedRows") instanceof Number n ? n.longValue() : 0L;
                long pendingRows = info.get("pendingRows") instanceof Number n ? n.longValue() : 0L;
                boolean rowsOk = count < 1024 || indexedRows >= count;
                if ("Finished".equals(state) && pendingRows == 0L && rowsOk) {
                    idxReady = true;
                    break;
                }
            }
            Thread.sleep(300L);
        }
        if (idxReady == false) {
            throw new IllegalStateException("Timed out waiting for Milvus HNSW index on [" + baseUrl + "]: " + lastDesc);
        }

        // 7. Load collection into memory and wait until LoadStateLoaded
        milvusPostJson(http, baseUrl + "/v2/vectordb/collections/load", "{\"collectionName\":\"" + MILVUS_COLLECTION + "\"}");
        long loadDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(300);
        Map<String, Object> lastLoad = null;
        while (System.nanoTime() < loadDeadline) {
            lastLoad = milvusPostJson(
                http,
                baseUrl + "/v2/vectordb/collections/get_load_state",
                "{\"collectionName\":\"" + MILVUS_COLLECTION + "\"}"
            );
            Map<String, Object> ld = (Map<String, Object>) lastLoad.get("data");
            if (ld != null && "LoadStateLoaded".equals(String.valueOf(ld.get("loadState")))) {
                return;
            }
            Thread.sleep(250L);
        }
        throw new IllegalStateException("Timed out waiting for Milvus collection load on [" + baseUrl + "]: " + lastLoad);
    }

    private static Map<String, Object> milvusPostJson(HttpClient http, String url, String body) throws Exception {
        String resp = httpRequest(http, "POST", url, body, false);
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, resp)) {
            Map<String, Object> root = parser.map();
            Object codeObj = root.get("code");
            if (codeObj instanceof Number n && n.intValue() != 0) {
                throw new IllegalStateException("Milvus REST call [" + url + "] returned error: " + resp);
            }
            return root;
        }
    }

    private static long[] fetchMilvusMemoryBytes(HttpClient http, List<String> metricsUrls) {
        if (metricsUrls == null || metricsUrls.isEmpty()) {
            return new long[] { 0L, 0L };
        }
        long totalAlloc = 0L;
        long totalRss = 0L;
        for (String baseUrl : metricsUrls) {
            try {
                HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/metrics"))
                    .timeout(Duration.ofSeconds(5))
                    .GET()
                    .build();
                HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                if (resp.statusCode() == 200) {
                    long[] mem = parseMilvusPrometheusMemoryBytes(resp.body());
                    totalAlloc += mem[0];
                    totalRss += mem[1];
                }
            } catch (Exception ignored) {
                // Best-effort metrics collection
            }
        }
        return new long[] { totalAlloc, totalRss };
    }

    static long[] parseMilvusPrometheusMemoryBytes(String metricsText) {
        long alloc = 0L;
        long rss = 0L;
        if (metricsText == null || metricsText.isEmpty()) {
            return new long[] { 0L, 0L };
        }
        for (String line : metricsText.split("\r?\n")) {
            String trimmed = line.trim();
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                continue;
            }
            int sp = trimmed.lastIndexOf(' ');
            if (sp <= 0) {
                continue;
            }
            String metric = trimmed.substring(0, sp).trim();
            int brace = metric.indexOf('{');
            if (brace > 0) {
                metric = metric.substring(0, brace);
            }
            String valStr = trimmed.substring(sp + 1).trim();
            if ("go_memstats_alloc_bytes".equals(metric)) {
                alloc = (long) Double.parseDouble(valStr);
            } else if ("process_resident_memory_bytes".equals(metric)) {
                rss = (long) Double.parseDouble(valStr);
            }
        }
        return new long[] { alloc, rss };
    }

    private static void bulkIndexEs(HttpClient http, List<String> esUrls, String indexName, Dataset data, boolean includeVectors)
        throws Exception {
        int n = data.docVectors().length;
        int workers = Math.max(1, Math.min(3, esUrls.size()));
        int totalBatches = (n + BULK_BATCH_SIZE - 1) / BULK_BATCH_SIZE;
        AtomicInteger nextBatch = new AtomicInteger(0);
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        try {
            List<Callable<Void>> tasks = new ArrayList<>(workers);
            for (int w = 0; w < workers; w++) {
                final String targetUrl = esUrls.get(w % esUrls.size()) + "/_bulk";
                tasks.add(() -> {
                    StringBuilder sb = new StringBuilder(BULK_BATCH_SIZE * (includeVectors ? 8192 : 256));
                    while (true) {
                        int batchIdx = nextBatch.getAndIncrement();
                        if (batchIdx >= totalBatches) {
                            return null;
                        }
                        int start = batchIdx * BULK_BATCH_SIZE;
                        int end = Math.min(n, start + BULK_BATCH_SIZE);
                        sb.setLength(0);
                        for (int i = start; i < end; i++) {
                            appendEsBulkDoc(sb, indexName, i, data.titles()[i], data.categories()[i], data.inStock()[i], data.prices()[i],
                                includeVectors ? data.docVectors()[i] : null);
                        }
                        String resp = httpRequest(http, "POST", targetUrl, sb.toString(), false);
                        if (resp.contains("\"errors\":true")) {
                            throw new IllegalStateException(
                                "Bulk indexing had errors into " + indexName + ": " + resp.substring(0, Math.min(500, resp.length()))
                            );
                        }
                    }
                });
            }
            for (Future<Void> f : pool.invokeAll(tasks)) {
                f.get();
            }
        } finally {
            pool.shutdown();
            if (pool.awaitTermination(10, TimeUnit.SECONDS) == false) {
                pool.shutdownNow();
            }
        }
    }

    private static void appendEsBulkDoc(
        StringBuilder sb,
        String indexName,
        int docId,
        String title,
        String category,
        boolean inStock,
        double price,
        float[] vectorOrNull
    ) {
        sb.append("{\"index\":{\"_index\":\"").append(indexName).append("\",\"_id\":\"").append(docId).append("\"}}\n");
        sb.append("{\"title\":\"")
            .append(title)
            .append("\",\"category\":\"")
            .append(category)
            .append("\",\"in_stock\":")
            .append(inStock)
            .append(",\"price\":")
            .append(price);
        if (vectorOrNull != null) {
            sb.append(",\"embedding\":");
            appendFloatArrayJson(sb, vectorOrNull);
        }
        sb.append("}\n");
    }

    private record RespError(String message) {}

    private static byte[] encodeFloatVectorLittleEndian(float[] vector) {
        ByteBuffer buf = ByteBuffer.allocate(vector.length * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (float v : vector) {
            buf.putFloat(v);
        }
        return buf.array();
    }

    private static void writeRespCommand(BufferedOutputStream out, byte[]... args) throws IOException {
        out.write('*');
        out.write(ascii(Integer.toString(args.length)));
        out.write('\r');
        out.write('\n');
        for (byte[] arg : args) {
            out.write('$');
            out.write(ascii(Integer.toString(arg.length)));
            out.write('\r');
            out.write('\n');
            out.write(arg);
            out.write('\r');
            out.write('\n');
        }
    }

    private static String readRespLine(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(64);
        int prev = -1;
        while (true) {
            int b = in.read();
            if (b < 0) {
                throw new EOFException("Unexpected EOF from Redis");
            }
            if (prev == '\r' && b == '\n') {
                byte[] raw = buf.toByteArray();
                return new String(raw, 0, raw.length - 1, StandardCharsets.UTF_8);
            }
            buf.write(b);
            prev = b;
        }
    }

    private static Object readRespValue(InputStream in) throws IOException {
        int prefix = in.read();
        if (prefix < 0) {
            throw new EOFException("Unexpected EOF from Redis");
        }
        return switch (prefix) {
            case '+' -> readRespLine(in);
            case '-' -> new RespError(readRespLine(in));
            case ':' -> Long.parseLong(readRespLine(in));
            case '$' -> {
                int len = Integer.parseInt(readRespLine(in));
                if (len < 0) {
                    yield null;
                }
                byte[] data = in.readNBytes(len);
                if (data.length != len) {
                    throw new EOFException("Truncated RESP bulk string");
                }
                int cr = in.read();
                int lf = in.read();
                if (cr != '\r' || lf != '\n') {
                    throw new IOException("Expected CRLF after RESP bulk string");
                }
                yield data;
            }
            case '*' -> {
                int count = Integer.parseInt(readRespLine(in));
                if (count < 0) {
                    yield null;
                }
                List<Object> list = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    list.add(readRespValue(in));
                }
                yield list;
            }
            default -> throw new IOException("Unexpected RESP2 prefix byte: " + (char) prefix);
        };
    }

    private static Object sendSyncRedis(BufferedOutputStream out, BufferedInputStream in, byte[]... args) throws IOException {
        writeRespCommand(out, args);
        out.flush();
        return readRespValue(in);
    }

    @SuppressForbidden(reason = "Benchmark setup drops RediSearch index over loopback TCP")
    private static void dropRedisIndex(RedisEndpoint ep) throws IOException {
        try (Socket socket = openRedisSocket(ep, 30_000)) {
            BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16);
            BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 16);
            Object dropReply = sendSyncRedis(out, in, ascii("FT.DROPINDEX"), ascii(REDIS_FT_INDEX), ascii("DD"));
            if (dropReply instanceof RespError err) {
                String msg = err.message().toLowerCase(Locale.ROOT);
                if (msg.contains("unknown index name") == false && msg.contains("no such index") == false) {
                    throw new IllegalStateException("FT.DROPINDEX failed on " + ep + ": " + err.message());
                }
            }
        }
    }

    @SuppressForbidden(reason = "Benchmark setup creates RediSearch index over loopback TCP")
    private static void createRedisIndex(RedisEndpoint ep, Config cfg, int initialCapPerNode) throws IOException {
        try (Socket socket = openRedisSocket(ep, 30_000)) {
            BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16);
            BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 16);
            Object createReply = sendSyncRedis(
                out,
                in,
                ascii("FT.CREATE"),
                ascii(REDIS_FT_INDEX),
                ascii("ON"),
                ascii("HASH"),
                ascii("PREFIX"),
                ascii("1"),
                ascii("doc:"),
                ascii("SCHEMA"),
                ascii("ext_id"),
                ascii("NUMERIC"),
                ascii("category"),
                ascii("TAG"),
                ascii("in_stock"),
                ascii("TAG"),
                ascii("price"),
                ascii("NUMERIC"),
                ascii("embedding"),
                ascii("VECTOR"),
                ascii("HNSW"),
                ascii("14"),
                ascii("TYPE"),
                ascii("FLOAT32"),
                ascii("DIM"),
                ascii(Integer.toString(cfg.dims())),
                ascii("DISTANCE_METRIC"),
                ascii("COSINE"),
                ascii("M"),
                ascii(Integer.toString(cfg.hnswM())),
                ascii("EF_CONSTRUCTION"),
                ascii(Integer.toString(cfg.efConstruction())),
                ascii("EF_RUNTIME"),
                ascii(Integer.toString(cfg.efSearch())),
                ascii("INITIAL_CAP"),
                ascii(Integer.toString(initialCapPerNode))
            );
            if (createReply instanceof RespError err) {
                String msg = err.message().toLowerCase(Locale.ROOT);
                if (msg.contains("index already exists") == false) {
                    throw new IllegalStateException("FT.CREATE failed on " + ep + ": " + err.message());
                }
            }
        }
    }

    @SuppressForbidden(reason = "Benchmark setup waits for RediSearch cluster schema gossip propagation")
    private static void waitForRedisIndexState(List<RedisEndpoint> nodes, boolean expectedExists) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < deadline) {
            boolean allMatched = true;
            for (RedisEndpoint ep : nodes) {
                try (Socket socket = openRedisSocket(ep, 5_000)) {
                    BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16);
                    BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 16);
                    Object info = sendSyncRedis(out, in, ascii("FT.INFO"), ascii(REDIS_FT_INDEX));
                    boolean exists = (info instanceof RespError) == false;
                    if (exists != expectedExists) {
                        allMatched = false;
                        break;
                    }
                }
            }
            if (allMatched) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new IllegalStateException(
            "Timed out waiting for RediSearch index [" + REDIS_FT_INDEX + "] expectedExists=" + expectedExists + " across " + nodes
        );
    }

    @SuppressForbidden(reason = "Benchmark bulk loader opens direct loopback TCP sockets to Redis master(s)")
    private static void populateRedis(Config cfg, Dataset data, int[] docEsShard) throws Exception {
        List<RedisEndpoint> nodes = cfg.redisNodes();
        int numNodes = nodes.size();
        int initialCapPerNode = Math.max(100, (cfg.docs() + numNodes - 1) / numNodes);

        int[] slotToMaster = new int[16384];
        Map<String, Integer> nodeIdToIdx = new HashMap<>();
        boolean redisClusterMode = false;

        if (numNodes > 1) {
            for (int m = 0; m < numNodes; m++) {
                RedisEndpoint ep = nodes.get(m);
                try (Socket socket = openRedisSocket(ep, 30_000)) {
                    BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16);
                    BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 16);
                    Object myIdObj = sendSyncRedis(out, in, ascii("CLUSTER"), ascii("MYID"));
                    if (myIdObj instanceof RespError err) {
                        String msg = err.message().toLowerCase(Locale.ROOT);
                        if (msg.contains("cluster support disabled")) {
                            if (m > 0 && redisClusterMode) {
                                throw new IllegalStateException("Mixed clustered and standalone Redis nodes configured: " + nodes);
                            }
                            redisClusterMode = false;
                            continue;
                        }
                        throw new IllegalStateException("CLUSTER MYID failed on " + ep + ": " + err.message());
                    }
                    if (m > 0 && redisClusterMode == false) {
                        throw new IllegalStateException("Mixed standalone and clustered Redis nodes configured: " + nodes);
                    }
                    redisClusterMode = true;
                    nodeIdToIdx.put(respToString(myIdObj).trim(), m);
                }
            }
            if (redisClusterMode) {
                final boolean builtInClusterSearch;
                try (Socket socket = openRedisSocket(nodes.get(0), 5_000)) {
                    BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16);
                    BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 16);
                    Object modList = sendSyncRedis(out, in, ascii("MODULE"), ascii("LIST"));
                    builtInClusterSearch = Resp2Codec.parseModuleListHasClusterSearchCoordinator(modList);
                }
                if (builtInClusterSearch) {
                    dropRedisIndex(nodes.get(0));
                    waitForRedisIndexState(nodes, false);
                    createRedisIndex(nodes.get(0), cfg, initialCapPerNode);
                    waitForRedisIndexState(nodes, true);
                } else {
                    for (RedisEndpoint ep : nodes) {
                        dropRedisIndex(ep);
                        createRedisIndex(ep, cfg, initialCapPerNode);
                    }
                }
            } else {
                for (RedisEndpoint ep : nodes) {
                    dropRedisIndex(ep);
                    createRedisIndex(ep, cfg, initialCapPerNode);
                }
            }
        } else {
            dropRedisIndex(nodes.get(0));
            createRedisIndex(nodes.get(0), cfg, initialCapPerNode);
        }

        if (numNodes > 1 && redisClusterMode) {
            Arrays.fill(slotToMaster, -1);
            try (Socket socket = openRedisSocket(nodes.get(0), 10_000)) {
                BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16);
                BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 16);
                Object slotsObj = sendSyncRedis(out, in, ascii("CLUSTER"), ascii("SLOTS"));
                if (!(slotsObj instanceof List<?> ranges) || ranges.isEmpty()) {
                    throw new IllegalStateException("Unexpected CLUSTER SLOTS reply: " + slotsObj);
                }
                for (Object rangeObj : ranges) {
                    List<?> range = (List<?>) rangeObj;
                    int startSlot = ((Number) range.get(0)).intValue();
                    int endSlot = ((Number) range.get(1)).intValue();
                    List<?> masterInfo = (List<?>) range.get(2);
                    String masterNodeId = respToString(masterInfo.get(2)).trim();
                    Integer masterIdx = nodeIdToIdx.get(masterNodeId);
                    if (masterIdx == null) {
                        throw new IllegalStateException(
                            "Redis Cluster master node ID [" + masterNodeId + "] not found in configured --redis-nodes=" + nodes
                        );
                    }
                    for (int s = startSlot; s <= endSlot; s++) {
                        slotToMaster[s] = masterIdx;
                    }
                }
            }
            for (int s = 0; s < 16384; s++) {
                if (slotToMaster[s] < 0) {
                    throw new IllegalStateException("Redis Cluster slot [" + s + "] is unassigned");
                }
            }
        }

        List<List<Integer>> docsPerMaster = new ArrayList<>(numNodes);
        for (int m = 0; m < numNodes; m++) {
            docsPerMaster.add(new ArrayList<>(initialCapPerNode));
        }
        int totalDocs = data.docVectors().length;
        for (int i = 0; i < totalDocs; i++) {
            int masterIdx;
            if (numNodes == 1) {
                masterIdx = 0;
            } else if (redisClusterMode) {
                masterIdx = slotToMaster[redisClusterHashSlot("doc:" + i)];
            } else if (docEsShard != null && numNodes == cfg.shards()) {
                masterIdx = docEsShard[i];
            } else {
                masterIdx = Math.floorMod(redisClusterHashSlot("doc:" + i), numNodes);
            }
            docsPerMaster.get(masterIdx).add(i);
        }

        ExecutorService loaderPool = Executors.newFixedThreadPool(numNodes);
        try {
            List<Callable<Void>> tasks = new ArrayList<>(numNodes);
            for (int m = 0; m < numNodes; m++) {
                final RedisEndpoint ep = nodes.get(m);
                final List<Integer> docIds = docsPerMaster.get(m);
                tasks.add(() -> {
                    populateSingleRedisMaster(ep, docIds, data);
                    return null;
                });
            }
            for (Future<Void> f : loaderPool.invokeAll(tasks)) {
                f.get();
            }
        } finally {
            loaderPool.shutdown();
            if (loaderPool.awaitTermination(10, TimeUnit.SECONDS) == false) {
                loaderPool.shutdownNow();
            }
        }
    }

    private static void populateSingleRedisMaster(RedisEndpoint ep, List<Integer> docIds, Dataset data) throws IOException {
        try (Socket socket = openRedisSocket(ep, 60_000)) {
            BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 20);
            BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 1 << 20);

            byte[] hsetCmd = ascii("HSET");
            byte[] extIdKey = ascii("ext_id");
            byte[] catKey = ascii("category");
            byte[] stockKey = ascii("in_stock");
            byte[] priceKey = ascii("price");
            byte[] embKey = ascii("embedding");
            byte[] trueBytes = ascii("true");
            byte[] falseBytes = ascii("false");

            int inFlight = 0;
            int count = docIds.size();
            for (int idx = 0; idx < count; idx++) {
                int docId = docIds.get(idx);
                String idStr = Integer.toString(docId);
                writeRespCommand(
                    out,
                    hsetCmd,
                    ascii("doc:" + idStr),
                    extIdKey,
                    ascii(idStr),
                    catKey,
                    ascii(data.categories()[docId]),
                    stockKey,
                    data.inStock()[docId] ? trueBytes : falseBytes,
                    priceKey,
                    ascii(Double.toString(data.prices()[docId])),
                    embKey,
                    encodeFloatVectorLittleEndian(data.docVectors()[docId])
                );
                inFlight++;

                if (inFlight == REDIS_PIPELINE_BATCH || idx == count - 1) {
                    out.flush();
                    for (int r = 0; r < inFlight; r++) {
                        Object reply = readRespValue(in);
                        if (reply instanceof RespError err) {
                            throw new IllegalStateException("Redis HSET failed on " + ep + ": " + err.message());
                        }
                    }
                    inFlight = 0;
                }
            }
        }
    }

    @SuppressForbidden(reason = "Benchmark setup opens TCP socket to verify Redis readiness")
    private static Socket openRedisSocket(RedisEndpoint ep, int soTimeoutMs) throws IOException {
        Socket socket = new Socket();
        socket.connect(new InetSocketAddress(InetAddress.getByName(ep.host()), ep.port()), 5000);
        socket.setSoTimeout(soTimeoutMs);
        socket.setTcpNoDelay(true);
        return socket;
    }

    private static String respToString(Object obj) {
        if (obj instanceof byte[] b) {
            return new String(b, StandardCharsets.UTF_8);
        }
        return String.valueOf(obj);
    }

    private static int redisClusterHashSlot(String key) {
        int s = key.indexOf('{');
        String hashPart = key;
        if (s >= 0) {
            int e = key.indexOf('}', s + 1);
            if (e > s + 1) {
                hashPart = key.substring(s + 1, e);
            }
        }
        byte[] bytes = hashPart.getBytes(StandardCharsets.UTF_8);
        int crc = 0;
        for (byte b : bytes) {
            crc ^= (b & 0xFF) << 8;
            for (int bit = 0; bit < 8; bit++) {
                if ((crc & 0x8000) != 0) {
                    crc = ((crc << 1) ^ 0x1021) & 0xFFFF;
                } else {
                    crc = (crc << 1) & 0xFFFF;
                }
            }
        }
        return crc & 0x3FFF;
    }

    @SuppressForbidden(reason = "Benchmark setup verifies Redis master(s) availability over TCP")
    private static boolean verifyRedisReady(List<RedisEndpoint> nodes) throws Exception {
        int clusteredNodes = 0;
        int standaloneNodes = 0;
        for (RedisEndpoint ep : nodes) {
            try (Socket socket = openRedisSocket(ep, 3000)) {
                BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream());
                BufferedInputStream in = new BufferedInputStream(socket.getInputStream());

                Object pong = sendSyncRedis(out, in, ascii("PING"));
                if ("PONG".equals(pong) == false) {
                    throw new IllegalStateException("Unexpected PING reply from Redis " + ep + ": " + pong);
                }
                Object list = sendSyncRedis(out, in, ascii("FT._LIST"));
                if (list instanceof RespError err) {
                    throw new IllegalStateException("RediSearch module not loaded on Redis " + ep + ": " + err.message());
                }
                Object infoObj = sendSyncRedis(out, in, ascii("CLUSTER"), ascii("INFO"));
                if (infoObj instanceof RespError err) {
                    if (err.message().toLowerCase(Locale.ROOT).contains("cluster support disabled") == false) {
                        throw new IllegalStateException("Redis CLUSTER INFO error on " + ep + ": " + err.message());
                    }
                    standaloneNodes++;
                } else {
                    String info = respToString(infoObj);
                    if (info.contains("cluster_state:ok") == false) {
                        throw new IllegalStateException("Redis Cluster not healthy on " + ep + ": " + info);
                    }
                    clusteredNodes++;
                }
            } catch (IOException e) {
                throw new IllegalStateException(
                    "Cannot reach Redis with RediSearch at "
                        + ep
                        + ". Start the stack via ./benchmark/run-benchmark.sh or docker compose --profile redis -f benchmark/docker-compose.yml up -d.",
                    e
                );
            }
        }
        if (clusteredNodes > 0 && standaloneNodes > 0) {
            throw new IllegalStateException("Mixed clustered and standalone Redis nodes configured: " + nodes);
        }
        return clusteredNodes > 0;
    }

    @SuppressForbidden(reason = "Benchmark reads Redis INFO MEMORY over TCP across all masters")
    private static long[] fetchRedisMemoryBytes(List<RedisEndpoint> nodes) throws Exception {
        long totalUsed = 0L;
        long totalRss = 0L;
        for (RedisEndpoint ep : nodes) {
            try (Socket socket = openRedisSocket(ep, 3000)) {
                BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream());
                BufferedInputStream in = new BufferedInputStream(socket.getInputStream());

                Object infoObj = sendSyncRedis(out, in, ascii("INFO"), ascii("MEMORY"));
                String info = respToString(infoObj);
                for (String line : info.split("\r?\n")) {
                    if (line.startsWith("used_memory:")) {
                        totalUsed += Long.parseLong(line.substring("used_memory:".length()).trim());
                    } else if (line.startsWith("used_memory_rss:")) {
                        totalRss += Long.parseLong(line.substring("used_memory_rss:".length()).trim());
                    }
                }
            }
        }
        return new long[] { totalUsed, totalRss };
    }

    private static RecallReport verifyRecallAndScoreParity(HttpClient http, List<String> esUrls, Config cfg, Dataset data) throws Exception {
        int sample = cfg.recallSample();
        int k = Math.min(10, cfg.docs());
        String vespaCoordIndex = cfg.vespaShardAligned() ? "*" : VESPA_SCHEMA;
        String vespaShardIndex = cfg.vespaShardAligned() ? VESPA_SCHEMA + "_{shard_id}" : VESPA_SCHEMA;

        record RecallTarget(String label, String indexName, String[] payloads, boolean isEsBaseline) {}

        List<RecallTarget> targets = new ArrayList<>(6);
        if (cfg.enableCoordinator()) {
            if (cfg.enableEs()) {
                targets.add(
                    new RecallTarget(cfg.label("es", false), ES_KNN_INDEX, buildEsKnnPayloads(data, k, cfg.efSearch(), false, false), true)
                );
            }
            if (cfg.enableRedis()) {
                targets.add(
                    new RecallTarget(
                        cfg.label("redis", false),
                        EXT_KNN_INDEX,
                        buildRedisKnnPayloads(data, k, cfg.efSearch(), false, null, null, false),
                        false
                    )
                );
            }
            if (cfg.enableVespa()) {
                targets.add(
                    new RecallTarget(
                        cfg.label("vespa", false),
                        EXT_KNN_INDEX,
                        buildVespaKnnPayloads(data, k, cfg.efSearch(), false, null, cfg.vespaVectorEncoding(), vespaCoordIndex, false),
                        false
                    )
                );
            }
            if (cfg.enableQdrant()) {
                targets.add(
                    new RecallTarget(
                        cfg.label("qdrant", false),
                        EXT_KNN_INDEX,
                        buildQdrantKnnPayloads(data, k, cfg.efSearch(), false, null, false),
                        false
                    )
                );
            }
            if (cfg.enableMilvus()) {
                targets.add(
                    new RecallTarget(
                        cfg.label("milvus", false),
                        EXT_KNN_INDEX,
                        buildMilvusKnnPayloads(data, k, cfg.efSearch(), false, null, false),
                        false
                    )
                );
            }
        }
        if (cfg.enableShard()) {
            if (cfg.enableEs()) {
                targets.add(
                    new RecallTarget(cfg.label("es", true), ES_KNN_INDEX, buildEsKnnPayloads(data, k, cfg.efSearch(), false, true), true)
                );
            }
            if (cfg.enableRedis()) {
                targets.add(
                    new RecallTarget(
                        cfg.label("redis", true),
                        EXT_KNN_INDEX,
                        buildRedisKnnPayloads(data, k, cfg.efSearch(), false, null, null, true),
                        false
                    )
                );
            }
            if (cfg.enableVespa()) {
                targets.add(
                    new RecallTarget(
                        cfg.label("vespa", true),
                        EXT_KNN_INDEX,
                        buildVespaKnnPayloads(data, k, cfg.efSearch(), false, null, cfg.vespaVectorEncoding(), vespaShardIndex, true),
                        false
                    )
                );
            }
            if (cfg.enableQdrant()) {
                targets.add(
                    new RecallTarget(
                        cfg.label("qdrant", true),
                        EXT_KNN_INDEX,
                        buildQdrantKnnPayloads(data, k, cfg.efSearch(), false, null, true),
                        false
                    )
                );
            }
            if (cfg.enableMilvus()) {
                targets.add(
                    new RecallTarget(
                        cfg.label("milvus", true),
                        EXT_KNN_INDEX,
                        buildMilvusKnnPayloads(data, k, cfg.efSearch(), false, null, true),
                        false
                    )
                );
            }
        }

        // Pre-compute brute-force exact top-k ground truth in parallel across available driver CPUs
        List<Map<Integer, Double>> truthByQuery = computeBruteForceGroundTruthParallel(data.docVectors(), data.queryVectors(), sample, k);

        double[] recallSums = new double[targets.size()];
        double[] maxDeltas = new double[targets.size()];
        int[] overlaps = new int[targets.size()];

        for (int q = 0; q < sample; q++) {
            Map<Integer, Double> truthScores = truthByQuery.get(q);
            Set<Integer> truth = truthScores.keySet();
            String esUrl = esUrls.get(q % esUrls.size());

            Map<Integer, Double> referenceScores = null;
            List<Map<Integer, Double>> hitMaps = new ArrayList<>(targets.size());
            for (int t = 0; t < targets.size(); t++) {
                RecallTarget target = targets.get(t);
                Map<Integer, Double> hits = parseHitsScores(
                    httpSearchAndVerifyNoDegradation(http, esUrl + "/" + target.indexName() + "/_search", target.payloads()[q])
                );
                hitMaps.add(hits);
                if (target.isEsBaseline() && referenceScores == null) {
                    referenceScores = hits;
                }
            }
            if (referenceScores == null) {
                referenceScores = truthScores;
            }

            for (int t = 0; t < targets.size(); t++) {
                Map<Integer, Double> hits = hitMaps.get(t);
                recallSums[t] += (double) countOverlap(hits.keySet(), truth) / k;
                if (targets.get(t).isEsBaseline() == false) {
                    for (Map.Entry<Integer, Double> e : referenceScores.entrySet()) {
                        Double score = hits.get(e.getKey());
                        if (score != null) {
                            maxDeltas[t] = Math.max(maxDeltas[t], Math.abs(e.getValue() - score));
                            overlaps[t]++;
                        }
                    }
                }
            }
        }

        Map<String, EngineRecall> byEngine = new LinkedHashMap<>();
        double esRecall = Double.POSITIVE_INFINITY;
        double redisRecall = Double.POSITIVE_INFINITY;
        double redisMaxDelta = 0.0;
        int redisOverlap = 0;
        double vespaRecall = Double.POSITIVE_INFINITY;
        double vespaMaxDelta = 0.0;
        int vespaOverlap = 0;
        double qdrantRecall = Double.POSITIVE_INFINITY;
        double qdrantMaxDelta = 0.0;
        int qdrantOverlap = 0;
        double milvusRecall = Double.POSITIVE_INFINITY;
        double milvusMaxDelta = 0.0;
        int milvusOverlap = 0;

        for (int t = 0; t < targets.size(); t++) {
            RecallTarget target = targets.get(t);
            String label = target.label();
            EngineRecall er = new EngineRecall(recallSums[t] / sample, maxDeltas[t], overlaps[t]);
            byEngine.put(label, er);
            if (target.isEsBaseline()) {
                esRecall = Math.min(esRecall, er.recallAt10());
            } else if (label.startsWith("redis_")) {
                redisRecall = Math.min(redisRecall, er.recallAt10());
                redisMaxDelta = Math.max(redisMaxDelta, er.maxScoreDelta());
                redisOverlap += er.overlappingPairs();
            } else if (label.startsWith("vespa_")) {
                vespaRecall = Math.min(vespaRecall, er.recallAt10());
                vespaMaxDelta = Math.max(vespaMaxDelta, er.maxScoreDelta());
                vespaOverlap += er.overlappingPairs();
            } else if (label.startsWith("qdrant_")) {
                qdrantRecall = Math.min(qdrantRecall, er.recallAt10());
                qdrantMaxDelta = Math.max(qdrantMaxDelta, er.maxScoreDelta());
                qdrantOverlap += er.overlappingPairs();
            } else if (label.startsWith("milvus_")) {
                milvusRecall = Math.min(milvusRecall, er.recallAt10());
                milvusMaxDelta = Math.max(milvusMaxDelta, er.maxScoreDelta());
                milvusOverlap += er.overlappingPairs();
            }
        }

        return new RecallReport(
            Double.isFinite(esRecall) ? esRecall : 0.0,
            Double.isFinite(redisRecall) ? redisRecall : 0.0,
            redisMaxDelta,
            redisOverlap,
            Double.isFinite(vespaRecall) ? vespaRecall : 0.0,
            vespaMaxDelta,
            vespaOverlap,
            Double.isFinite(qdrantRecall) ? qdrantRecall : 0.0,
            qdrantMaxDelta,
            qdrantOverlap,
            Double.isFinite(milvusRecall) ? milvusRecall : 0.0,
            milvusMaxDelta,
            milvusOverlap,
            byEngine
        );
    }

    private static int countOverlap(Set<Integer> foundIds, Set<Integer> truth) {
        int found = 0;
        for (Integer id : foundIds) {
            if (truth.contains(id)) {
                found++;
            }
        }
        return found;
    }

    private static void enforceCorrectnessGate(Config cfg, RecallReport recall) {
        if (recall.byEngine().isEmpty() == false) {
            for (Map.Entry<String, EngineRecall> entry : recall.byEngine().entrySet()) {
                String label = entry.getKey();
                EngineRecall er = entry.getValue();
                if (er.recallAt10() < cfg.minRecall()) {
                    throw new IllegalStateException(
                        String.format(
                            Locale.ROOT,
                            "Correctness gate failed: %s Recall@10 %.4f below threshold %.2f",
                            label,
                            er.recallAt10(),
                            cfg.minRecall()
                        )
                    );
                }
                if (cfg.isEsEngineLabel(label) == false) {
                    if (er.overlappingPairs() <= 0) {
                        throw new IllegalStateException("Correctness gate failed: zero overlapping hits for " + label + " score parity");
                    }
                    if (er.maxScoreDelta() > cfg.maxScoreDelta()) {
                        throw new IllegalStateException(
                            String.format(
                                Locale.ROOT,
                                "Correctness gate failed: %s max |score_ref - score| = %.2e exceeds threshold %.2e",
                                label,
                                er.maxScoreDelta(),
                                cfg.maxScoreDelta()
                            )
                        );
                    }
                }
            }
            return;
        }
        if (cfg.enableEs() && recall.esRecallAt10() < cfg.minRecall()) {
            throw new IllegalStateException(
                String.format(
                    Locale.ROOT,
                    "Correctness gate failed: es_knn Recall@10 %.4f below threshold %.2f",
                    recall.esRecallAt10(),
                    cfg.minRecall()
                )
            );
        }
    }

    private static List<Map<Integer, Double>> computeBruteForceGroundTruthParallel(
        float[][] docVectors,
        float[][] queryVectors,
        int sample,
        int k
    ) throws Exception {
        int threads = Math.max(1, Math.min(4, Runtime.getRuntime().availableProcessors()));
        List<Map<Integer, Double>> out = new ArrayList<>(sample);
        for (int i = 0; i < sample; i++) {
            out.add(null);
        }
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        AtomicInteger cursor = new AtomicInteger(0);
        try {
            List<Callable<Void>> tasks = new ArrayList<>(threads);
            for (int t = 0; t < threads; t++) {
                tasks.add(() -> {
                    while (true) {
                        int q = cursor.getAndIncrement();
                        if (q >= sample) {
                            return null;
                        }
                        out.set(q, bruteForceTopKScores(docVectors, queryVectors[q], k));
                    }
                });
            }
            for (Future<Void> f : pool.invokeAll(tasks)) {
                f.get();
            }
        } finally {
            pool.shutdown();
            if (pool.awaitTermination(5, TimeUnit.SECONDS) == false) {
                pool.shutdownNow();
            }
        }
        return out;
    }

    /**
     * Computes exact brute-force top-k document IDs and their exact Elasticsearch cosine similarity
     * scores {@code (1 + cos(q, v)) / 2} over unit-normalized vectors.
     */
    private static Map<Integer, Double> bruteForceTopKScores(float[][] docs, float[] query, int k) {
        PriorityQueue<double[]> heap = new PriorityQueue<>(k + 1, Comparator.comparingDouble(a -> a[1]));
        for (int i = 0; i < docs.length; i++) {
            float[] v = docs[i];
            double dot = 0.0;
            for (int d = 0; d < query.length; d++) {
                dot += (double) v[d] * query[d];
            }
            if (heap.size() < k) {
                heap.offer(new double[] { i, dot });
            } else if (dot > heap.peek()[1]) {
                heap.poll();
                heap.offer(new double[] { i, dot });
            }
        }
        Map<Integer, Double> scores = new HashMap<>(k * 2);
        for (double[] entry : heap) {
            double esCosine = Math.max(0.0, Math.min(1.0, (1.0 + entry[1]) / 2.0));
            scores.put((int) entry[0], esCosine);
        }
        return scores;
    }

    private static Map<Integer, Double> parseHitsScores(String json) throws IOException {
        Map<Integer, Double> scores = new LinkedHashMap<>();
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            Map<String, Object> root = parser.map();
            if (Boolean.TRUE.equals(root.get("timed_out"))) {
                throw new IllegalStateException("Unexpected timed_out=true in search response");
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> shardsObj = (Map<String, Object>) root.get("_shards");
            if (shardsObj == null || shardsObj.get("failed") == null || ((Number) shardsObj.get("failed")).intValue() != 0) {
                throw new IllegalStateException("Failed shards in recall search response: " + shardsObj);
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> hitsObj = (Map<String, Object>) root.get("hits");
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> hitList = (List<Map<String, Object>>) hitsObj.get("hits");
            for (Map<String, Object> h : hitList) {
                int id = Integer.parseInt(String.valueOf(h.get("_id")));
                double score = ((Number) h.get("_score")).doubleValue();
                scores.put(id, score);
            }
        }
        return scores;
    }

    static int vespaExploreAdditionalHits(int k, int efSearch) {
        return Math.max(0, efSearch - k);
    }

    private static void appendEsOnePctFilterClauses(StringBuilder sb) {
        sb.append("[{\"term\":{\"category\":\"cat_0\"}},{\"term\":{\"in_stock\":true}},")
            .append("{\"range\":{\"price\":{\"gte\":")
            .append(FILTER_PRICE_MIN)
            .append(",\"lte\":")
            .append(FILTER_PRICE_MAX)
            .append("}}}]");
    }

    static String[] buildEsKnnPayloads(Dataset data, int k, int numCandidates, boolean applyOnePctFilter, boolean shardMode) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(8192);
            sb.append("{\"size\":10,\"_source\":[\"title\",\"category\",\"in_stock\",\"price\"],");
            if (shardMode) {
                // Shard mode (1-hop local top-k per shard via Lucene KnnVectorQuery)
                sb.append("\"query\":{\"knn\":{");
            } else {
                // Coordinator mode (2-hop global top-k via top-level KnnSearchPhase)
                sb.append("\"knn\":{");
            }
            sb.append("\"field\":\"embedding\",\"query_vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"k\":").append(k);
            sb.append(",\"num_candidates\":").append(numCandidates);
            if (applyOnePctFilter) {
                sb.append(",\"filter\":");
                appendEsOnePctFilterClauses(sb);
            }
            sb.append(shardMode ? "}}}" : "}}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    static String[] buildRedisKnnPayloads(
        Dataset data,
        int k,
        int efRuntime,
        boolean applyEsOnePctFilter,
        String redisFilter,
        String hybridPolicy,
        boolean shardMode
    ) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(8192);
            sb.append("{\"size\":10,\"_source\":[\"title\",\"category\",\"in_stock\",\"price\"],\"query\":");
            if (applyEsOnePctFilter) {
                sb.append("{\"bool\":{\"filter\":");
                appendEsOnePctFilterClauses(sb);
                sb.append(",\"must\":[");
            }
            sb.append("{\"external_knn\":{");
            sb.append("\"provider\":\"redis\",");
            sb.append("\"execution_mode\":\"").append(shardMode ? "shard" : "coordinator").append("\",");
            sb.append("\"index\":\"").append(REDIS_FT_INDEX).append("\",");
            sb.append("\"field\":\"embedding\",");
            sb.append("\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"_id\"");
            sb.append(",\"k\":").append(k);
            if (shardMode == false) {
                sb.append(",\"target_index\":\"").append(EXT_KNN_INDEX).append("\"");
            }
            if (redisFilter != null) {
                sb.append(",\"filter\":\"").append(redisFilter).append("\"");
            }
            sb.append(",\"metric\":\"cosine\",\"fallback_on_error\":false");
            sb.append(",\"redis\":{\"key_id_prefix\":\"doc:\",\"ef_runtime\":").append(efRuntime);
            if (hybridPolicy != null) {
                sb.append(",\"hybrid_policy\":\"").append(hybridPolicy).append("\"");
            }
            sb.append("}}}");
            if (applyEsOnePctFilter) {
                sb.append("]}}");
            }
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    static String[] buildVespaKnnPayloads(
        Dataset data,
        int k,
        int efSearch,
        boolean applyEsOnePctFilter,
        String vespaYqlFilter,
        VespaVectorEncoding encoding,
        String vespaIndex,
        boolean shardMode
    ) {
        int qCount = data.queryVectors().length;
        int exploreAdditional = vespaExploreAdditionalHits(k, efSearch);
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(8192);
            sb.append("{\"size\":10,\"_source\":[\"title\",\"category\",\"in_stock\",\"price\"],\"query\":");
            if (applyEsOnePctFilter) {
                sb.append("{\"bool\":{\"filter\":");
                appendEsOnePctFilterClauses(sb);
                sb.append(",\"must\":[");
            }
            sb.append("{\"external_knn\":{");
            sb.append("\"provider\":\"vespa\",");
            sb.append("\"execution_mode\":\"").append(shardMode ? "shard" : "coordinator").append("\",");
            sb.append("\"index\":\"").append(vespaIndex).append("\",");
            sb.append("\"field\":\"embedding\",");
            sb.append("\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"_id\"");
            sb.append(",\"k\":").append(k);
            if (shardMode == false) {
                sb.append(",\"target_index\":\"").append(EXT_KNN_INDEX).append("\"");
            }
            if (vespaYqlFilter != null) {
                sb.append(",\"filter\":\"").append(escapeJsonString(vespaYqlFilter)).append("\"");
            }
            sb.append(",\"fallback_on_error\":false");
            sb.append(",\"vespa\":{");
            sb.append("\"ranking_profile\":\"").append(VESPA_RANK_PROFILE).append("\",");
            sb.append("\"query_tensor\":\"").append(VESPA_QUERY_TENSOR).append("\",");
            sb.append("\"id_field\":\"ext_id\",");
            sb.append("\"id_from_match_features\":true,");
            sb.append("\"target_hits_mode\":\"target_hits\",");
            sb.append("\"explore_additional_hits\":").append(exploreAdditional).append(',');
            sb.append("\"vector_encoding\":\"").append(encoding.getValue()).append("\",");
            sb.append("\"score_mode\":\"clamp_zero\",");
            sb.append("\"soft_timeout\":false");
            sb.append("}}}");
            if (applyEsOnePctFilter) {
                sb.append("]}}");
            }
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    /**
     * Builds Elasticsearch Hybrid Search payloads:
     * <ul>
     *   <li>{@code shardMode=false} (Coordinator 2-hop): top-level {@code "knn"} (Hop 1 global
     *       {@code KnnSearchPhase}) + top-level {@code "query"} (Hop 2 BM25 + optional aggs/rescore).</li>
     *   <li>{@code shardMode=true} (Shard 1-hop): {@code "knn"} inside {@code bool.should} alongside
     *       {@code match} executing in a single shard phase.</li>
     * </ul>
     */
    static String[] buildEsHybridPayloads(
        Dataset data,
        int k,
        int numCandidates,
        boolean withAggsAndRescore,
        boolean shardMode
    ) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(4096);
            sb.append("{\"size\":10,\"_source\":[\"title\",\"category\",\"price\"],");
            if (shardMode) {
                sb.append("\"query\":{\"bool\":{\"should\":[");
                sb.append("{\"match\":{\"title\":\"").append(data.queryLexical()[q]).append("\"}},");
                sb.append("{\"knn\":{\"field\":\"embedding\",\"query_vector\":");
                appendFloatArrayJson(sb, data.queryVectors()[q]);
                sb.append(",\"k\":").append(k);
                sb.append(",\"num_candidates\":").append(numCandidates);
                sb.append(",\"boost\":2.0}}");
                sb.append("],\"minimum_should_match\":1}}");
            } else {
                sb.append("\"query\":{\"match\":{\"title\":\"").append(data.queryLexical()[q]).append("\"}},");
                sb.append("\"knn\":{\"field\":\"embedding\",\"query_vector\":");
                appendFloatArrayJson(sb, data.queryVectors()[q]);
                sb.append(",\"k\":").append(k);
                sb.append(",\"num_candidates\":").append(numCandidates);
                sb.append(",\"boost\":2.0}");
            }
            if (withAggsAndRescore) {
                sb.append(",\"aggs\":{\"by_category\":{\"terms\":{\"field\":\"category\"}},\"avg_price\":{\"avg\":{\"field\":\"price\"}}},");
                sb.append("\"rescore\":{\"window_size\":50,\"query\":{\"rescore_query\":{\"match\":{\"title\":\"")
                    .append(data.queryRescore()[q])
                    .append("\"}},\"query_weight\":0.7,\"rescore_query_weight\":1.5}}");
            }
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    static String[] buildRedisHybridPayloads(
        Dataset data,
        int k,
        int efRuntime,
        boolean withAggsAndRescore,
        boolean shardMode
    ) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(4096);
            sb.append("{\"size\":10,\"_source\":[\"title\",\"category\",\"price\"],\"query\":{\"bool\":{\"should\":[");
            sb.append("{\"match\":{\"title\":\"").append(data.queryLexical()[q]).append("\"}},");
            sb.append("{\"external_knn\":{\"provider\":\"redis\",\"execution_mode\":\"")
                .append(shardMode ? "shard" : "coordinator")
                .append("\",\"index\":\"")
                .append(REDIS_FT_INDEX)
                .append("\",\"field\":\"embedding\",\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"_id\",\"k\":").append(k);
            if (shardMode == false) {
                sb.append(",\"target_index\":\"").append(EXT_KNN_INDEX).append("\"");
            }
            sb.append(",\"metric\":\"cosine\",\"boost\":2.0,\"fallback_on_error\":false");
            sb.append(",\"redis\":{\"key_id_prefix\":\"doc:\",\"ef_runtime\":").append(efRuntime).append("}}}");
            sb.append("],\"minimum_should_match\":1}}");
            if (withAggsAndRescore) {
                sb.append(",\"aggs\":{\"by_category\":{\"terms\":{\"field\":\"category\"}},\"avg_price\":{\"avg\":{\"field\":\"price\"}}},");
                sb.append("\"rescore\":{\"window_size\":50,\"query\":{\"rescore_query\":{\"match\":{\"title\":\"")
                    .append(data.queryRescore()[q])
                    .append("\"}},\"query_weight\":0.7,\"rescore_query_weight\":1.5}}");
            }
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    static String[] buildVespaHybridPayloads(
        Dataset data,
        int k,
        int efSearch,
        boolean withAggsAndRescore,
        VespaVectorEncoding encoding,
        String vespaIndex,
        boolean shardMode
    ) {
        int qCount = data.queryVectors().length;
        int exploreAdditional = vespaExploreAdditionalHits(k, efSearch);
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(4096);
            sb.append("{\"size\":10,\"_source\":[\"title\",\"category\",\"price\"],\"query\":{\"bool\":{\"should\":[");
            sb.append("{\"match\":{\"title\":\"").append(data.queryLexical()[q]).append("\"}},");
            sb.append("{\"external_knn\":{\"provider\":\"vespa\",\"execution_mode\":\"")
                .append(shardMode ? "shard" : "coordinator")
                .append("\",\"index\":\"")
                .append(vespaIndex)
                .append("\",\"field\":\"embedding\",\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"_id\",\"k\":").append(k);
            if (shardMode == false) {
                sb.append(",\"target_index\":\"").append(EXT_KNN_INDEX).append("\"");
            }
            sb.append(",\"boost\":2.0,\"fallback_on_error\":false");
            sb.append(",\"vespa\":{");
            sb.append("\"ranking_profile\":\"").append(VESPA_RANK_PROFILE).append("\",");
            sb.append("\"query_tensor\":\"").append(VESPA_QUERY_TENSOR).append("\",");
            sb.append("\"id_field\":\"ext_id\",");
            sb.append("\"id_from_match_features\":true,");
            sb.append("\"target_hits_mode\":\"target_hits\",");
            sb.append("\"explore_additional_hits\":").append(exploreAdditional).append(',');
            sb.append("\"vector_encoding\":\"").append(encoding.getValue()).append("\",");
            sb.append("\"score_mode\":\"clamp_zero\",");
            sb.append("\"soft_timeout\":false");
            sb.append("}}}");
            sb.append("],\"minimum_should_match\":1}}");
            if (withAggsAndRescore) {
                sb.append(",\"aggs\":{\"by_category\":{\"terms\":{\"field\":\"category\"}},\"avg_price\":{\"avg\":{\"field\":\"price\"}}},");
                sb.append("\"rescore\":{\"window_size\":50,\"query\":{\"rescore_query\":{\"match\":{\"title\":\"")
                    .append(data.queryRescore()[q])
                    .append("\"}},\"query_weight\":0.7,\"rescore_query_weight\":1.5}}");
            }
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    static String[] buildQdrantKnnPayloads(
        Dataset data,
        int k,
        int hnswEf,
        boolean applyEsOnePctFilter,
        String qdrantFilterJson,
        boolean shardMode
    ) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(8192);
            sb.append("{\"size\":10,\"_source\":[\"title\",\"category\",\"in_stock\",\"price\"],\"query\":");
            if (applyEsOnePctFilter) {
                sb.append("{\"bool\":{\"filter\":");
                appendEsOnePctFilterClauses(sb);
                sb.append(",\"must\":[");
            }
            sb.append("{\"external_knn\":{");
            sb.append("\"provider\":\"qdrant\",");
            sb.append("\"execution_mode\":\"").append(shardMode ? "shard" : "coordinator").append("\",");
            sb.append("\"index\":\"").append(QDRANT_COLLECTION).append("\",");
            sb.append("\"field\":\"embedding\",");
            sb.append("\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"_id\"");
            sb.append(",\"k\":").append(k);
            if (shardMode == false) {
                sb.append(",\"target_index\":\"").append(EXT_KNN_INDEX).append("\"");
            }
            if (qdrantFilterJson != null) {
                sb.append(",\"filter\":\"").append(escapeJsonString(qdrantFilterJson)).append("\"");
            }
            sb.append(",\"metric\":\"cosine\",\"fallback_on_error\":false");
            sb.append(",\"qdrant\":{\"hnsw_ef\":").append(hnswEf).append(",\"exact\":false,\"id_from_point_id\":true}}}");
            if (applyEsOnePctFilter) {
                sb.append("]}}");
            }
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    static String[] buildQdrantHybridPayloads(
        Dataset data,
        int k,
        int hnswEf,
        boolean withAggsAndRescore,
        boolean shardMode
    ) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(4096);
            sb.append("{\"size\":10,\"_source\":[\"title\",\"category\",\"price\"],\"query\":{\"bool\":{\"should\":[");
            sb.append("{\"match\":{\"title\":\"").append(data.queryLexical()[q]).append("\"}},");
            sb.append("{\"external_knn\":{\"provider\":\"qdrant\",\"execution_mode\":\"")
                .append(shardMode ? "shard" : "coordinator")
                .append("\",\"index\":\"")
                .append(QDRANT_COLLECTION)
                .append("\",\"field\":\"embedding\",\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"_id\",\"k\":").append(k);
            if (shardMode == false) {
                sb.append(",\"target_index\":\"").append(EXT_KNN_INDEX).append("\"");
            }
            sb.append(",\"metric\":\"cosine\",\"boost\":2.0,\"fallback_on_error\":false");
            sb.append(",\"qdrant\":{\"hnsw_ef\":").append(hnswEf).append(",\"exact\":false,\"id_from_point_id\":true}}}");
            sb.append("],\"minimum_should_match\":1}}");
            if (withAggsAndRescore) {
                sb.append(",\"aggs\":{\"by_category\":{\"terms\":{\"field\":\"category\"}},\"avg_price\":{\"avg\":{\"field\":\"price\"}}},");
                sb.append("\"rescore\":{\"window_size\":50,\"query\":{\"rescore_query\":{\"match\":{\"title\":\"")
                    .append(data.queryRescore()[q])
                    .append("\"}},\"query_weight\":0.7,\"rescore_query_weight\":1.5}}");
            }
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    static String[] buildMilvusKnnPayloads(
        Dataset data,
        int k,
        int ef,
        boolean applyEsOnePctFilter,
        String milvusFilterExpr,
        boolean shardMode
    ) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(8192);
            sb.append("{\"size\":10,\"_source\":[\"title\",\"category\",\"in_stock\",\"price\"],\"query\":");
            if (applyEsOnePctFilter) {
                sb.append("{\"bool\":{\"filter\":");
                appendEsOnePctFilterClauses(sb);
                sb.append(",\"must\":[");
            }
            sb.append("{\"external_knn\":{");
            sb.append("\"provider\":\"milvus\",");
            sb.append("\"execution_mode\":\"").append(shardMode ? "shard" : "coordinator").append("\",");
            sb.append("\"index\":\"").append(MILVUS_COLLECTION).append("\",");
            sb.append("\"field\":\"embedding\",");
            sb.append("\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"_id\"");
            sb.append(",\"k\":").append(k);
            if (shardMode == false) {
                sb.append(",\"target_index\":\"").append(EXT_KNN_INDEX).append("\"");
            }
            if (milvusFilterExpr != null) {
                sb.append(",\"filter\":\"").append(escapeJsonString(milvusFilterExpr)).append("\"");
            }
            sb.append(",\"metric\":\"cosine\",\"fallback_on_error\":false");
            sb.append(",\"milvus\":{\"ef\":")
                .append(ef)
                .append(",\"consistency_level\":\"Eventually\",\"id_from_primary_key\":true}}}");
            if (applyEsOnePctFilter) {
                sb.append("]}}");
            }
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    static String[] buildMilvusHybridPayloads(
        Dataset data,
        int k,
        int ef,
        boolean withAggsAndRescore,
        boolean shardMode
    ) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(4096);
            sb.append("{\"size\":10,\"_source\":[\"title\",\"category\",\"price\"],\"query\":{\"bool\":{\"should\":[");
            sb.append("{\"match\":{\"title\":\"").append(data.queryLexical()[q]).append("\"}},");
            sb.append("{\"external_knn\":{\"provider\":\"milvus\",\"execution_mode\":\"")
                .append(shardMode ? "shard" : "coordinator")
                .append("\",\"index\":\"")
                .append(MILVUS_COLLECTION)
                .append("\",\"field\":\"embedding\",\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"_id\",\"k\":").append(k);
            if (shardMode == false) {
                sb.append(",\"target_index\":\"").append(EXT_KNN_INDEX).append("\"");
            }
            sb.append(",\"metric\":\"cosine\",\"boost\":2.0,\"fallback_on_error\":false");
            sb.append(",\"milvus\":{\"ef\":")
                .append(ef)
                .append(",\"consistency_level\":\"Eventually\",\"id_from_primary_key\":true}}}");
            sb.append("],\"minimum_should_match\":1}}");
            if (withAggsAndRescore) {
                sb.append(",\"aggs\":{\"by_category\":{\"terms\":{\"field\":\"category\"}},\"avg_price\":{\"avg\":{\"field\":\"price\"}}},");
                sb.append("\"rescore\":{\"window_size\":50,\"query\":{\"rescore_query\":{\"match\":{\"title\":\"")
                    .append(data.queryRescore()[q])
                    .append("\"}},\"query_weight\":0.7,\"rescore_query_weight\":1.5}}");
            }
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    private static void appendHeavyHybridAggsAndRescore(StringBuilder sb, String rescoreQuery, int rescoreWindow) {
        sb.append(",\"aggs\":{\"by_category\":{\"terms\":{\"field\":\"category\"}},")
            .append("\"by_stock\":{\"terms\":{\"field\":\"in_stock\"}},")
            .append("\"avg_price\":{\"avg\":{\"field\":\"price\"}}},");
        sb.append("\"rescore\":{\"window_size\":")
            .append(rescoreWindow)
            .append(",\"query\":{\"rescore_query\":{\"match\":{\"title\":\"")
            .append(rescoreQuery)
            .append("\"}},\"query_weight\":0.7,\"rescore_query_weight\":1.5}}");
    }

    static String[] buildEsHeavyHybridPayloads(Dataset data, int k, int numCandidates, int rescoreWindow, int size) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(8192);
            sb.append("{\"size\":").append(size).append(",\"_source\":[\"title\",\"category\",\"price\"],");
            sb.append("\"query\":{\"bool\":{\"filter\":[{\"term\":{\"category\":\"cat_0\"}}],\"must\":[{\"match\":{\"title\":\"")
                .append(data.queryLexical()[q])
                .append("\"}}]}},");
            sb.append("\"knn\":{\"field\":\"embedding\",\"query_vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"k\":").append(k);
            sb.append(",\"num_candidates\":").append(numCandidates);
            sb.append(",\"filter\":[{\"term\":{\"category\":\"cat_0\"}}],\"boost\":2.0}");
            appendHeavyHybridAggsAndRescore(sb, data.queryRescore()[q], rescoreWindow);
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    static String[] buildRedisHeavyHybridPayloads(
        Dataset data,
        int k,
        int efRuntime,
        String redisFilter,
        String hybridPolicy,
        int rescoreWindow,
        int size
    ) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(8192);
            sb.append("{\"size\":")
                .append(size)
                .append(",\"_source\":[\"title\",\"category\",\"price\"],\"query\":{\"bool\":{\"filter\":[{\"term\":{\"category\":\"cat_0\"}}],\"should\":[");
            sb.append("{\"match\":{\"title\":\"").append(data.queryLexical()[q]).append("\"}},");
            sb.append("{\"external_knn\":{\"provider\":\"redis\",\"execution_mode\":\"coordinator\",\"index\":\"")
                .append(REDIS_FT_INDEX)
                .append("\",\"field\":\"embedding\",\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"_id\",\"k\":").append(k);
            sb.append(",\"target_index\":\"").append(EXT_KNN_10S_INDEX).append("\"");
            sb.append(",\"filter\":\"").append(redisFilter).append("\"");
            sb.append(",\"metric\":\"cosine\",\"boost\":2.0,\"fallback_on_error\":false");
            sb.append(",\"redis\":{\"key_id_prefix\":\"doc:\",\"ef_runtime\":").append(efRuntime);
            if (hybridPolicy != null) {
                sb.append(",\"hybrid_policy\":\"").append(hybridPolicy).append("\"");
            }
            sb.append("}}}],\"minimum_should_match\":1}}");
            appendHeavyHybridAggsAndRescore(sb, data.queryRescore()[q], rescoreWindow);
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    static String[] buildVespaHeavyHybridPayloads(
        Dataset data,
        int k,
        int efSearch,
        String vespaFilter,
        VespaVectorEncoding encoding,
        String vespaIndex,
        int rescoreWindow,
        int size
    ) {
        int qCount = data.queryVectors().length;
        int exploreAdditional = vespaExploreAdditionalHits(k, efSearch);
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(8192);
            sb.append("{\"size\":")
                .append(size)
                .append(",\"_source\":[\"title\",\"category\",\"price\"],\"query\":{\"bool\":{\"filter\":[{\"term\":{\"category\":\"cat_0\"}}],\"should\":[");
            sb.append("{\"match\":{\"title\":\"").append(data.queryLexical()[q]).append("\"}},");
            sb.append("{\"external_knn\":{\"provider\":\"vespa\",\"execution_mode\":\"coordinator\",\"index\":\"")
                .append(vespaIndex)
                .append("\",\"field\":\"embedding\",\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"_id\",\"k\":").append(k);
            sb.append(",\"target_index\":\"").append(EXT_KNN_10S_INDEX).append("\"");
            sb.append(",\"filter\":\"").append(escapeJsonString(vespaFilter)).append("\"");
            sb.append(",\"boost\":2.0,\"fallback_on_error\":false");
            sb.append(",\"vespa\":{");
            sb.append("\"ranking_profile\":\"").append(VESPA_RANK_PROFILE).append("\",");
            sb.append("\"query_tensor\":\"").append(VESPA_QUERY_TENSOR).append("\",");
            sb.append("\"id_field\":\"ext_id\",");
            sb.append("\"id_from_match_features\":true,");
            sb.append("\"target_hits_mode\":\"target_hits\",");
            sb.append("\"explore_additional_hits\":").append(exploreAdditional).append(',');
            sb.append("\"vector_encoding\":\"").append(encoding.getValue()).append("\",");
            sb.append("\"score_mode\":\"clamp_zero\",");
            sb.append("\"soft_timeout\":false");
            sb.append("}}}],\"minimum_should_match\":1}}");
            appendHeavyHybridAggsAndRescore(sb, data.queryRescore()[q], rescoreWindow);
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    static String[] buildQdrantHeavyHybridPayloads(
        Dataset data,
        int k,
        int hnswEf,
        String qdrantFilterJson,
        int rescoreWindow,
        int size
    ) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(8192);
            sb.append("{\"size\":")
                .append(size)
                .append(",\"_source\":[\"title\",\"category\",\"price\"],\"query\":{\"bool\":{\"filter\":[{\"term\":{\"category\":\"cat_0\"}}],\"should\":[");
            sb.append("{\"match\":{\"title\":\"").append(data.queryLexical()[q]).append("\"}},");
            sb.append("{\"external_knn\":{\"provider\":\"qdrant\",\"execution_mode\":\"coordinator\",\"index\":\"")
                .append(QDRANT_COLLECTION)
                .append("\",\"field\":\"embedding\",\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"_id\",\"k\":").append(k);
            sb.append(",\"target_index\":\"").append(EXT_KNN_10S_INDEX).append("\"");
            sb.append(",\"filter\":\"").append(escapeJsonString(qdrantFilterJson)).append("\"");
            sb.append(",\"metric\":\"cosine\",\"boost\":2.0,\"fallback_on_error\":false");
            sb.append(",\"qdrant\":{\"hnsw_ef\":").append(hnswEf).append(",\"exact\":false,\"id_from_point_id\":true}}}");
            sb.append("],\"minimum_should_match\":1}}");
            appendHeavyHybridAggsAndRescore(sb, data.queryRescore()[q], rescoreWindow);
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    static String[] buildMilvusHeavyHybridPayloads(
        Dataset data,
        int k,
        int ef,
        String milvusFilterExpr,
        int rescoreWindow,
        int size
    ) {
        int qCount = data.queryVectors().length;
        String[] payloads = new String[qCount];
        for (int q = 0; q < qCount; q++) {
            StringBuilder sb = new StringBuilder(8192);
            sb.append("{\"size\":")
                .append(size)
                .append(",\"_source\":[\"title\",\"category\",\"price\"],\"query\":{\"bool\":{\"filter\":[{\"term\":{\"category\":\"cat_0\"}}],\"should\":[");
            sb.append("{\"match\":{\"title\":\"").append(data.queryLexical()[q]).append("\"}},");
            sb.append("{\"external_knn\":{\"provider\":\"milvus\",\"execution_mode\":\"coordinator\",\"index\":\"")
                .append(MILVUS_COLLECTION)
                .append("\",\"field\":\"embedding\",\"vector\":");
            appendFloatArrayJson(sb, data.queryVectors()[q]);
            sb.append(",\"id_field\":\"_id\",\"k\":").append(k);
            sb.append(",\"target_index\":\"").append(EXT_KNN_10S_INDEX).append("\"");
            sb.append(",\"filter\":\"").append(escapeJsonString(milvusFilterExpr)).append("\"");
            sb.append(",\"metric\":\"cosine\",\"boost\":2.0,\"fallback_on_error\":false");
            sb.append(",\"milvus\":{\"ef\":")
                .append(ef)
                .append(",\"consistency_level\":\"Eventually\",\"id_from_primary_key\":true}}}");
            sb.append("],\"minimum_should_match\":1}}");
            appendHeavyHybridAggsAndRescore(sb, data.queryRescore()[q], rescoreWindow);
            sb.append("}");
            payloads[q] = sb.toString();
        }
        return payloads;
    }

    @SuppressForbidden(reason = "CLI benchmark tool prints Scenario 7 sanity summary to stdout")
    private static void verifyHeavyHybridSanity(
        HttpClient http,
        List<String> esUrls,
        List<EngineRunSpec> heavySpecs,
        String heavyScenario,
        Dataset data,
        int expectedSize
    ) throws Exception {
        if (data.docVectors().length < 500) {
            return;
        }
        int checked = 0;
        for (EngineRunSpec spec : heavySpecs) {
            String[] payloads = spec.payloads().get(heavyScenario);
            if (payloads == null || payloads.length == 0) {
                continue;
            }
            Map<Integer, Double> hits = parseHitsScores(
                httpSearchAndVerifyNoDegradation(http, esUrls.get(0) + spec.searchPath(), payloads[0])
            );
            if (hits.size() != expectedSize) {
                throw new IllegalStateException(
                    "Scenario 7 Heavy Hybrid expected " + expectedSize + " hits for [" + spec.label() + "], got " + hits.size()
                );
            }
            for (Integer id : hits.keySet()) {
                if ("cat_0".equals(data.categories()[id]) == false) {
                    throw new IllegalStateException(
                        "Scenario 7 Heavy Hybrid leaked non-matching doc id="
                            + id
                            + " for ["
                            + spec.label()
                            + "] (cat="
                            + data.categories()[id]
                            + ")"
                    );
                }
            }
            checked++;
        }
        System.out.printf(
            Locale.ROOT,
            "Verified Scenario 7 Heavy Hybrid 10-shard (k=1000, 10%% filter, size=%d) correctness across %d engine(s).%n",
            expectedSize,
            checked
        );
    }

    private static String escapeJsonString(String raw) {
        return raw.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private record EngineRunSpec(String label, String searchPath, Map<String, String[]> payloads) {}

    private record WorkloadRun(long[] latenciesNs, long elapsedNs) {}

    private static void verifyFilteredSanity(
        HttpClient http,
        List<String> esUrls,
        List<EngineRunSpec> engineSpecs,
        String filteredScenario,
        Dataset data
    ) throws Exception {
        if (data.docVectors().length < 500) {
            return;
        }
        int checked = 0;
        for (EngineRunSpec spec : engineSpecs) {
            String[] payloads = spec.payloads().get(filteredScenario);
            if (payloads == null || payloads.length == 0) {
                continue;
            }
            Map<Integer, Double> hits = parseHitsScores(
                httpSearchAndVerifyNoDegradation(http, esUrls.get(0) + spec.searchPath(), payloads[0])
            );
            if (hits.isEmpty()) {
                throw new IllegalStateException("1% multi-predicate filter returned 0 hits for [" + spec.label() + "]");
            }
            for (Integer id : hits.keySet()) {
                boolean valid = "cat_0".equals(data.categories()[id])
                    && data.inStock()[id]
                    && data.prices()[id] >= FILTER_PRICE_MIN
                    && data.prices()[id] <= FILTER_PRICE_MAX;
                if (valid == false) {
                    throw new IllegalStateException(
                        "1% multi-predicate filter leaked non-matching doc id="
                            + id
                            + " for ["
                            + spec.label()
                            + "] (cat="
                            + data.categories()[id]
                            + ", in_stock="
                            + data.inStock()[id]
                            + ", price="
                            + data.prices()[id]
                            + ")"
                    );
                }
            }
            checked++;
        }
        System.out.printf(Locale.ROOT, "Verified 1%% multi-predicate range filter correctness across %d engine-mode(s).%n", checked);
    }

    private static SSLContext buildSslContextFromPem(Path caCertPath) throws Exception {
        byte[] pemBytes = Files.readAllBytes(caCertPath);
        CertificateFactory cf = CertificateFactory.getInstance("X.509");
        Collection<? extends Certificate> certs = cf.generateCertificates(new ByteArrayInputStream(pemBytes));
        if (certs.isEmpty()) {
            throw new IllegalArgumentException("No X.509 certificates found in --tls-ca-cert=" + caCertPath);
        }
        KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
        ks.load(null, null);
        int idx = 0;
        for (Certificate cert : certs) {
            ks.setCertificateEntry("bench-ca-" + idx++, cert);
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ks);
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, tmf.getTrustManagers(), null);
        return ctx;
    }

    private static final class LiveWriteDriver implements AutoCloseable {
        private final AtomicBoolean running;
        private final AtomicLong totalWritten;
        private final long startNanos;
        private final AtomicReference<Throwable> failure;
        private final Thread workerThread;

        private LiveWriteDriver(
            AtomicBoolean running,
            AtomicLong totalWritten,
            long startNanos,
            AtomicReference<Throwable> failure,
            Thread workerThread
        ) {
            this.running = running;
            this.totalWritten = totalWritten;
            this.startNanos = startNanos;
            this.failure = failure;
            this.workerThread = workerThread;
        }

        long totalDocsWritten() {
            return totalWritten.get();
        }

        double achievedWritesPerSec() {
            double elapsedSec = Math.max(1e-6, (System.nanoTime() - startNanos) / 1_000_000_000.0);
            return totalWritten.get() / elapsedSec;
        }

        void checkHealthy() throws Exception {
            Throwable err = failure.get();
            if (err != null) {
                if (err instanceof Exception ex) {
                    throw ex;
                }
                throw new IllegalStateException("Live background writer failed", err);
            }
        }

        @Override
        public void close() {
            running.set(false);
            workerThread.interrupt();
            try {
                workerThread.join(10_000L);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }

        static LiveWriteDriver start(
            HttpClient http,
            HttpClient vespaHttp,
            List<String> esUrls,
            Config cfg,
            Dataset data,
            int[] docEsShard,
            boolean redisClusterMode
        ) {
            AtomicBoolean running = new AtomicBoolean(true);
            AtomicLong totalWritten = new AtomicLong(0);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            long startNanos = System.nanoTime();
            int rate = Math.max(1, cfg.liveWriteRate());
            int batchSize = Math.max(1, Math.min(6, Math.max(1, rate / 10)));
            long intervalNs = Math.max(10_000_000L, (1_000_000_000L * batchSize) / rate);
            int writePoolSize = Math.min(10_000, data.docVectors().length);

            Thread t = new Thread(() -> {
                Socket[] redisSockets = null;
                BufferedOutputStream[] redisOuts = null;
                BufferedInputStream[] redisIns = null;
                int[] clusterSlotToMaster = null;
                Map<String, Integer> endpointKeyToIdx = new HashMap<>();
                try {
                    if (cfg.enableRedis()) {
                        int rn = cfg.redisNodes().size();
                        redisSockets = new Socket[rn];
                        redisOuts = new BufferedOutputStream[rn];
                        redisIns = new BufferedInputStream[rn];
                        Map<String, Integer> nodeIdToIdx = new HashMap<>();
                        for (int i = 0; i < rn; i++) {
                            RedisEndpoint ep = cfg.redisNodes().get(i);
                            endpointKeyToIdx.put(ep.host() + ":" + ep.port(), i);
                            redisSockets[i] = openRedisSocket(ep, 15_000);
                            redisOuts[i] = new BufferedOutputStream(redisSockets[i].getOutputStream(), 1 << 16);
                            redisIns[i] = new BufferedInputStream(redisSockets[i].getInputStream(), 1 << 16);
                            if (redisClusterMode && rn > 1) {
                                Object myId = sendSyncRedis(redisOuts[i], redisIns[i], ascii("CLUSTER"), ascii("MYID"));
                                if (myId instanceof RespError err) {
                                    throw new IllegalStateException("Live writer CLUSTER MYID failed: " + err.message());
                                }
                                nodeIdToIdx.put(respToString(myId).trim(), i);
                            }
                        }
                        if (redisClusterMode && rn > 1) {
                            clusterSlotToMaster = new int[16384];
                            Arrays.fill(clusterSlotToMaster, -1);
                            Object slotsObj = sendSyncRedis(redisOuts[0], redisIns[0], ascii("CLUSTER"), ascii("SLOTS"));
                            if (!(slotsObj instanceof List<?> ranges) || ranges.isEmpty()) {
                                throw new IllegalStateException("Live writer unexpected CLUSTER SLOTS reply: " + slotsObj);
                            }
                            for (Object rangeObj : ranges) {
                                List<?> range = (List<?>) rangeObj;
                                int startSlot = ((Number) range.get(0)).intValue();
                                int endSlot = ((Number) range.get(1)).intValue();
                                List<?> masterInfo = (List<?>) range.get(2);
                                String masterNodeId = respToString(masterInfo.get(2)).trim();
                                Integer masterIdx = nodeIdToIdx.get(masterNodeId);
                                if (masterIdx != null) {
                                    for (int s = startSlot; s <= endSlot; s++) {
                                        clusterSlotToMaster[s] = masterIdx;
                                    }
                                }
                            }
                        }
                    }

                    long seq = 0;
                    long batchCount = 0;
                    StringBuilder esSb = new StringBuilder(batchSize * (cfg.enableEs() ? 8192 : 256));
                    float[] perturbed = new float[cfg.dims()];

                    while (running.get()) {
                        long tickStart = System.nanoTime();
                        esSb.setLength(0);
                        int[] batchIds = new int[batchSize];
                        double[] batchPrices = new double[batchSize];
                        String[] batchTitles = new String[batchSize];
                        float[][] batchVecs = new float[batchSize][];

                        for (int b = 0; b < batchSize; b++) {
                            int docId = (int) (seq % writePoolSize);
                            int rev = (int) ((seq / writePoolSize) + 1);
                            seq++;
                            batchIds[b] = docId;
                            // Keep price within same 100..300 bucket boundary (+/- 0.05) while mutating field value
                            batchPrices[b] = Math.round((data.prices()[docId] + 0.01 * (rev % 5)) * 100.0) / 100.0;
                            batchTitles[b] = data.titles()[docId] + " r" + rev;
                            float[] orig = data.docVectors()[docId];
                            System.arraycopy(orig, 0, perturbed, 0, orig.length);
                            // Tiny deterministic perturbation so HNSW performs real graph update while preserving semantics
                            perturbed[rev % orig.length] += 0.002f;
                            normalizeInPlace(perturbed);
                            batchVecs[b] = Arrays.copyOf(perturbed, perturbed.length);

                            if (cfg.enableEs()) {
                                appendEsBulkDoc(
                                    esSb,
                                    ES_KNN_INDEX,
                                    docId,
                                    batchTitles[b],
                                    data.categories()[docId],
                                    data.inStock()[docId],
                                    batchPrices[b],
                                    batchVecs[b]
                                );
                            }
                            if (cfg.anyExternal()) {
                                appendEsBulkDoc(
                                    esSb,
                                    EXT_KNN_INDEX,
                                    docId,
                                    batchTitles[b],
                                    data.categories()[docId],
                                    data.inStock()[docId],
                                    batchPrices[b],
                                    null
                                );
                            }
                        }

                        // 1. Write batch to Elasticsearch (full vector doc for ES Native; vector-less doc for external_knn)
                        String esUrl = esUrls.get((int) (batchCount % esUrls.size())) + "/_bulk";
                        String esResp = httpRequest(http, "POST", esUrl, esSb.toString(), false);
                        if (esResp.contains("\"errors\":true")) {
                            throw new IllegalStateException("Live ES bulk upsert failed: " + esResp.substring(0, Math.min(300, esResp.length())));
                        }

                        // 2. Write batch to active external vector backend
                        if (cfg.enableRedis()) {
                            int rn = cfg.redisNodes().size();
                            int[] perNodeCount = new int[rn];
                            List<List<Integer>> perNodeBatchIndices = new ArrayList<>(rn);
                            for (int n = 0; n < rn; n++) {
                                perNodeBatchIndices.add(new ArrayList<>());
                            }
                            byte[] hsetCmd = ascii("HSET");
                            byte[] extIdKey = ascii("ext_id");
                            byte[] catKey = ascii("category");
                            byte[] stockKey = ascii("in_stock");
                            byte[] priceKey = ascii("price");
                            byte[] embKey = ascii("embedding");
                            byte[] trueBytes = ascii("true");
                            byte[] falseBytes = ascii("false");
                            for (int b = 0; b < batchSize; b++) {
                                int docId = batchIds[b];
                                String idStr = Integer.toString(docId);
                                int shard;
                                if (rn == 1) {
                                    shard = 0;
                                } else if (clusterSlotToMaster != null) {
                                    int mapped = clusterSlotToMaster[redisClusterHashSlot("doc:" + idStr)];
                                    shard = mapped >= 0 ? mapped : (docId % rn);
                                } else if (docEsShard != null && rn == cfg.shards()) {
                                    shard = docEsShard[docId];
                                } else {
                                    shard = Math.floorMod(redisClusterHashSlot("doc:" + idStr), rn);
                                }
                                writeRespCommand(
                                    redisOuts[shard],
                                    hsetCmd,
                                    ascii("doc:" + idStr),
                                    extIdKey,
                                    ascii(idStr),
                                    catKey,
                                    ascii(data.categories()[docId]),
                                    stockKey,
                                    data.inStock()[docId] ? trueBytes : falseBytes,
                                    priceKey,
                                    ascii(Double.toString(batchPrices[b])),
                                    embKey,
                                    encodeFloatVectorLittleEndian(batchVecs[b])
                                );
                                perNodeCount[shard]++;
                                perNodeBatchIndices.get(shard).add(b);
                            }
                            for (int n = 0; n < rn; n++) {
                                if (perNodeCount[n] > 0) {
                                    redisOuts[n].flush();
                                    for (int r = 0; r < perNodeCount[n]; r++) {
                                        Object reply = readRespValue(redisIns[n]);
                                        if (reply instanceof RespError err) {
                                            String msg = err.message();
                                            if (redisClusterMode && msg.startsWith("MOVED ")) {
                                                String[] parts = msg.split(" ");
                                                int slot = Integer.parseInt(parts[1]);
                                                Integer targetIdx = endpointKeyToIdx.get(parts[2]);
                                                if (targetIdx != null) {
                                                    if (clusterSlotToMaster != null && slot >= 0 && slot < clusterSlotToMaster.length) {
                                                        clusterSlotToMaster[slot] = targetIdx;
                                                    }
                                                    int b = perNodeBatchIndices.get(n).get(r);
                                                    int docId = batchIds[b];
                                                    String idStr = Integer.toString(docId);
                                                    Object retry = sendSyncRedis(
                                                        redisOuts[targetIdx],
                                                        redisIns[targetIdx],
                                                        hsetCmd,
                                                        ascii("doc:" + idStr),
                                                        extIdKey,
                                                        ascii(idStr),
                                                        catKey,
                                                        ascii(data.categories()[docId]),
                                                        stockKey,
                                                        data.inStock()[docId] ? trueBytes : falseBytes,
                                                        priceKey,
                                                        ascii(Double.toString(batchPrices[b])),
                                                        embKey,
                                                        encodeFloatVectorLittleEndian(batchVecs[b])
                                                    );
                                                    if (retry instanceof RespError retryErr) {
                                                        throw new IllegalStateException("Live Redis HSET redirect failed: " + retryErr.message());
                                                    }
                                                    continue;
                                                }
                                            }
                                            throw new IllegalStateException("Live Redis HSET failed: " + msg);
                                        }
                                    }
                                }
                            }
                        }
                        if (cfg.enableQdrant()) {
                            int qn = cfg.qdrantUrls().size();
                            StringBuilder[] perNode = new StringBuilder[qn];
                            for (int b = 0; b < batchSize; b++) {
                                int docId = batchIds[b];
                                int shard = (docEsShard != null && qn == cfg.shards()) ? docEsShard[docId] : (docId % qn);
                                if (perNode[shard] == null) {
                                    perNode[shard] = new StringBuilder(8192).append("{\"points\":[");
                                } else {
                                    perNode[shard].append(',');
                                }
                                perNode[shard].append("{\"id\":").append(docId).append(",\"vector\":{\"embedding\":");
                                appendFloatArrayJson(perNode[shard], batchVecs[b]);
                                perNode[shard].append("},\"payload\":{\"ext_id\":")
                                    .append(docId)
                                    .append(",\"category\":\"")
                                    .append(data.categories()[docId])
                                    .append("\",\"in_stock\":")
                                    .append(data.inStock()[docId])
                                    .append(",\"price\":")
                                    .append(batchPrices[b])
                                    .append("}}");
                            }
                            List<CompletableFuture<Void>> qFuts = new ArrayList<>(qn);
                            for (int n = 0; n < qn; n++) {
                                if (perNode[n] != null) {
                                    perNode[n].append("]}");
                                    final String url = cfg.qdrantUrls().get(n) + "/collections/" + QDRANT_COLLECTION + "/points?wait=true";
                                    final String body = perNode[n].toString();
                                    qFuts.add(CompletableFuture.runAsync(() -> {
                                        try {
                                            httpRequest(http, "PUT", url, body, false);
                                        } catch (Exception ex) {
                                            throw new java.util.concurrent.CompletionException(ex);
                                        }
                                    }));
                                }
                            }
                            CompletableFuture.allOf(qFuts.toArray(new CompletableFuture<?>[0])).join();
                        }
                        if (cfg.enableMilvus()) {
                            int mn = cfg.milvusUrls().size();
                            StringBuilder[] perNode = new StringBuilder[mn];
                            for (int b = 0; b < batchSize; b++) {
                                int docId = batchIds[b];
                                int shard = (docEsShard != null && mn == cfg.shards()) ? docEsShard[docId] : (docId % mn);
                                if (perNode[shard] == null) {
                                    perNode[shard] = new StringBuilder(8192)
                                        .append("{\"collectionName\":\"")
                                        .append(MILVUS_COLLECTION)
                                        .append("\",\"data\":[");
                                } else {
                                    perNode[shard].append(',');
                                }
                                perNode[shard].append("{\"ext_id\":")
                                    .append(docId)
                                    .append(",\"category\":\"")
                                    .append(data.categories()[docId])
                                    .append("\",\"in_stock\":")
                                    .append(data.inStock()[docId])
                                    .append(",\"price\":")
                                    .append(batchPrices[b])
                                    .append(",\"embedding\":");
                                appendFloatArrayJson(perNode[shard], batchVecs[b]);
                                perNode[shard].append('}');
                            }
                            List<CompletableFuture<Void>> mFuts = new ArrayList<>(mn);
                            for (int n = 0; n < mn; n++) {
                                if (perNode[n] != null) {
                                    perNode[n].append("]}");
                                    final String url = cfg.milvusUrls().get(n) + "/v2/vectordb/entities/upsert";
                                    final String body = perNode[n].toString();
                                    mFuts.add(CompletableFuture.runAsync(() -> {
                                        try {
                                            milvusPostJson(http, url, body);
                                        } catch (Exception ex) {
                                            throw new java.util.concurrent.CompletionException(ex);
                                        }
                                    }));
                                }
                            }
                            CompletableFuture.allOf(mFuts.toArray(new CompletableFuture<?>[0])).join();
                        }
                        if (cfg.enableVespa()) {
                            boolean shardAligned = cfg.vespaShardAligned() && docEsShard != null;
                            List<CompletableFuture<Void>> futs = new ArrayList<>(batchSize);
                            for (int b = 0; b < batchSize; b++) {
                                int docId = batchIds[b];
                                String baseUrl;
                                String schemaName;
                                if (shardAligned) {
                                    int shard = docEsShard[docId];
                                    baseUrl = cfg.vespaUrls().get(shard % cfg.vespaUrls().size());
                                    schemaName = VESPA_SCHEMA + "_" + shard;
                                } else {
                                    baseUrl = cfg.vespaUrls().get(docId % cfg.vespaUrls().size());
                                    schemaName = VESPA_SCHEMA;
                                }
                                String docUrl = baseUrl + "/document/v1/" + VESPA_NAMESPACE + "/" + schemaName + "/docid/" + docId;
                                String payload = buildVespaFeedDocJson(
                                    docId,
                                    data.categories()[docId],
                                    data.inStock()[docId],
                                    batchPrices[b],
                                    batchVecs[b]
                                );
                                futs.add(sendVespaFeedWithRetry(vespaHttp, docUrl, payload, 0));
                            }
                            CompletableFuture.allOf(futs.toArray(new CompletableFuture<?>[0])).join();
                        }

                        totalWritten.addAndGet(batchSize);
                        batchCount++;

                        long elapsedNs = System.nanoTime() - tickStart;
                        long sleepMs = (intervalNs - elapsedNs) / 1_000_000L;
                        if (sleepMs > 0 && running.get()) {
                            Thread.sleep(sleepMs);
                        }
                    }
                } catch (InterruptedException ie) {
                    if (running.get()) {
                        failure.compareAndSet(null, ie);
                    }
                } catch (Throwable ex) {
                    if (running.get()) {
                        failure.compareAndSet(null, ex);
                    }
                } finally {
                    if (redisSockets != null) {
                        for (Socket s : redisSockets) {
                            if (s != null) {
                                try {
                                    s.close();
                                } catch (IOException ignored) {}
                            }
                        }
                    }
                }
            }, "bench-live-writer");
            t.setDaemon(true);
            t.start();
            return new LiveWriteDriver(running, totalWritten, startNanos, failure, t);
        }
    }

    private static LatencyStats measureWorkload(
        String scenario,
        String engine,
        HttpClient http,
        List<String> esUrls,
        String searchPath,
        String[] bodies,
        int concurrency,
        int minRequests,
        double minDurationSec
    ) throws Exception {
        WorkloadRun run = runWorkloadTimed(http, esUrls, searchPath, bodies, concurrency, minRequests, minDurationSec, engine);
        long[] latenciesNs = run.latenciesNs();
        long elapsedNs = run.elapsedNs();

        Arrays.sort(latenciesNs);
        double sumNs = 0.0;
        for (long l : latenciesNs) {
            sumNs += l;
        }
        double elapsedSec = nanosToSec(elapsedNs);
        double qps = latenciesNs.length / elapsedSec;
        double avgMs = (sumNs / latenciesNs.length) / 1_000_000.0;
        double p50Ms = percentileMs(latenciesNs, 0.50);
        double p95Ms = percentileMs(latenciesNs, 0.95);
        double p99Ms = percentileMs(latenciesNs, 0.99);
        double maxMs = latenciesNs[latenciesNs.length - 1] / 1_000_000.0;

        return new LatencyStats(scenario, engine, concurrency, latenciesNs.length, elapsedSec, qps, avgMs, p50Ms, p95Ms, p99Ms, maxMs);
    }

    private static long[] runWorkload(
        HttpClient http,
        List<String> esUrls,
        String searchPath,
        String[] bodies,
        int concurrency,
        int totalRequests,
        String engine
    ) throws Exception {
        if (totalRequests <= 0) {
            return new long[0];
        }
        return runWorkloadTimed(http, esUrls, searchPath, bodies, concurrency, totalRequests, 0.0, engine).latenciesNs();
    }

    private static WorkloadRun runWorkloadTimed(
        HttpClient http,
        List<String> esUrls,
        String searchPath,
        String[] bodies,
        int concurrency,
        int minRequests,
        double minDurationSec,
        String engine
    ) throws Exception {
        long minDurationNs = (long) (minDurationSec * 1_000_000_000.0);
        AtomicInteger cursor = new AtomicInteger(0);
        URI[] uris = new URI[esUrls.size()];
        for (int i = 0; i < esUrls.size(); i++) {
            uris[i] = URI.create(esUrls.get(i) + searchPath);
        }

        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        AtomicLong startNs = new AtomicLong();
        AtomicLong endNs = new AtomicLong();
        CyclicBarrier startBarrier = new CyclicBarrier(concurrency, () -> startNs.set(System.nanoTime()));
        long[][] perWorker = new long[concurrency][];
        int[] perWorkerLen = new int[concurrency];
        try {
            List<Callable<Void>> workers = new ArrayList<>(concurrency);
            for (int w = 0; w < concurrency; w++) {
                final int workerIdx = w;
                workers.add(() -> {
                    long[] local = new long[Math.max(64, (minRequests / Math.max(1, concurrency)) * 2 + 64)];
                    int localLen = 0;
                    startBarrier.await(30, TimeUnit.SECONDS);
                    while (true) {
                        int idx = cursor.getAndIncrement();
                        if (idx >= minRequests && (minDurationNs <= 0L || (System.nanoTime() - startNs.get()) >= minDurationNs)) {
                            perWorker[workerIdx] = local;
                            perWorkerLen[workerIdx] = localLen;
                            return null;
                        }
                        String body = bodies[idx % bodies.length];
                        HttpRequest req = HttpRequest.newBuilder(uris[idx % uris.length])
                            .timeout(Duration.ofSeconds(15))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                            .build();
                        long t0 = System.nanoTime();
                        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                        long dt = System.nanoTime() - t0;
                        if (resp.statusCode() != 200) {
                            throw new IllegalStateException(
                                engine + " search returned HTTP " + resp.statusCode() + ": " + resp.body()
                            );
                        }
                        if (resp.headers().firstValue(ExternalKnnService.DEGRADED_HEADER).isPresent()) {
                            throw new IllegalStateException(
                                "Unexpected "
                                    + ExternalKnnService.DEGRADED_HEADER
                                    + " header in benchmark response ("
                                    + engine
                                    + "): "
                                    + resp.headers().allValues(ExternalKnnService.DEGRADED_REASON_HEADER)
                            );
                        }
                        verifySearchResponseHealthy(resp.body(), engine);
                        if (localLen == local.length) {
                            local = Arrays.copyOf(local, local.length * 2);
                        }
                        local[localLen++] = dt;
                    }
                });
            }
            List<Future<Void>> futures = pool.invokeAll(workers);
            endNs.set(System.nanoTime());
            for (Future<Void> f : futures) {
                f.get();
            }
        } finally {
            pool.shutdown();
            if (pool.awaitTermination(5, TimeUnit.SECONDS) == false) {
                pool.shutdownNow();
            }
        }
        int totalLen = 0;
        for (int len : perWorkerLen) {
            totalLen += len;
        }
        long[] latencies = new long[totalLen];
        int pos = 0;
        for (int w = 0; w < concurrency; w++) {
            if (perWorkerLen[w] > 0) {
                System.arraycopy(perWorker[w], 0, latencies, pos, perWorkerLen[w]);
                pos += perWorkerLen[w];
            }
        }
        return new WorkloadRun(latencies, Math.max(1L, endNs.get() - startNs.get()));
    }

    static void verifySearchResponseHealthy(String respBody, String engine) throws IOException {
        boolean timedOut = false;
        boolean sawShardsFailedZero = false;
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, respBody)) {
            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                throw new IllegalStateException("Non-object search response (" + engine + "): " + respBody);
            }
            String field = null;
            while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
                XContentParser.Token token = parser.currentToken();
                if (token == XContentParser.Token.FIELD_NAME) {
                    field = parser.currentName();
                } else if ("timed_out".equals(field) && token == XContentParser.Token.VALUE_BOOLEAN) {
                    timedOut = parser.booleanValue();
                } else if ("_shards".equals(field) && token == XContentParser.Token.START_OBJECT) {
                    String shardField = null;
                    while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
                        XContentParser.Token st = parser.currentToken();
                        if (st == XContentParser.Token.FIELD_NAME) {
                            shardField = parser.currentName();
                        } else if ("failed".equals(shardField) && st == XContentParser.Token.VALUE_NUMBER) {
                            sawShardsFailedZero = parser.intValue() == 0;
                        } else if (st == XContentParser.Token.START_OBJECT || st == XContentParser.Token.START_ARRAY) {
                            parser.skipChildren();
                        }
                    }
                    // _shards and timed_out always precede hits in ES responses; stop early once both checked
                    break;
                } else if (token == XContentParser.Token.START_OBJECT || token == XContentParser.Token.START_ARRAY) {
                    parser.skipChildren();
                }
            }
        }
        if (timedOut || sawShardsFailedZero == false) {
            throw new IllegalStateException("Degraded, failed-shard, or timed-out search response (" + engine + "): " + respBody);
        }
    }

    private static double percentileMs(long[] sortedNs, double p) {
        int idx = Math.min(sortedNs.length - 1, Math.max(0, (int) Math.ceil(p * sortedNs.length) - 1));
        return sortedNs[idx] / 1_000_000.0;
    }

    private static void waitForEsGreen(HttpClient http, List<String> esUrls) throws Exception {
        String waitNodes = esUrls.size() > 1 ? "&wait_for_nodes=ge(" + esUrls.size() + ")" : "";
        httpRequest(http, "GET", esUrls.get(0) + "/_cluster/health?wait_for_status=green" + waitNodes + "&timeout=60s", null, false);
    }

    private static long fetchStoreSizeBytes(HttpClient http, String esBaseUrl, String indexName) throws Exception {
        String json = httpRequest(http, "GET", esBaseUrl + "/" + indexName + "/_stats/store", null, false);
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            Map<String, Object> root = parser.map();
            @SuppressWarnings("unchecked")
            Map<String, Object> all = (Map<String, Object>) root.get("_all");
            @SuppressWarnings("unchecked")
            Map<String, Object> total = (Map<String, Object>) all.get("total");
            @SuppressWarnings("unchecked")
            Map<String, Object> store = (Map<String, Object>) total.get("store");
            return ((Number) store.get("size_in_bytes")).longValue();
        }
    }

    private static String httpSearchAndVerifyNoDegradation(HttpClient http, String url, String body) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
            .timeout(Duration.ofSeconds(30))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
            .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() != 200) {
            throw new IllegalStateException("POST " + url + " failed (" + resp.statusCode() + "): " + resp.body());
        }
        if (resp.headers().firstValue(ExternalKnnService.DEGRADED_HEADER).isPresent()) {
            throw new IllegalStateException(
                "Unexpected "
                    + ExternalKnnService.DEGRADED_HEADER
                    + " header during recall verification: "
                    + resp.headers().allValues(ExternalKnnService.DEGRADED_REASON_HEADER)
            );
        }
        return resp.body();
    }

    private static String httpRequest(HttpClient http, String method, String url, String body, boolean ignore404) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofMinutes(15));
        if (body != null) {
            builder.header("Content-Type", "application/json");
            builder.method(method, HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        } else {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        }
        HttpResponse<String> resp = http.send(builder.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() == 404 && ignore404) {
            return resp.body();
        }
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException(method + " " + url + " failed (" + resp.statusCode() + "): " + resp.body());
        }
        return resp.body();
    }

    private static void appendFloatArrayJson(StringBuilder sb, float[] arr) {
        sb.append('[');
        for (int i = 0; i < arr.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(arr[i]);
        }
        sb.append(']');
    }

    private static byte[] ascii(String s) {
        return s.getBytes(StandardCharsets.US_ASCII);
    }

    private static double nanosToSec(long ns) {
        return ns / 1_000_000_000.0;
    }

    private static String humanBytes(long bytes) {
        if (bytes < 1024L) {
            return bytes + " B";
        }
        double mb = bytes / (1024.0 * 1024.0);
        if (mb < 1024.0) {
            return String.format(Locale.ROOT, "%.2f MiB", mb);
        }
        return String.format(Locale.ROOT, "%.2f GiB", mb / 1024.0);
    }

    @SuppressForbidden(reason = "CLI benchmark tool writes formatted summary to stdout")
    private static void printBanner(Config cfg) {
        System.out.println("========================================================================================================");
        System.out.printf(
            Locale.ROOT,
            "  LOCAL APPLES-TO-APPLES BENCHMARK: %s%n",
            String.join(" vs ", cfg.enabledEngineNames())
        );
        System.out.println("========================================================================================================");
        System.out.printf(
            Locale.ROOT,
            "  Dataset         : %,d docs | %dd FLOAT32 | %d Gaussian clusters | COSINE similarity%n",
            cfg.docs(),
            cfg.dims(),
            cfg.clusters()
        );
        System.out.printf(
            Locale.ROOT,
            "  HNSW Parity     : M=%d | ef_construction=%d | ef_search=%d (ES num_candidates == Redis EF_RUNTIME == Vespa == Qdrant hnsw_ef == Milvus ef)%n",
            cfg.hnswM(),
            cfg.efConstruction(),
            cfg.efSearch()
        );
        int esNodeCount = Math.max(1, cfg.externalEsUrls().size());
        StringBuilder topo = new StringBuilder();
        topo.append(esNodeCount)
            .append(" ES node(s) x ")
            .append(cfg.shards())
            .append(" shard(s) (")
            .append(cfg.forceMerge() ? "1 seg/shard" : "multi-seg")
            .append(", ")
            .append(cfg.esProcessors())
            .append(" CPU/node)");
        if (cfg.enableRedis()) {
            topo.append(" | ").append(cfg.redisNodes().size()).append(" Redis shard(s)");
        }
        if (cfg.enableVespa()) {
            topo.append(" | ")
                .append(cfg.vespaUrls().size())
                .append(" Vespa node(s) (encoding=")
                .append(cfg.vespaVectorEncoding().getValue())
                .append(')');
        }
        if (cfg.enableQdrant()) {
            topo.append(" | ").append(cfg.qdrantUrls().size()).append(" Qdrant shard(s)");
        }
        if (cfg.enableMilvus()) {
            topo.append(" | ").append(cfg.milvusUrls().size()).append(" Milvus shard(s)");
        }
        System.out.printf(Locale.ROOT, "  Topology        : %s%n", topo);
        if (cfg.cpuPinInfo() != null && cfg.cpuPinInfo().isBlank() == false) {
            System.out.printf(Locale.ROOT, "  CPU Pinning     : %s%n", cfg.cpuPinInfo());
        }
        System.out.printf(
            Locale.ROOT,
            "  Load Config     : warmup=%d | measure=%d reqs/cell | concurrency=%s | live_writes=%d/s | tls=%s%n",
            cfg.warmupIters(),
            cfg.measureIters(),
            Arrays.toString(cfg.concurrencies()),
            cfg.liveWriteRate(),
            cfg.tlsCaCert() != null
        );
        System.out.println("========================================================================================================");
    }

    @SuppressForbidden(reason = "CLI benchmark tool writes index & footprint summary to stdout")
    private static void printIndexSummary(Config cfg, IndexStats s) {
        System.out.println();
        System.out.println("--- Indexing & Footprint Summary ---");
        if (cfg.enableEs()) {
            System.out.printf(
                Locale.ROOT,
                "  %-32s : index=%.2fs | forcemerge(1seg)=%.2fs | ES disk=%s%n",
                "ES Native KNN (" + ES_KNN_INDEX + ")",
                s.esKnnIndexSec(),
                s.esKnnForceMergeSec(),
                humanBytes(s.esKnnStoreBytes())
            );
        }
        if (cfg.anyExternal()) {
            System.out.printf(
                Locale.ROOT,
                "  %-32s : index=%.2fs | forcemerge(1seg)=%.2fs | ES disk=%s%n",
                "ES external_knn (" + EXT_KNN_INDEX + ")",
                s.esExtIndexSec(),
                s.esExtForceMergeSec(),
                humanBytes(s.esExtStoreBytes())
            );
        }
        if (cfg.enableRedis()) {
            System.out.printf(
                Locale.ROOT,
                "  %-32s : index=%.2fs | Redis used_mem=%s | Redis RSS=%s%n",
                "Redis HNSW (" + REDIS_FT_INDEX + ")",
                s.redisIndexSec(),
                humanBytes(s.redisUsedMemoryBytes()),
                humanBytes(s.redisRssMemoryBytes())
            );
        }
        if (cfg.enableVespa()) {
            System.out.printf(
                Locale.ROOT,
                "  %-32s : deploy=%.2fs | feed=%.2fs | Vespa proton used=%s | allocated=%s%n",
                "Vespa HNSW (" + VESPA_SCHEMA + ")",
                s.vespaDeploySec(),
                s.vespaIndexSec(),
                s.vespaUsedMemoryBytes() > 0 ? humanBytes(s.vespaUsedMemoryBytes()) : "n/a",
                s.vespaAllocatedMemoryBytes() > 0 ? humanBytes(s.vespaAllocatedMemoryBytes()) : "n/a"
            );
        }
        if (cfg.enableQdrant()) {
            System.out.printf(
                Locale.ROOT,
                "  %-32s : index=%.2fs | Qdrant allocated=%s | Qdrant RSS=%s%n",
                "Qdrant HNSW (" + QDRANT_COLLECTION + ")",
                s.qdrantIndexSec(),
                s.qdrantUsedMemoryBytes() > 0 ? humanBytes(s.qdrantUsedMemoryBytes()) : "n/a",
                s.qdrantRssMemoryBytes() > 0 ? humanBytes(s.qdrantRssMemoryBytes()) : "n/a"
            );
        }
        if (cfg.enableMilvus()) {
            System.out.printf(
                Locale.ROOT,
                "  %-32s : index=%.2fs | Milvus Go alloc=%s | Milvus RSS=%s%n",
                "Milvus HNSW (" + MILVUS_COLLECTION + ")",
                s.milvusIndexSec(),
                s.milvusUsedMemoryBytes() > 0 ? humanBytes(s.milvusUsedMemoryBytes()) : "n/a",
                s.milvusRssMemoryBytes() > 0 ? humanBytes(s.milvusRssMemoryBytes()) : "n/a"
            );
        }
    }

    @SuppressForbidden(reason = "CLI benchmark tool writes recall & score parity summary to stdout")
    private static void printRecallSummary(Config cfg, RecallReport r, int sample) {
        System.out.println();
        System.out.printf(Locale.ROOT, "--- Exact Ground-Truth Recall@10 & Score Parity (%d unseen queries) ---%n", sample);
        if (r.byEngine().isEmpty() == false) {
            for (Map.Entry<String, EngineRecall> entry : r.byEngine().entrySet()) {
                String label = entry.getKey();
                EngineRecall er = entry.getValue();
                if (cfg.isEsEngineLabel(label)) {
                    System.out.printf(
                        Locale.ROOT,
                        "  %-16s Recall@10 : %.4f (%.2f%%)%n",
                        label,
                        er.recallAt10(),
                        er.recallAt10() * 100.0
                    );
                } else {
                    System.out.printf(
                        Locale.ROOT,
                        "  %-16s Recall@10 : %.4f (%.2f%%) | max |delta| = %.2e across %d overlapping hits%n",
                        label,
                        er.recallAt10(),
                        er.recallAt10() * 100.0,
                        er.maxScoreDelta(),
                        er.overlappingPairs()
                    );
                }
            }
            return;
        }
        if (cfg.enableEs()) {
            System.out.printf(Locale.ROOT, "  ES Native KNN Recall@10  : %.4f (%.2f%%)%n", r.esRecallAt10(), r.esRecallAt10() * 100.0);
        }
    }

    @SuppressForbidden(reason = "CLI benchmark tool writes comparison table to stdout")
    private static void printComparisonTable(Config cfg, List<LatencyStats> results) {
        System.out.println();
        System.out.println("--- Search Performance Results (Lower latency / Higher QPS is better) ---");
        System.out.println(
            "| Scenario | Conc | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | QPS Ratio (vs ES baseline) |"
        );
        System.out.println("|---|---:|---|---:|---:|---:|---:|---:|---:|---:|");

        Map<String, Double> esQpsByKey = new HashMap<>();
        for (LatencyStats st : results) {
            if (cfg.isEsEngineLabel(st.engine())) {
                String modeSuffix = st.engine().endsWith("_shard") ? "#shard" : "#coord";
                esQpsByKey.put(st.scenario() + "#" + st.concurrency() + modeSuffix, st.qps());
            }
        }
        for (LatencyStats st : results) {
            String ratioStr = "-";
            if (cfg.isEsEngineLabel(st.engine()) == false) {
                String modeSuffix = st.engine().endsWith("_shard") ? "#shard" : "#coord";
                Double esQps = esQpsByKey.get(st.scenario() + "#" + st.concurrency() + modeSuffix);
                if (esQps == null) {
                    esQps = esQpsByKey.get(st.scenario() + "#" + st.concurrency() + "#coord");
                }
                if (esQps != null && esQps > 0.0) {
                    ratioStr = String.format(Locale.ROOT, "%.2fx", st.qps() / esQps);
                }
            }
            System.out.printf(
                Locale.ROOT,
                "| %s | %d | %s | %.1f | %.2f | %.2f | %.2f | %.2f | %.2f | %s |%n",
                st.scenario(),
                st.concurrency(),
                st.engine(),
                st.qps(),
                st.avgMs(),
                st.p50Ms(),
                st.p95Ms(),
                st.p99Ms(),
                st.maxMs(),
                ratioStr
            );
        }
    }

    private static void writeJsonReport(
        Config cfg,
        IndexStats idx,
        RecallReport recall,
        List<LatencyStats> results,
        double liveWriteAchievedWps
    ) throws IOException {
        Path parent = cfg.outputJson().toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        try (XContentBuilder b = XContentFactory.jsonBuilder().prettyPrint()) {
            b.startObject();
            b.startObject("config");
            b.field("engines", cfg.enabledEngineNames());
            b.field("modes", cfg.enabledModeNames());
            b.field("docs", cfg.docs());
            b.field("dims", cfg.dims());
            b.field("clusters", cfg.clusters());
            b.field("shards", cfg.shards());
            b.field("hnsw_m", cfg.hnswM());
            b.field("ef_construction", cfg.efConstruction());
            b.field("ef_search", cfg.efSearch());
            b.field("warmup_iters", cfg.warmupIters());
            b.field("measure_iters", cfg.measureIters());
            b.field("es_nodes", Math.max(1, cfg.externalEsUrls().size()));
            b.field("redis_masters", cfg.enableRedis() ? cfg.redisNodes().size() : 0);
            b.field("redis_hybrid_policy", cfg.redisHybridPolicy() != null ? cfg.redisHybridPolicy() : "auto");
            b.field("vespa_nodes", cfg.enableVespa() ? cfg.vespaUrls().size() : 0);
            b.field("vespa_shard_aligned", cfg.vespaShardAligned());
            b.field("vespa_vector_encoding", cfg.vespaVectorEncoding().getValue());
            b.field("qdrant_nodes", cfg.enableQdrant() ? cfg.qdrantUrls().size() : 0);
            b.field("milvus_nodes", cfg.enableMilvus() ? cfg.milvusUrls().size() : 0);
            b.field("channels_per_node", cfg.channelsPerNode());
            b.field("es_label", cfg.esLabel());
            b.field("es_processors", cfg.esProcessors());
            b.field("force_merge", cfg.forceMerge());
            b.field("live_write_rate", cfg.liveWriteRate());
            b.field("live_write_achieved_wps", round(liveWriteAchievedWps, 2));
            b.field("tls_enabled", cfg.tlsCaCert() != null);
            b.field("cpu_pin_info", cfg.cpuPinInfo());
            b.endObject();

            b.startObject("indexing");
            b.field("es_knn_index_sec", round(idx.esKnnIndexSec(), 3));
            b.field("es_knn_forcemerge_sec", round(idx.esKnnForceMergeSec(), 3));
            b.field("es_knn_store_bytes", idx.esKnnStoreBytes());
            b.field("es_ext_index_sec", round(idx.esExtIndexSec(), 3));
            b.field("es_ext_forcemerge_sec", round(idx.esExtForceMergeSec(), 3));
            b.field("es_ext_store_bytes", idx.esExtStoreBytes());
            b.field("redis_index_sec", round(idx.redisIndexSec(), 3));
            b.field("redis_used_memory_bytes", idx.redisUsedMemoryBytes());
            b.field("redis_rss_memory_bytes", idx.redisRssMemoryBytes());
            b.field("vespa_deploy_sec", round(idx.vespaDeploySec(), 3));
            b.field("vespa_index_sec", round(idx.vespaIndexSec(), 3));
            b.field("vespa_used_memory_bytes", idx.vespaUsedMemoryBytes());
            b.field("vespa_allocated_memory_bytes", idx.vespaAllocatedMemoryBytes());
            b.field("qdrant_index_sec", round(idx.qdrantIndexSec(), 3));
            b.field("qdrant_used_memory_bytes", idx.qdrantUsedMemoryBytes());
            b.field("qdrant_rss_memory_bytes", idx.qdrantRssMemoryBytes());
            b.field("milvus_index_sec", round(idx.milvusIndexSec(), 3));
            b.field("milvus_used_memory_bytes", idx.milvusUsedMemoryBytes());
            b.field("milvus_rss_memory_bytes", idx.milvusRssMemoryBytes());
            b.endObject();

            b.startObject("recall");
            b.field("es_recall_at_10", round(recall.esRecallAt10(), 6));
            b.field("redis_recall_at_10", round(recall.redisRecallAt10(), 6));
            b.field("redis_max_score_delta", round(recall.redisMaxScoreDelta(), 9));
            b.field("redis_overlapping_pairs", recall.redisOverlappingPairs());
            b.field("vespa_recall_at_10", round(recall.vespaRecallAt10(), 6));
            b.field("vespa_max_score_delta", round(recall.vespaMaxScoreDelta(), 9));
            b.field("vespa_overlapping_pairs", recall.vespaOverlappingPairs());
            b.field("qdrant_recall_at_10", round(recall.qdrantRecallAt10(), 6));
            b.field("qdrant_max_score_delta", round(recall.qdrantMaxScoreDelta(), 9));
            b.field("qdrant_overlapping_pairs", recall.qdrantOverlappingPairs());
            b.field("milvus_recall_at_10", round(recall.milvusRecallAt10(), 6));
            b.field("milvus_max_score_delta", round(recall.milvusMaxScoreDelta(), 9));
            b.field("milvus_overlapping_pairs", recall.milvusOverlappingPairs());
            if (recall.byEngine().isEmpty() == false) {
                b.startObject("by_engine");
                for (Map.Entry<String, EngineRecall> entry : recall.byEngine().entrySet()) {
                    b.startObject(entry.getKey());
                    b.field("recall_at_10", round(entry.getValue().recallAt10(), 6));
                    b.field("max_score_delta", round(entry.getValue().maxScoreDelta(), 9));
                    b.field("overlapping_pairs", entry.getValue().overlappingPairs());
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();

            b.startArray("results");
            for (LatencyStats r : results) {
                b.startObject();
                b.field("scenario", r.scenario());
                b.field("engine", r.engine());
                b.field("concurrency", r.concurrency());
                b.field("requests", r.requests());
                b.field("qps", round(r.qps(), 2));
                b.field("avg_ms", round(r.avgMs(), 3));
                b.field("p50_ms", round(r.p50Ms(), 3));
                b.field("p95_ms", round(r.p95Ms(), 3));
                b.field("p99_ms", round(r.p99Ms(), 3));
                b.field("max_ms", round(r.maxMs(), 3));
                b.endObject();
            }
            b.endArray();
            b.endObject();
            Files.writeString(cfg.outputJson(), BytesReference.bytes(b).utf8ToString() + "\n", StandardCharsets.UTF_8);
        }
    }

    static void writeJsonReportForTest(Config cfg, IndexStats idx, RecallReport recall, List<LatencyStats> results) throws IOException {
        writeJsonReport(cfg, idx, recall, results, 0.0);
    }

    private static double round(double value, int decimals) {
        double scale = Math.pow(10.0, decimals);
        return Math.round(value * scale) / scale;
    }

    private static void deleteRecursively(Path dir) {
        try (var stream = Files.walk(dir)) {
            stream.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {}
            });
        } catch (IOException ignored) {}
    }
}
