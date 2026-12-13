# Local Apples-to-Apples Benchmark: Elasticsearch Native vs. ES + Redis vs. ES + Vespa (`coordinator` & `shard` Modes)

This directory contains a self-contained, CPU-pinned Docker Compose benchmark comparing **three engines across both execution modes** (`coordinator` 2-hop global top-`k` and `shard` 1-hop shard-local) over identical datasets, Murmur3 shard alignment, HNSW graphs, and exact Elasticsearch cosine scoring:

1. **3-Node Elasticsearch 9.2.1 Native KNN (`es_coord`, `es_shard`):**
   - 3 Elasticsearch 9.2.1 containers (`es-node-1`, `es-node-2`, `es-node-3`), each pinned to dedicated CPUs via `cpuset`
   - `bench_es_knn` index with **3 primary shards** (`total_shards_per_node = 1`, exact 1 shard per ES node), `dense_vector` (`element_type: float`, `index_options.type: hnsw`, `similarity: cosine`)
   - Hybrid queries compare ES's native **2-hop top-level `"knn" + "query"`** (`es_coord`) against ES's native **1-hop `"knn"` inside `bool.should`** (`es_shard`)
2. **3-Node Elasticsearch 9.2.1 + `external_knn` Redis Driver (`redis_coord`, `redis_shard`):**
   - Same 3 CPU-pinned Elasticsearch 9.2.1 containers with `external-knn-9.2.1.zip` installed via `bin/elasticsearch-plugin install`
   - Shared vector-less `bench_ext_knn` index with **3 primary shards** (`total_shards_per_node = 1`, **no `dense_vector`**, only `ext_id: long` + lexical/filter fields)
   - Paired with **3 independent standalone Redis 8.4.0 shards** (`redis-1`, `redis-2`, `redis-3`, `cluster-enabled no`) populated using Elasticsearch's exact live Murmur3 routing (`ShardPartitioner.computeShardId`) so `redis-1..3` align 1:1 with ES shards `0..2`
   - **`redis_coord` (`execution_mode: "coordinator"`):** non-blocking async NIO scatter-gather across all 3 Redis shards → global top-`k` merge → Murmur3 VLong slices → `ExternalSliceQuery`
   - **`redis_shard` (`execution_mode: "shard"`):** zero coordinator Redis I/O → each ES shard `s` executes 1 targeted RPC directly to `redis-(s+1)`
3. **3-Node Elasticsearch 9.2.1 + `external_knn` Vespa Driver (`vespa_coord`, `vespa_shard`):**
   - Same 3 CPU-pinned Elasticsearch 9.2.1 containers querying the **same** vector-less `bench_ext_knn` index
   - Paired with a **3-node distributed Vespa 8 cluster** (`vespa-1`, `vespa-2`, `vespa-3`: 3 Murmur3-aligned content shards `shard_0..2` / `bench_doc_0..2` + 3 stateless containers on `:8080`, dynamically deployed with matching `dims`, `M`, `ef_construction`, `persearch = 1`, and `maxHits = 10000`)
   - **`vespa_coord` (`execution_mode: "coordinator"`):** 1 non-blocking HTTP/2 `POST /search/` (`index: "*"` → `from sources *`) → Vespa scatters across all 3 content shards → global top-`k` → Murmur3 VLong slices
   - **`vespa_shard` (`execution_mode: "shard"`):** zero coordinator Vespa I/O → each ES shard `s` sends 1 HTTP/2 RPC (`index: "bench_doc_{shard_id}"`) directly to `vespa-(s+1)` hitting only local `shard_s` (`coverage.nodes == 1`)

---

## Measured Results (`50,000 × 384d FLOAT32`, `ef_search=100`, `coordinator` & `shard` Modes)

Single unified 9-container run using the default `./benchmark/run-benchmark.sh` settings (`3 ES + 3 Redis + 3 Vespa`, `2 CPUs/node`, `es=[0,1|2,3|4,5]`, `redis/vespa=[6,7|8,9|10,11]`, `driver=[12,13,14,15]`, `ES 4 GiB / 2 GiB heap`, `Redis 2 GiB / io-threads=1 / search-workers=2`, `Vespa 3 GiB`, `M=16`, `ef_construction=200`, `ef_search=100`, `50` warmup / `400` timed requests per cell):

- **Correctness & Exact Score Parity (50 unseen queries):** **`100.00%` Recall@10** across all 6 engine-modes (`es_coord`, `redis_coord`, `vespa_coord`, `es_shard`, `redis_shard`, `vespa_shard`), with **`max |Δscore| = 1.0e-7`** for both Redis and Vespa across all 500 overlapping hits and **zero `X-External-Knn-Degraded` headers**.
- **Elasticsearch Offload Relief:** Removing `dense_vector` from Elasticsearch cuts ES index disk size by **`95.0%`** (`79.56 MiB` → `3.95 MiB`) and speeds up ES bulk indexing by **`12.5×`** (`25.33 s` → `2.03 s`).

### Search Throughput (`Concurrency 8`)

![Search Throughput Comparison — Coordinator vs. Shard Mode](charts/throughput-comparison.svg)

### Median Latency (`Concurrency 1` & `Concurrency 8`)

![Median Latency Comparison — Coordinator vs. Shard Mode](charts/latency-comparison.svg)

### Mode Tradeoff (`Coordinator` vs. `Shard`) & Elasticsearch Offload Savings

![Mode Tradeoff & Elasticsearch Offload Savings](charts/footprint-and-modes.svg)

### Key Architectural Takeaways

1. **`ES + Redis` Outperforms ES Native in 4 of 5 Coordinator Scenarios While Offloading `95%` of ES Disk (`Concurrency 8`):**
   - In **`coordinator` mode**, `redis_coord` beats `es_coord` on **Pure KNN (`1,015.9` vs `944.5` QPS, `1.08×`)**, **High-K (`1,059.9` vs `909.7` QPS, `1.17×`)**, **Hybrid (`840.3` vs `611.6` QPS, `1.37×`)**, and **Hybrid Full (`679.5` vs `556.9` QPS, `1.22×`)**.
   - In **`shard` mode**, `redis_shard` delivers **`921.9` QPS** Pure KNN (`0.87×`), **`866.1` QPS** Filtered 10% (`0.97×`), and **`704.1` QPS** Hybrid (`0.89×`).
2. **`ES + Vespa` with Phase-1 Zero-Fill (`id_from_match_features: true`) Reaches `0.83×–0.90×` of ES Native on Hybrid:**
   - Exposing `attribute(ext_id)` in Vespa's `match-features` and querying `select matchfeatures` (with no `presentation.summary`) eliminates Vespa's entire Phase-2 `docsum` fill RPC (`Summary fetch time: 0 ms`), cutting internal Proton RPCs in half (`6 → 3` on a 3-node cluster) and lifting `vespa_coord` by **`+20–36%`**: **`533.7` QPS** Pure KNN, **`544.0` QPS** High-K (`0.60×`), **`506.2` QPS** Hybrid (`0.83×`), and **`503.0` QPS** Hybrid Full (**`0.90×` of ES**, with **`p99 = 26.70 ms`** vs `es_coord`'s `80.67 ms`).
   - Standalone Vespa Proton's C++ HNSW takes just `~1.2 ms` per shard (`~568+` QPS on a single 2-CPU node directly); in `ES + Vespa`, every query executes both ES's search/BKD-intersection/`_source` fetch and Vespa's stateless Java Container + Proton Phase-1 query. At `50k × 384d` (`16.7k` vectors/shard), that extra container hop accounts for the remaining gap vs. in-process Lucene HNSW (`~1.5 ms`), whereas on larger corpora and multi-phase ML/tensor rank profiles Vespa shines while providing the same `95%` ES disk offload and `12.5×` ES indexing speedup.
3. **Coordinator vs. Shard Mode Tradeoff (`2 CPUs/node`, `4` ES Search Threads/Node):**
   - **`coordinator` mode (default)** runs external I/O **100% asynchronously** during `doRewrite` (`registerAsyncAction`) without holding ES's bounded `search` thread pool, scaling highest under `concurrency=8` for both **Redis (`680–1,060` QPS)** and **Vespa (`468–544` QPS vs `339–386` QPS in `shard`)**.
   - **`shard` mode (1-hop local)** eliminates the coordinator hop (`2` network hops for `vespa_shard` with Phase-1 `match-features`), lifting **ES Native Hybrid (`611.6 → 792.0` QPS)** and trimming **`concurrency=1` `p50` latency** across all three engines (e.g., ES Hybrid `4.02 → 3.09 ms`, Redis Pure KNN `4.11 → 3.61 ms` / Filtered `4.55 → 4.11 ms`, Vespa Filtered `10.50 → 8.38 ms` / Hybrid `7.49 → 7.23 ms` / Hybrid Full `7.88 → 7.60 ms`).

### Full Results Tables (`50,000 × 384d`, `ef_search=100`, `3 Shards`, `2 CPUs/Node`)

#### Concurrency 8

| Scenario | Mode | Engine | QPS | p50 (ms) | p95 (ms) | p99 (ms) | Ratio vs ES |
|---|---|---|---:|---:|---:|---:|---:|
| 1. Pure KNN (k=10, ef=100) | `coordinator` | `es_coord` | 944.5 | 8.14 | 12.98 | 17.11 | - |
| 1. Pure KNN (k=10, ef=100) | `coordinator` | `redis_coord` | 1015.9 | 7.41 | 11.85 | 14.18 | 1.08x |
| 1. Pure KNN (k=10, ef=100) | `coordinator` | `vespa_coord` | 533.7 | 14.33 | 21.67 | 27.53 | 0.57x |
| 1. Pure KNN (k=10, ef=100) | `shard` | `es_shard` | 1063.4 | 7.36 | 11.52 | 12.82 | - |
| 1. Pure KNN (k=10, ef=100) | `shard` | `redis_shard` | 921.9 | 8.45 | 12.67 | 15.04 | 0.87x |
| 1. Pure KNN (k=10, ef=100) | `shard` | `vespa_shard` | 385.7 | 19.95 | 31.17 | 37.22 | 0.36x |
| 2. High-K KNN (k=100, ef=100) | `coordinator` | `es_coord` | 909.7 | 6.17 | 10.92 | 114.72 | - |
| 2. High-K KNN (k=100, ef=100) | `coordinator` | `redis_coord` | 1059.9 | 7.32 | 11.05 | 13.92 | 1.17x |
| 2. High-K KNN (k=100, ef=100) | `coordinator` | `vespa_coord` | 544.0 | 14.16 | 20.57 | 23.40 | 0.60x |
| 2. High-K KNN (k=100, ef=100) | `shard` | `es_shard` | 1141.9 | 6.65 | 10.38 | 12.42 | - |
| 2. High-K KNN (k=100, ef=100) | `shard` | `redis_shard` | 731.8 | 10.27 | 16.39 | 18.89 | 0.64x |
| 2. High-K KNN (k=100, ef=100) | `shard` | `vespa_shard` | 359.0 | 20.22 | 35.00 | 41.25 | 0.31x |
| 3. Filtered KNN (10% cat_0, k=10, ef=100) | `coordinator` | `es_coord` | 949.3 | 8.01 | 12.65 | 14.47 | - |
| 3. Filtered KNN (10% cat_0, k=10, ef=100) | `coordinator` | `redis_coord` | 812.2 | 8.37 | 13.71 | 67.53 | 0.86x |
| 3. Filtered KNN (10% cat_0, k=10, ef=100) | `coordinator` | `vespa_coord` | 468.3 | 16.17 | 24.65 | 39.65 | 0.49x |
| 3. Filtered KNN (10% cat_0, k=10, ef=100) | `shard` | `es_shard` | 890.5 | 7.42 | 13.95 | 64.53 | - |
| 3. Filtered KNN (10% cat_0, k=10, ef=100) | `shard` | `redis_shard` | 866.1 | 8.89 | 13.14 | 15.23 | 0.97x |
| 3. Filtered KNN (10% cat_0, k=10, ef=100) | `shard` | `vespa_shard` | 338.8 | 22.84 | 34.29 | 37.32 | 0.38x |
| 4. Hybrid (BM25+KNN, k=100) | `coordinator` | `es_coord` | 611.6 | 11.48 | 18.79 | 67.86 | - |
| 4. Hybrid (BM25+KNN, k=100) | `coordinator` | `redis_coord` | 840.3 | 9.09 | 14.13 | 16.01 | 1.37x |
| 4. Hybrid (BM25+KNN, k=100) | `coordinator` | `vespa_coord` | 506.2 | 14.10 | 21.91 | 71.30 | 0.83x |
| 4. Hybrid (BM25+KNN, k=100) | `shard` | `es_shard` | 792.0 | 9.73 | 14.37 | 16.99 | - |
| 4. Hybrid (BM25+KNN, k=100) | `shard` | `redis_shard` | 704.1 | 10.73 | 17.24 | 20.51 | 0.89x |
| 4. Hybrid (BM25+KNN, k=100) | `shard` | `vespa_shard` | 379.2 | 20.89 | 30.26 | 34.41 | 0.48x |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `coordinator` | `es_coord` | 556.9 | 12.56 | 21.04 | 80.67 | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `coordinator` | `redis_coord` | 679.5 | 11.40 | 16.91 | 20.69 | 1.22x |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `coordinator` | `vespa_coord` | 503.0 | 15.47 | 22.21 | 26.70 | 0.90x |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `shard` | `es_shard` | 751.0 | 9.16 | 15.27 | 60.32 | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `shard` | `redis_shard` | 557.7 | 12.44 | 19.05 | 86.70 | 0.74x |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `shard` | `vespa_shard` | 364.4 | 20.67 | 32.18 | 38.38 | 0.49x |

#### Concurrency 1

| Scenario | Mode | Engine | QPS | p50 (ms) | p95 (ms) | p99 (ms) | Ratio vs ES |
|---|---|---|---:|---:|---:|---:|---:|
| 1. Pure KNN (k=10, ef=100) | `coordinator` | `es_coord` | 237.2 | 3.61 | 6.42 | 8.82 | - |
| 1. Pure KNN (k=10, ef=100) | `coordinator` | `redis_coord` | 225.1 | 4.11 | 6.94 | 9.41 | 0.95x |
| 1. Pure KNN (k=10, ef=100) | `coordinator` | `vespa_coord` | 110.0 | 8.29 | 12.87 | 16.08 | 0.46x |
| 1. Pure KNN (k=10, ef=100) | `shard` | `es_shard` | 294.8 | 3.09 | 5.34 | 7.36 | - |
| 1. Pure KNN (k=10, ef=100) | `shard` | `redis_shard` | 249.7 | 3.61 | 6.29 | 8.26 | 0.85x |
| 1. Pure KNN (k=10, ef=100) | `shard` | `vespa_shard` | 118.2 | 7.88 | 12.04 | 16.12 | 0.40x |
| 2. High-K KNN (k=100, ef=100) | `coordinator` | `es_coord` | 303.6 | 2.87 | 4.62 | 6.65 | - |
| 2. High-K KNN (k=100, ef=100) | `coordinator` | `redis_coord` | 234.3 | 3.97 | 6.35 | 7.87 | 0.77x |
| 2. High-K KNN (k=100, ef=100) | `coordinator` | `vespa_coord` | 124.9 | 7.42 | 10.71 | 14.43 | 0.41x |
| 2. High-K KNN (k=100, ef=100) | `shard` | `es_shard` | 327.2 | 2.81 | 4.67 | 6.12 | - |
| 2. High-K KNN (k=100, ef=100) | `shard` | `redis_shard` | 230.0 | 4.20 | 5.88 | 7.88 | 0.70x |
| 2. High-K KNN (k=100, ef=100) | `shard` | `vespa_shard` | 117.8 | 7.78 | 12.29 | 15.14 | 0.36x |
| 3. Filtered KNN (10% cat_0, k=10, ef=100) | `coordinator` | `es_coord` | 267.9 | 3.46 | 5.96 | 6.97 | - |
| 3. Filtered KNN (10% cat_0, k=10, ef=100) | `coordinator` | `redis_coord` | 210.3 | 4.55 | 6.76 | 8.90 | 0.79x |
| 3. Filtered KNN (10% cat_0, k=10, ef=100) | `coordinator` | `vespa_coord` | 90.2 | 10.50 | 15.57 | 19.12 | 0.34x |
| 3. Filtered KNN (10% cat_0, k=10, ef=100) | `shard` | `es_shard` | 303.6 | 3.16 | 4.11 | 6.32 | - |
| 3. Filtered KNN (10% cat_0, k=10, ef=100) | `shard` | `redis_shard` | 225.9 | 4.11 | 6.75 | 9.56 | 0.74x |
| 3. Filtered KNN (10% cat_0, k=10, ef=100) | `shard` | `vespa_shard` | 112.7 | 8.38 | 13.02 | 15.30 | 0.37x |
| 4. Hybrid (BM25+KNN, k=100) | `coordinator` | `es_coord` | 231.8 | 4.02 | 6.50 | 8.05 | - |
| 4. Hybrid (BM25+KNN, k=100) | `coordinator` | `redis_coord` | 216.7 | 4.34 | 6.69 | 7.58 | 0.93x |
| 4. Hybrid (BM25+KNN, k=100) | `coordinator` | `vespa_coord` | 124.5 | 7.49 | 11.25 | 12.69 | 0.54x |
| 4. Hybrid (BM25+KNN, k=100) | `shard` | `es_shard` | 284.4 | 3.09 | 5.25 | 6.60 | - |
| 4. Hybrid (BM25+KNN, k=100) | `shard` | `redis_shard` | 214.6 | 4.36 | 6.61 | 8.49 | 0.75x |
| 4. Hybrid (BM25+KNN, k=100) | `shard` | `vespa_shard` | 128.7 | 7.23 | 11.25 | 12.89 | 0.45x |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `coordinator` | `es_coord` | 178.6 | 5.11 | 8.04 | 10.04 | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `coordinator` | `redis_coord` | 189.2 | 5.02 | 7.31 | 8.79 | 1.06x |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `coordinator` | `vespa_coord` | 116.9 | 7.88 | 11.71 | 13.52 | 0.65x |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `shard` | `es_shard` | 228.4 | 3.96 | 6.07 | 8.03 | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `shard` | `redis_shard` | 188.5 | 4.92 | 7.61 | 9.89 | 0.83x |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `shard` | `vespa_shard` | 123.2 | 7.60 | 11.23 | 13.47 | 0.54x |

---

## Benchmark Parity, Topology & Resource Disclosure

Every HNSW algorithm parameter, dataset, sharding count, per-node CPU limit, and cosine similarity formula is matched across all three engines. Note the cluster-level resource topology modeled by this benchmark: **`es_coord`/`es_shard`** run on 3 Elasticsearch containers (`3 × CPUS_PER_NODE` active CPUs), whereas **`redis_*`** and **`vespa_*`** each model an **offloaded dedicated 3-node vector tier** (`3 × CPUS_PER_NODE` vector-tier CPUs + `3 × CPUS_PER_NODE` ES CPUs = `6 × CPUS_PER_NODE` active CPUs).

| Dimension | `es_coord` / `es_shard` (3-Node ES Native) | `redis_coord` / `redis_shard` (3-Node ES + 3 Redis 8 Shards) | `vespa_coord` / `vespa_shard` (3-Node ES + 3 Vespa 8 Nodes) |
|---|---|---|---|
| **Dataset** | Deterministic seed, clustered unit-normalized `FLOAT32` embeddings ($\sigma = 0.75/\sqrt{D}$), identical text/category/price fields | Exact same documents & vectors | Exact same documents & vectors |
| **Sharding Symmetry** | 3 ES nodes × 3 primary shards (`total_shards_per_node: 1`), `number_of_replicas: 0` | 3 ES nodes × 3 shards + 3 standalone Redis shards aligned 1:1 with live ES Murmur3 routing | 3 ES nodes × 3 shards + 3 Murmur3-aligned Vespa content clusters (`shard_0..2` / `bench_doc_0..2`, `redundancy: 1`) |
| **Vector Precision** | Unquantized `FLOAT32` (`element_type: float`, `index_options.type: hnsw`) | Unquantized `FLOAT32` (`TYPE FLOAT32`) | Unquantized `FLOAT32` (`tensor<float>(x[D])`) |
| **Distance & Score Parity** | `cosine`: $(1 + \cos(q, v)) / 2$ | `COSINE` converted to exact ES score: $1 - d/2$ | `distance-metric: angular` + `rank-profile es_cosine`: `(1.0 + cos(distance(field, embedding))) / 2.0` (`score_mode: clamp_zero`) |
| **HNSW Construction** | `m = 16`, `ef_construction = 200` | `M 16`, `EF_CONSTRUCTION 200` | `max-links-per-node: 16`, `neighbors-to-explore-at-insert: 200` |
| **HNSW Search Width** | Per-shard `num_candidates = ef_search` (`100`) | Per-shard `ef_runtime = ef_search` (`100`) + `hybrid_policy: batches` for 10% filtered KNN | Per-shard `targetHits = k`, `hnsw.exploreAdditionalHits = max(0, ef_search - k)` (total width `= 100`), `persearch = 1`, `attribute: fast-search` on `category` |
| **Coordinator vs. Shard Mode** | Top-level `"knn" + "query"` (2-hop) vs. `"knn"` inside `bool.should` (1-hop) | `execution_mode: "coordinator"` (async scatter-gather + Murmur3 slices) vs. `execution_mode: "shard"` (1 targeted RPC to `redis-(s+1)`) | `execution_mode: "coordinator"` (`from sources *`) vs. `execution_mode: "shard"` (`from bench_doc_{shard_id}` directly to `vespa-(s+1)`, `coverage.nodes == 1`) |
| **Candidate ID & Vector Wire** | Internal Lucene docIDs; JSON `query_vector` | `key_id_prefix: "doc:"` (`RETURN 1 __vec_dist`); binary little-endian float32 `$vec` | `id_from_match_features: true` (`select matchfeatures`, zero Phase-2 docsum fill RPC); compact IEEE-754 `hex` query tensor |
| **Segment / Graph Count** | `forcemerge?max_num_segments=1` (1 clean HNSW graph per shard) | 1 in-memory HNSW graph per Redis shard | 1 in-memory HNSW graph per Vespa content shard |
| **Response Payload & Cache** | `"_source": ["ext_id", "title", "category", "price"]`, `index.requests.cache.enable: false` | Exact same `"_source"` & cache disabled | Exact same `"_source"` & cache disabled |
| **Correctness Gate** | Exact brute-force `Recall@10 >= minRecall` | `Recall@10 >= minRecall` + `max \|score_es - score_redis\| <= 1e-4` + zero `X-External-Knn-Degraded` | `Recall@10 >= minRecall` + `max \|score_es - score_vespa\| <= 1e-4` + zero `X-External-Knn-Degraded` |

---

## Quick Start & Reproducing Charts

### One-Command Dual-Mode 3-Engine Run

Requires Docker (with Compose v2) and JDK 21+ (auto-detected from `~/.jdks` / `~/.gradle/jdks` if `JAVA_HOME` is unset):

```bash
# Default (exact command used to produce the published SVG charts above on a 16-vCPU host:
# 50,000 x 384d FLOAT32, 2 CPUs/node, ef_search=100, concurrency=1,8, all 3 engines, both modes)
./benchmark/run-benchmark.sh

# Compact memory profile (fits comfortably on smaller 8-core / 16 GiB hosts)
ES_MEM_LIMIT=2g ES_HEAP_SIZE=1g REDIS_MEM_LIMIT=1g VESPA_MEM_LIMIT=2560m \
  ./benchmark/run-benchmark.sh \
  --engines=es,redis,vespa \
  --modes=coordinator,shard \
  --cpus-per-node=1 \
  --bench-heap=1g \
  --docs=25000 \
  --dims=384 \
  --ef-search=100 \
  --concurrency=1,8 \
  --warmup-iters=40 \
  --measure-iters=300

# Regenerate all 3 SVG charts from benchmark/results/latest.json
python3 benchmark/generate-charts.py benchmark/results/latest.json benchmark/charts
```

### Common Customizations

```bash
# Benchmark only ES Native KNN vs Vespa 8 in both coordinator & shard modes (6 containers)
./benchmark/run-benchmark.sh --engines=es,vespa --modes=coordinator,shard

# Benchmark only ES Native KNN vs Redis 8 in coordinator mode only (6 containers)
./benchmark/run-benchmark.sh --engines=es,redis --modes=coordinator

# Larger 100k dataset, 768d embeddings, concurrency 1/4/8/16, 2 CPUs pinned per node
./benchmark/run-benchmark.sh \
  --engines=es,redis,vespa \
  --modes=coordinator,shard \
  --cpus-per-node=2 \
  --docs=100000 \
  --dims=768 \
  --ef-search=100 \
  --concurrency=1,4,8,16 \
  --measure-iters=600

# Target your own already-running ES + Redis + Vespa clusters
./benchmark/run-benchmark.sh \
  --external-cluster \
  --engines=es,redis,vespa \
  --modes=coordinator,shard \
  --es-urls=http://127.0.0.1:19201,http://127.0.0.1:19202,http://127.0.0.1:19203 \
  --redis-nodes=127.0.0.1:16371,127.0.0.1:16372,127.0.0.1:16373 \
  --vespa-urls=http://127.0.0.1:18081,http://127.0.0.1:18082,http://127.0.0.1:18083 \
  --vespa-config-url=http://127.0.0.1:19071
```

- `--engines=<list>`: comma-separated subset of `es`, `redis`, `vespa` (default: `es,redis,vespa`).
- `--modes=<list>`: comma-separated subset of `coordinator`, `shard` (default: `coordinator,shard`).
- `--cpus-per-node=<N>`: sets `CPUS_PER_NODE` (container CPU limit, `cpuset` width, ES `node.processors`, and Redis `--search-workers`; Redis keeps `--io-threads 1` by default—overridable via `REDIS_IO_THREADS`—because `--io-threads > 1` degrades RediSearch `FT.SEARCH` module-blocked-client wakeups). Override individual CPUsets via `ES1_CPUSET`..`ES3_CPUSET`, `REDIS1_CPUSET`..`REDIS3_CPUSET`, `VESPA1_CPUSET`..`VESPA3_CPUSET`, and `DRIVER_CPUSET`.
- `--vespa-vector-encoding=<hex|array>` (default `hex`) and `--vespa-feed-concurrency=<N>` (default `32`).
- `--min-recall=<float>` (default `0.70`) and `--max-score-delta=<float>` (default `1e-4`): enforce the correctness gate on Recall@10 and `max |score_es - score_external|` across every enabled engine and execution mode before timed runs start.
