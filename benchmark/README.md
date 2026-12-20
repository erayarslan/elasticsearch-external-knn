# Production Dual-Mode Benchmark Suite: ES Native (6c & 12c) vs. Redis vs. Qdrant vs. Milvus vs. Vespa

Reproducible, CPU-pinned, **sequential isolated** production benchmark comparing all 5 vector engines — including a **compute-matched 12-CPU Elasticsearch Native baseline** — across both **`coordinator`** (async global top-`k`) and **`shard`** (1-hop per-shard local top-`k`) modes over identical `250,000 × 768d FLOAT32` datasets, HNSW parameters, natural multi-segment indices, durable persistence, HTTPS/HTTP2 TLS transport, tight `1%` multi-predicate range filters, and live concurrent writes (`60 writes/s`).

![Production Search Throughput Comparison — Coordinator vs. Shard Mode](charts/throughput-comparison.svg)

![Production Latency Comparison (p50 & p99 ms) — Coordinator vs. Shard Mode](charts/latency-comparison.svg)

![Production Mode Tradeoff & Elasticsearch Offload Savings](charts/footprint-and-modes.svg)

---

## Sequential Isolated Execution Policy (No Parallel Competitors)

External competitors (**Redis**, **Qdrant**, **Milvus**, **Vespa**) **never run in parallel**. `./benchmark/run-benchmark.sh` iterates sequentially through each configuration (`es`, `es_matched`, `redis`, `qdrant`, `milvus`, `vespa`):

1. Tears down any prior stack (`docker compose down -v --remove-orphans`).
2. Boots a fresh isolated stack on exclusive pinned CPUs:
   - **`es` (Base ES, 6 CPUs total):** 3 ES nodes × 2 CPUs (`0,1 | 2,3 | 4,5`, `5 GiB` RAM / `2 GiB` heap each). Answers *"what happens when I offload vectors from my existing ES cluster?"*
   - **`es_matched` (Compute-Matched ES, 12 CPUs total):** 3 ES nodes × 4 CPUs (`0,1,6,7 | 2,3,8,9 | 4,5,10,11`, `6 GiB` RAM / `2 GiB` heap + `4 GiB` page cache each). Exact same **12-CPU** cluster hardware budget as `6 ES + 6 External` — answers *"which is faster per core / per dollar of compute?"*
   - **External runs (`redis`, `qdrant`, `milvus`, `vespa`, 12 CPUs total each):** 3 ES nodes (`0,1 | 2,3 | 4,5`, 6 CPUs) + **only 1 active competitor** (`6,7 | 8,9 | 10,11`, 6 CPUs).
   - **Benchmark driver JVM:** dedicated 4 CPUs (`12,13,14,15`, `-Xmx4g`).
3. Generates ephemeral self-signed CA + SAN TLS certificates and injects `ca.pem` directly into every ES node's keystore (`external_knn.providers.{qdrant,milvus,vespa}.tls.ca_cert`), exercising the plugin's real production TLS/HTTP2 transport end-to-end.
4. Runs `ExternalVsEsKnnLocalBenchmark` (indexing, exact brute-force Recall@10 & score parity verification, 1% filter correctness check, Scenarios 1–5 read workloads, and Scenario 6 live concurrent write mix).
5. Tears down the stack (`down -v`) and merges all sequential JSON reports via [merge-results.py](merge-results.py) into `benchmark/results/latest.json` (gitignored).

---

## Production Apples-to-Apples Methodology

| Parameter | Configuration |
|---|---|
| **Dataset** | `250,000` clustered Gaussian unit-normalized `768d FLOAT32` vectors (`256` clusters, cosine similarity, ~768 MiB raw vectors) + `200` unseen queries |
| **Document Schema** | `ext_id` (long), `category` (`cat_0..cat_9`, 10% each), `in_stock` (bool, independent 50%), `price` (`10.0..1000.0`), `title` (text, ES only), `embedding` (`768d FLOAT32`) |
| **HNSW Parameters** | `M = 16`, `ef_construction = 100` (ES default), `ef_search = 100` across ES (`num_candidates`), Redis (`EF_RUNTIME`), Qdrant (`hnsw_ef`), Milvus (`ef`), and Vespa (`targetHits + exploreAdditionalHits`) |
| **Segments & Caching** | Natural multi-segment ES (`force_merge = false`, `refresh_interval = 1s`, `index.requests.cache.enable = false`), Qdrant default multi-segment optimizer (`default_segment_number = 0`) |
| **Durability & Transport** | **Redis 8.4:** `--appendonly yes --appendfsync everysec` (`--io-threads 1`, `--search-workers 2`, binary RESP2, automatic `hybrid_policy` default); **Qdrant 1.13:** HTTPS/HTTP2 + WAL (`on_disk = false`, synchronous `?wait=true` live writes, payload indexes on `category`/`in_stock`/`price`); **Milvus 2.5:** HTTPS TLS on `:19532` + embedded etcd (`INVERTED` on `category`/`in_stock`, `STL_SORT` on `price`, `consistencyLevel = Eventually`); **Vespa 8:** HTTPS/HTTP2 on `:8443` + Proton WAL (`fast-search` on `category`/`in_stock`/`price`, `id_from_match_features = true`, `hex` tensors) |
| **Scenarios** | 1. Pure KNN (`k=10`) · 2. High-K (`k=100`) · 3. **Filtered 1%** (`cat_0 AND in_stock=true AND price ∈ [100, 300]`, `k=10`) · 4. Hybrid (`BM25 + KNN, k=100`) · 5. Hybrid Full (`+Aggs +Rescore, k=100`) · 6. **Live Traffic** (`Hybrid Full + 60 docs/sec` concurrent upserts to both ES & external backend — synchronous `?wait=true` on Qdrant, async `refresh_interval=1s` / AOF `everysec` on ES/Redis; ≥5s window at `c≥8`, `150` queries at `c=1`) |
| **Execution Modes & Top-`k`** | **`coordinator` (Global Top-`k`):** External engines return a single global top-`k` (`<= k` hits across all 3 shards). Fresh benchmark indexes opt into Murmur3 partitioning with `index.external_knn.routing_id_field: ext_id` because writes use the decimal `ext_id` as `_id` and default routing. Native ES mirrors this in Hybrid Scenarios 4–6 via top-level `"knn"` (global `KnnSearchPhase` + `"query"`). **`shard` (Per-Shard Local Top-`k`):** Each of the 3 ES shards queries its aligned external shard for up to `k` local hits (up to `3 × k` candidates total before ES Query-Then-Fetch reduces to `size: 10`), matching native ES's `"query.bool.should[].knn"` in Hybrid Scenarios 4–6. *(Note: the published run below used `"query.knn"` for native ES across Scenarios 1–3 in both modes; the harness now emits top-level `"knn"` for `es_coord` in Scenarios 1–3 on fresh runs.)* See [Global vs. Per-Shard Local Top-`k`](../docs/ARCHITECTURE.md#global-top-k-coordinator-vs-per-shard-local-top-k-shard). |
| **Concurrency & Samples** | `concurrency = 1, 16, 32`; `50` warmup + `500` measured queries per high-concurrency cell (`200` at `c=1` for Scenarios 1–5; `150` at `c=1` and `≥5s` duration window at `c≥8` for Scenario 6); `50` unseen queries verified against exact brute-force ground truth |

---

## Key Production Takeaways

1. **Elasticsearch Storage & Indexing Offload (`-97.4%` Disk, `8.2×` / `6.5×` Faster ES Indexing):**
   - Offloading `250k × 768d` vectors drops ES disk from **`765.2 MiB` → `20.2 MiB` (`-97.4%`)** and cuts ES bulk indexing from **`76.2 s` (6c) / `60.6 s` (12c) → `9.3 s`**.
2. **Tight `1%` Multi-Predicate + Numeric Range Filtering Still Flips the External Rankings (`c=32`, Coordinator):**
   - **Qdrant (`779.5` QPS, `p50 37.4 ms`, `p99 65.5 ms`)** leads all external backends—beating **Redis (`393.1` QPS, `p50 79.5 ms` with automatic RediSearch `hybrid_policy`) by `2.0×`** and even beating **6-CPU ES (`757.5` QPS, `1.03×`)** via filterable payload-linked HNSW.
   - **Milvus (`580.6` QPS, `1.48×` Redis)** and **Vespa (`568.2` QPS, `1.45×` Redis)** also outperform Redis on 1% selectivity + numeric range predicates.
   - **ES Matched (12c)** leads overall at **`1,143.2` QPS** (`1,160.0` QPS in shard mode) via Lucene exact bitset fallback.
3. **Vespa HTTPS/HTTP2 Shines at Real `250k × 768d` Scale & Under Live Writes (`c=32`, Coordinator):**
   - With real TLS/HTTP2 multiplexing, Phase-1 zero-fill, and `hex` tensors, **Vespa beats even compute-matched 12-CPU ES** on **Pure KNN (`693.6` vs `681.4` QPS)**, **High-K (`689.1` vs `659.0` QPS)**, **Hybrid (`685.8` vs `615.5` QPS)**, and **Live Traffic (`371.3` vs `307.6` QPS, with `p99 168.7 ms` vs ES 12c's `381.7 ms` — less than half the tail latency!)**.
4. **Live Concurrent Writes (`60 docs/sec` synchronous upserts, Scenario 6 vs. Scenario 5 at `c=32`, Coordinator):**
   - **ES Matched (12c)** drops **`-32.8%`** (`457.9 → 307.6` QPS) and its `p99` spikes **`4.0×` (`96.1 → 381.7 ms`)** from Lucene HNSW segment refreshes and background merges.
   - **Redis AOF (`-19.1%`, `420.7` QPS, `p99 159.4 ms`)** and **Vespa (`-17.6%`, `371.3` QPS, `p99 168.7 ms`)** absorb live writes far more smoothly in coordinator mode than 12-CPU ES.
   - **Qdrant (`-23.5%`, `271.4` QPS, `p99 243.4 ms` with synchronous `?wait=true` upserts)** holds steady tail latency; **Milvus** drops **`-48.3%`** (`363.3 → 187.8` QPS, `p99 457.8 ms`) because live upserts stream into unindexed growing segments scanned linearly alongside sealed HNSW.
5. **Memory Footprint at `250k × 768d`:**
   - **Qdrant (`872.1 MiB` RSS)** uses **`54%` less RAM** than **Redis (`1.86 GiB` RSS)** and **Milvus (`1.87 GiB` RSS)** — a critical cost advantage as datasets grow toward millions of 768d/1536d vectors.
   - *(Note on Qdrant `c=1` `k=10`: single-threaded tiny HTTP/2 responses on Linux loopback hit the 40 ms TCP Delayed ACK timer (`p50 ~48.3 ms` in shard mode), which vanishes completely once `k=100` (`p50 8.64 / 7.96 ms`) or concurrent HTTP/2 streams (`c=16, 32`) are active.)*

---

## Indexing Time & Footprint (`250,000 × 768d`, 3 Shards, Multi-Segment)

| Tier / Store | Index / Feed Time | Storage / Memory Footprint | Notes |
|---|---:|---:|---|
| **ES Native 6c (`bench_es_knn`)** | `76.25 s` | **`765.2 MiB`** ES disk | 3 shards, multi-segment (`refresh_interval=1s`) |
| **ES Matched 12c (`bench_es_knn`)** | `60.57 s` | **`765.7 MiB`** ES disk | 3 shards, 4 CPUs/node (12 CPUs total) |
| **ES `external_knn` (`bench_ext_knn`)** | **`9.28 s`** (`8.2×` faster) | **`20.2 MiB`** (`-97.4%`) | Vector-less ES index shared across all external drivers |
| **Redis 8.4 HNSW (AOF `everysec`)** | **`22.55 s`** | `1951.1 MiB` used / **`1.86 GiB`** RSS | 3 standalone shards (`--appendonly yes --appendfsync everysec`) |
| **Qdrant 1.13 HNSW (HTTPS/H2)** | `112.60 s` | `356.0 MiB` alloc / **`872.1 MiB`** RSS | **Lowest external RSS**; 3 shards, multi-segment + 3 payload indexes |
| **Milvus 2.5 HNSW (HTTPS TLS)** | `86.91 s` | `97.8 MiB` Go alloc / **`1.87 GiB`** RSS | 3 embedded-etcd shards, HNSW + `INVERTED` + `STL_SORT` |
| **Vespa 8 HNSW (HTTPS/H2)** | `71.4 s` deploy + `134.3 s` feed | `564.4 MiB` used / `1.51 GiB` Proton alloc* | 3 nodes (container + content); *excludes JVM heap |

---

## Exact Ground-Truth Recall@10 & Score Parity (`50` Unseen Queries)

| Engine-Mode | Recall@10 | Max `|Δscore|` vs. Exact ES Cosine | Overlapping Hits | Degraded Responses |
|---|---:|---:|---:|---:|
| `es_coord` / `es_shard` | `100.00%` | baseline (`0.00e+00`) | — | `0` |
| `es_matched_coord` / `es_matched_shard` | `100.00%` | baseline (`0.00e+00`) | — | `0` |
| `redis_coord` / `redis_shard` | `99.40%` | `1.00e-07` | `497` / `497` | `0` |
| `qdrant_coord` / `qdrant_shard` | `100.00%` | `8.90e-08` | `500` / `500` | `0` |
| `milvus_coord` / `milvus_shard` | `100.00%` | `1.04e-07` | `500` / `500` | `0` |
| `vespa_coord` / `vespa_shard` | `100.00%` | `9.10e-08` | `500` / `500` | `0` |

---

## Full Results — Concurrency 32 (High-Load Production)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 436.1 | 72.01 | 72.04 | 88.36 | 96.90 | 118.64 | - | 0.64× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 681.4 | 46.52 | 46.33 | 59.62 | 64.06 | 86.15 | 1.56× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 1064.9 | 29.56 | 29.12 | 42.89 | 48.87 | 59.48 | 2.44× | 1.56× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 549.2 | 56.06 | 52.85 | 100.37 | 124.73 | 131.16 | 1.26× | 0.81× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 456.9 | 69.24 | 64.61 | 114.75 | 147.86 | 177.41 | 1.05× | 0.67× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 693.6 | 45.30 | 44.06 | 69.79 | 86.00 | 93.15 | 1.59× | 1.02× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 391.9 | 80.90 | 76.67 | 116.63 | 132.43 | 148.24 | - | 0.64× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 615.2 | 51.42 | 51.43 | 70.18 | 84.89 | 102.91 | 1.57× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 893.9 | 35.18 | 33.90 | 49.76 | 55.69 | 67.30 | 2.28× | 1.45× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 356.2 | 86.89 | 77.40 | 144.11 | 160.69 | 185.97 | 0.91× | 0.58× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 332.4 | 94.94 | 86.09 | 195.90 | 219.73 | 255.14 | 0.85× | 0.54× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 339.7 | 92.89 | 90.38 | 126.98 | 163.62 | 202.76 | 0.87× | 0.55× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 444.1 | 71.56 | 70.98 | 89.14 | 101.24 | 116.23 | - | 0.67× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 659.0 | 47.77 | 44.12 | 79.98 | 92.00 | 106.13 | 1.48× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 1061.5 | 29.58 | 28.91 | 42.54 | 48.33 | 55.16 | 2.39× | 1.61× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 619.5 | 49.92 | 48.01 | 72.89 | 91.26 | 110.72 | 1.39× | 0.94× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 216.3 | 146.27 | 143.05 | 241.25 | 279.74 | 293.77 | 0.49× | 0.33× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 689.1 | 45.97 | 43.98 | 67.95 | 83.33 | 103.59 | 1.55× | 1.05× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 409.0 | 77.68 | 74.11 | 110.74 | 121.89 | 136.00 | - | 0.55× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 748.3 | 42.19 | 41.78 | 55.62 | 62.97 | 70.60 | 1.83× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 619.4 | 50.96 | 50.87 | 66.05 | 76.49 | 92.99 | 1.51× | 0.83× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 414.8 | 75.49 | 70.86 | 113.08 | 155.24 | 174.49 | 1.01× | 0.55× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 332.5 | 95.60 | 79.73 | 259.18 | 268.54 | 366.19 | 0.81× | 0.44× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 331.3 | 95.55 | 90.91 | 144.47 | 162.94 | 213.38 | 0.81× | 0.44× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 757.5 | 41.88 | 38.72 | 69.57 | 77.74 | 83.25 | - | 0.66× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 1143.2 | 27.35 | 25.77 | 44.89 | 51.13 | 67.66 | 1.51× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 393.1 | 79.18 | 79.48 | 98.28 | 105.86 | 120.44 | 0.52× | 0.34× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 779.5 | 38.66 | 37.42 | 55.61 | 65.52 | 78.05 | 1.03× | 0.68× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 580.6 | 54.12 | 51.50 | 90.29 | 107.35 | 114.51 | 0.77× | 0.51× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 568.2 | 55.39 | 48.89 | 108.55 | 147.95 | 171.78 | 0.75× | 0.50× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 951.6 | 33.13 | 31.97 | 49.44 | 59.13 | 65.61 | - | 0.82× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 1160.0 | 27.19 | 24.91 | 50.79 | 65.06 | 77.11 | 1.22× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 326.5 | 96.68 | 89.32 | 141.42 | 175.89 | 225.35 | 0.34× | 0.28× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 511.5 | 59.37 | 57.40 | 80.97 | 93.17 | 115.92 | 0.54× | 0.44× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 312.4 | 101.96 | 95.29 | 155.21 | 193.26 | 235.58 | 0.33× | 0.27× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 276.3 | 114.89 | 102.47 | 179.98 | 222.77 | 242.54 | 0.29× | 0.24× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 337.8 | 93.97 | 85.25 | 150.78 | 166.95 | 208.65 | - | 0.55× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 615.5 | 51.35 | 50.96 | 65.51 | 75.07 | 80.33 | 1.82× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 864.5 | 36.46 | 36.59 | 50.68 | 54.00 | 60.76 | 2.56× | 1.40× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 593.1 | 52.94 | 51.83 | 79.82 | 89.14 | 100.13 | 1.76× | 0.96× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 445.2 | 70.80 | 63.86 | 124.76 | 136.69 | 147.29 | 1.32× | 0.72× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 685.8 | 46.07 | 44.92 | 71.39 | 87.76 | 95.83 | 2.03× | 1.11× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 389.1 | 81.44 | 78.48 | 108.09 | 127.08 | 160.39 | - | 0.61× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 633.5 | 49.98 | 48.63 | 65.96 | 82.15 | 91.51 | 1.63× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 554.6 | 57.04 | 56.10 | 75.05 | 85.35 | 110.13 | 1.43× | 0.88× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 367.2 | 84.86 | 82.38 | 114.06 | 128.42 | 165.31 | 0.94× | 0.58× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 344.8 | 92.50 | 88.81 | 128.18 | 156.55 | 175.89 | 0.89× | 0.54× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 305.1 | 103.68 | 92.73 | 161.40 | 190.00 | 223.76 | 0.78× | 0.48× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 292.1 | 108.52 | 107.96 | 131.90 | 149.61 | 168.67 | - | 0.64× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 457.9 | 69.18 | 68.65 | 87.14 | 96.12 | 116.71 | 1.57× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 520.1 | 60.58 | 60.45 | 78.22 | 85.51 | 98.56 | 1.78× | 1.14× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 354.6 | 89.54 | 84.08 | 153.71 | 169.57 | 185.29 | 1.21× | 0.77× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 363.3 | 87.50 | 90.51 | 126.61 | 130.87 | 140.78 | 1.24× | 0.79× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 450.8 | 70.26 | 66.92 | 134.14 | 153.11 | 157.53 | 1.54× | 0.98× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 269.3 | 117.81 | 116.04 | 165.63 | 203.25 | 265.51 | - | 0.51× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 525.4 | 60.28 | 59.22 | 89.16 | 101.38 | 109.99 | 1.95× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 382.4 | 82.59 | 79.99 | 119.09 | 150.96 | 167.37 | 1.42× | 0.73× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 271.2 | 115.95 | 112.34 | 158.65 | 192.57 | 238.10 | 1.01× | 0.52× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 273.8 | 115.79 | 112.35 | 160.26 | 191.14 | 209.92 | 1.02× | 0.52× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 299.0 | 105.85 | 105.03 | 132.43 | 162.41 | 197.60 | 1.11× | 0.57× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `es_coord` | 227.4 | 140.11 | 137.58 | 182.56 | 203.56 | 229.48 | - | 0.74× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `es_matched_coord` | 307.6 | 103.78 | 81.22 | 302.19 | 381.71 | 456.57 | 1.35× | - |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `redis_coord` | 420.7 | 75.86 | 68.58 | 127.66 | 159.44 | 297.68 | 1.85× | 1.37× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `qdrant_coord` | 271.4 | 117.59 | 112.62 | 186.50 | 243.35 | 307.23 | 1.19× | 0.88× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `milvus_coord` | 187.8 | 169.65 | 155.83 | 397.51 | 457.83 | 544.82 | 0.83× | 0.61× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `vespa_coord` | 371.3 | 85.70 | 80.65 | 143.88 | 168.65 | 196.04 | 1.63× | 1.21× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `es_shard` | 266.9 | 119.57 | 115.76 | 165.99 | 199.72 | 248.00 | - | 0.57× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `es_matched_shard` | 467.6 | 68.26 | 66.31 | 93.93 | 114.71 | 169.28 | 1.75× | - |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `redis_shard` | 352.2 | 90.48 | 86.55 | 130.14 | 155.06 | 196.47 | 1.32× | 0.75× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `qdrant_shard` | 202.3 | 157.65 | 152.60 | 220.73 | 273.37 | 308.10 | 0.76× | 0.43× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `milvus_shard` | 135.2 | 235.81 | 173.76 | 591.41 | 861.66 | 945.51 | 0.51× | 0.29× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `vespa_shard` | 210.1 | 151.97 | 145.81 | 226.18 | 283.78 | 343.00 | 0.79× | 0.45× |

---

## Full Results — Concurrency 16 (Moderate Production Load)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 330.4 | 48.20 | 46.59 | 71.62 | 81.76 | 91.15 | - | 0.56× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 587.8 | 27.07 | 25.25 | 42.15 | 52.26 | 71.13 | 1.78× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 818.1 | 19.37 | 18.57 | 29.92 | 36.82 | 52.16 | 2.48× | 1.39× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 477.1 | 32.22 | 31.11 | 46.44 | 52.17 | 60.15 | 1.44× | 0.81× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 409.1 | 38.79 | 36.17 | 63.09 | 80.88 | 84.77 | 1.24× | 0.70× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 564.9 | 27.90 | 26.60 | 42.04 | 47.59 | 61.62 | 1.71× | 0.96× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 366.8 | 43.22 | 40.95 | 68.97 | 78.41 | 85.92 | - | 0.64× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 572.5 | 27.79 | 25.37 | 49.51 | 63.62 | 78.89 | 1.56× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 471.1 | 33.70 | 22.63 | 119.16 | 198.24 | 213.07 | 1.28× | 0.82× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 365.9 | 42.48 | 40.82 | 62.66 | 72.85 | 84.28 | 1.00× | 0.64× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 351.7 | 45.17 | 43.30 | 63.69 | 75.90 | 84.37 | 0.96× | 0.61× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 314.1 | 50.70 | 48.78 | 70.83 | 83.91 | 98.69 | 0.86× | 0.55× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 378.6 | 41.92 | 39.61 | 65.89 | 80.41 | 84.77 | - | 0.53× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 717.5 | 22.13 | 21.78 | 31.77 | 36.65 | 39.03 | 1.89× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 797.4 | 19.87 | 19.19 | 30.22 | 35.82 | 41.61 | 2.11× | 1.11× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 514.6 | 29.72 | 29.28 | 42.51 | 50.18 | 55.40 | 1.36× | 0.72× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 439.9 | 36.10 | 33.65 | 56.91 | 69.25 | 88.99 | 1.16× | 0.61× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 540.8 | 29.40 | 26.66 | 47.80 | 95.98 | 100.76 | 1.43× | 0.75× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 386.6 | 41.13 | 39.16 | 62.12 | 76.62 | 89.71 | - | 0.52× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 738.9 | 21.48 | 20.79 | 31.15 | 35.28 | 42.91 | 1.91× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 614.4 | 25.77 | 25.43 | 34.83 | 41.46 | 46.00 | 1.59× | 0.83× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 404.9 | 39.20 | 37.45 | 57.86 | 64.15 | 68.74 | 1.05× | 0.55× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 210.1 | 75.59 | 64.27 | 152.75 | 179.10 | 237.60 | 0.54× | 0.28× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 306.8 | 51.86 | 47.98 | 73.67 | 130.08 | 138.08 | 0.79× | 0.42× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 643.4 | 24.74 | 23.33 | 39.59 | 45.69 | 53.70 | - | 0.69× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 934.0 | 16.94 | 16.57 | 24.93 | 29.12 | 40.48 | 1.45× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 317.8 | 49.73 | 44.13 | 84.58 | 132.97 | 153.73 | 0.49× | 0.34× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 532.9 | 28.94 | 25.10 | 74.17 | 102.28 | 116.70 | 0.83× | 0.57× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 386.1 | 40.27 | 34.37 | 76.08 | 96.80 | 111.40 | 0.60× | 0.41× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 483.0 | 32.87 | 31.16 | 51.88 | 60.64 | 70.82 | 0.75× | 0.52× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 584.0 | 27.21 | 26.96 | 39.51 | 46.06 | 55.48 | - | 0.66× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 890.0 | 17.84 | 17.27 | 26.92 | 33.91 | 38.55 | 1.52× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 276.5 | 57.58 | 53.93 | 91.92 | 114.28 | 119.96 | 0.47× | 0.31× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 472.9 | 32.53 | 30.73 | 47.81 | 52.30 | 61.73 | 0.81× | 0.53× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 275.1 | 57.56 | 52.86 | 95.75 | 110.94 | 143.49 | 0.47× | 0.31× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 278.5 | 56.82 | 54.80 | 82.66 | 97.34 | 117.84 | 0.48× | 0.31× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 306.5 | 51.99 | 49.30 | 75.91 | 92.64 | 107.66 | - | 0.61× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 500.3 | 31.79 | 31.27 | 43.55 | 47.75 | 58.65 | 1.63× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 617.4 | 25.70 | 24.12 | 40.24 | 47.60 | 55.20 | 2.01× | 1.23× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 425.9 | 37.33 | 32.78 | 88.58 | 119.84 | 126.86 | 1.39× | 0.85× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 382.1 | 41.27 | 37.30 | 76.74 | 87.69 | 95.49 | 1.25× | 0.76× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 530.0 | 29.93 | 29.23 | 42.63 | 51.72 | 67.64 | 1.73× | 1.06× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 384.7 | 41.27 | 39.99 | 57.74 | 75.63 | 99.69 | - | 0.65× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 589.3 | 27.01 | 25.60 | 41.20 | 65.68 | 66.72 | 1.53× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 551.8 | 28.57 | 27.99 | 38.27 | 42.05 | 54.65 | 1.43× | 0.94× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 347.5 | 45.41 | 44.01 | 64.85 | 77.02 | 87.97 | 0.90× | 0.59× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 322.8 | 49.32 | 45.55 | 75.84 | 103.66 | 112.22 | 0.84× | 0.55× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 301.5 | 52.63 | 50.63 | 75.85 | 85.22 | 91.88 | 0.78× | 0.51× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 260.2 | 61.14 | 58.85 | 88.30 | 99.44 | 109.95 | - | 0.57× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 457.2 | 34.81 | 34.17 | 48.05 | 55.31 | 61.60 | 1.76× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 415.2 | 38.33 | 34.87 | 74.40 | 91.45 | 102.99 | 1.60× | 0.91× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 362.6 | 43.83 | 42.29 | 64.84 | 98.82 | 117.77 | 1.39× | 0.79× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 330.9 | 47.30 | 42.71 | 89.29 | 110.75 | 120.08 | 1.27× | 0.72× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 428.6 | 36.96 | 36.38 | 51.89 | 59.01 | 70.75 | 1.65× | 0.94× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 305.1 | 52.19 | 50.67 | 73.47 | 87.99 | 112.03 | - | 0.65× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 469.3 | 33.80 | 32.67 | 49.02 | 60.24 | 66.86 | 1.54× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 378.3 | 42.01 | 41.24 | 56.70 | 67.85 | 73.30 | 1.24× | 0.81× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 277.6 | 57.33 | 56.42 | 77.05 | 87.69 | 97.87 | 0.91× | 0.59× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 271.7 | 58.45 | 55.06 | 92.07 | 111.27 | 124.73 | 0.89× | 0.58× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 246.9 | 64.39 | 58.95 | 107.53 | 142.30 | 168.11 | 0.81× | 0.53× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `es_coord` | 212.7 | 75.06 | 70.67 | 111.07 | 128.30 | 161.90 | - | 0.54× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `es_matched_coord` | 392.2 | 40.68 | 39.40 | 58.65 | 69.32 | 84.45 | 1.84× | - |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `redis_coord` | 330.5 | 48.28 | 42.65 | 100.36 | 127.30 | 202.01 | 1.55× | 0.84× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `qdrant_coord` | 197.4 | 80.71 | 75.15 | 134.02 | 190.67 | 237.68 | 0.93× | 0.50× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `milvus_coord` | 250.9 | 63.44 | 59.67 | 116.08 | 183.23 | 208.84 | 1.18× | 0.64× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `vespa_coord` | 337.3 | 47.33 | 45.19 | 70.92 | 107.35 | 135.07 | 1.59× | 0.86× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `es_shard` | 162.0 | 98.50 | 67.43 | 330.15 | 457.14 | 566.51 | - | 0.37× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `es_matched_shard` | 441.1 | 36.22 | 35.02 | 52.11 | 62.06 | 98.41 | 2.72× | - |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `redis_shard` | 299.5 | 53.09 | 49.06 | 91.29 | 127.20 | 156.32 | 1.85× | 0.68× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `qdrant_shard` | 142.5 | 111.83 | 109.87 | 162.74 | 189.81 | 208.17 | 0.88× | 0.32× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `milvus_shard` | 215.0 | 74.19 | 68.25 | 125.11 | 158.45 | 204.20 | 1.33× | 0.49× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `vespa_shard` | 221.3 | 72.14 | 68.01 | 109.20 | 153.16 | 194.52 | 1.37× | 0.50× |

---

## Full Results — Concurrency 1 (Single-Query Latency)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 119.8 | 8.32 | 8.35 | 10.80 | 12.31 | 13.39 | - | 0.67× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 179.0 | 5.56 | 5.44 | 6.73 | 9.22 | 10.25 | 1.49× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 157.6 | 6.27 | 6.06 | 8.12 | 10.69 | 14.48 | 1.32× | 0.88× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 42.9 | 23.24 | 10.50 | 49.84 | 51.32 | 53.08 | 0.36× | 0.24× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 97.7 | 10.21 | 9.48 | 15.30 | 20.83 | 24.90 | 0.82× | 0.55× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 90.9 | 10.97 | 10.29 | 15.14 | 18.47 | 20.09 | 0.76× | 0.51× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 131.9 | 7.56 | 6.95 | 10.15 | 12.73 | 46.98 | - | 0.65× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 202.9 | 4.91 | 4.83 | 5.58 | 6.02 | 8.54 | 1.54× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 183.6 | 5.38 | 5.23 | 7.02 | 8.30 | 9.78 | 1.39× | 0.90× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 20.6 | 48.39 | 48.34 | 51.81 | 54.50 | 58.01 | 0.16× | 0.10× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 100.7 | 9.90 | 8.94 | 14.02 | 24.46 | 30.48 | 0.76× | 0.50× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 91.1 | 10.95 | 10.23 | 15.29 | 18.34 | 19.30 | 0.69× | 0.45× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 136.9 | 7.28 | 6.93 | 10.21 | 11.38 | 12.03 | - | 0.66× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 206.1 | 4.84 | 4.61 | 6.28 | 7.92 | 8.80 | 1.51× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 172.7 | 5.75 | 5.55 | 7.46 | 8.53 | 12.77 | 1.26× | 0.84× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 108.0 | 9.23 | 8.64 | 12.10 | 15.37 | 50.77 | 0.79× | 0.52× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 94.7 | 10.54 | 9.93 | 14.36 | 19.54 | 24.54 | 0.69× | 0.46× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 91.2 | 10.95 | 10.15 | 14.98 | 19.37 | 72.85 | 0.67× | 0.44× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 154.3 | 6.46 | 6.16 | 8.79 | 11.36 | 12.66 | - | 0.70× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 219.1 | 4.55 | 4.42 | 5.45 | 6.55 | 6.96 | 1.42× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 154.8 | 6.41 | 5.69 | 10.53 | 13.71 | 17.78 | 1.00× | 0.71× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 118.6 | 8.41 | 7.96 | 10.98 | 13.70 | 17.55 | 0.77× | 0.54× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 89.9 | 11.10 | 9.48 | 14.98 | 29.11 | 121.67 | 0.58× | 0.41× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 98.7 | 10.12 | 9.48 | 13.90 | 17.48 | 20.04 | 0.64× | 0.45× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 183.2 | 5.45 | 5.26 | 7.66 | 10.58 | 12.14 | - | 0.79× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 231.8 | 4.30 | 4.15 | 5.49 | 7.23 | 7.68 | 1.27× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 85.9 | 11.59 | 11.10 | 16.14 | 20.37 | 21.87 | 0.47× | 0.37× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 44.4 | 22.48 | 9.79 | 49.24 | 53.35 | 56.90 | 0.24× | 0.19× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 93.3 | 10.69 | 9.98 | 14.74 | 18.36 | 22.80 | 0.51× | 0.40× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 73.1 | 13.65 | 12.99 | 18.87 | 20.34 | 21.23 | 0.40× | 0.32× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 187.6 | 5.32 | 4.95 | 8.54 | 11.17 | 13.07 | - | 0.78× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 239.0 | 4.17 | 4.01 | 5.25 | 6.49 | 7.69 | 1.27× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 91.0 | 10.95 | 10.58 | 13.85 | 15.45 | 17.58 | 0.48× | 0.38× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 20.5 | 48.65 | 48.29 | 51.43 | 53.61 | 54.54 | 0.11× | 0.09× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 102.9 | 9.70 | 8.97 | 14.26 | 19.79 | 41.55 | 0.55× | 0.43× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 88.5 | 11.28 | 10.59 | 15.34 | 19.41 | 23.52 | 0.47× | 0.37× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 106.5 | 9.38 | 9.20 | 12.86 | 14.96 | 16.23 | - | 0.68× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 155.6 | 6.42 | 6.08 | 7.96 | 10.26 | 28.56 | 1.46× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 137.4 | 7.24 | 6.27 | 10.95 | 14.09 | 73.78 | 1.29× | 0.88× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 98.7 | 10.11 | 9.38 | 13.80 | 20.75 | 49.67 | 0.93× | 0.63× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 90.9 | 10.99 | 10.15 | 14.68 | 31.25 | 40.36 | 0.85× | 0.58× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 83.2 | 12.01 | 11.58 | 16.12 | 18.54 | 19.59 | 0.78× | 0.53× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 134.5 | 7.42 | 6.76 | 10.55 | 11.68 | 12.00 | - | 0.69× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 195.8 | 5.09 | 5.01 | 5.98 | 6.43 | 7.82 | 1.46× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 156.3 | 6.36 | 5.86 | 9.03 | 11.04 | 13.57 | 1.16× | 0.80× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 104.8 | 9.52 | 8.82 | 12.45 | 14.11 | 69.73 | 0.78× | 0.54× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 96.3 | 10.37 | 9.19 | 16.01 | 28.31 | 31.81 | 0.72× | 0.49× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 91.8 | 10.87 | 10.22 | 14.92 | 16.61 | 21.46 | 0.68× | 0.47× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 99.8 | 10.01 | 9.60 | 13.30 | 14.18 | 16.12 | - | 0.80× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 124.8 | 8.00 | 7.83 | 8.99 | 9.58 | 22.05 | 1.25× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 121.3 | 8.21 | 7.51 | 11.40 | 15.54 | 19.32 | 1.22× | 0.97× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 50.2 | 19.90 | 18.01 | 27.01 | 78.06 | 86.68 | 0.50× | 0.40× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 78.6 | 12.70 | 11.82 | 18.38 | 28.26 | 35.62 | 0.79× | 0.63× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 84.4 | 11.82 | 11.45 | 16.08 | 17.60 | 18.66 | 0.85× | 0.68× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 114.1 | 8.75 | 7.85 | 12.70 | 17.47 | 25.21 | - | 0.76× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 150.1 | 6.65 | 6.50 | 7.60 | 8.74 | 18.95 | 1.32× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 123.6 | 8.05 | 7.25 | 12.57 | 13.83 | 17.68 | 1.08× | 0.82× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 66.1 | 15.09 | 13.92 | 21.32 | 26.86 | 90.69 | 0.58× | 0.44× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 87.8 | 11.37 | 10.46 | 15.43 | 22.70 | 28.60 | 0.77× | 0.59× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 85.7 | 11.65 | 11.11 | 15.95 | 18.32 | 19.03 | 0.75× | 0.57× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `es_coord` | 80.7 | 12.38 | 11.73 | 19.47 | 25.40 | 29.59 | - | 0.75× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `es_matched_coord` | 107.2 | 9.31 | 8.63 | 12.47 | 16.78 | 19.36 | 1.33× | - |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `redis_coord` | 95.3 | 10.45 | 9.50 | 15.55 | 29.73 | 70.23 | 1.18× | 0.89× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `qdrant_coord` | 59.8 | 16.68 | 15.15 | 26.14 | 32.90 | 33.93 | 0.74× | 0.56× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `milvus_coord` | 68.3 | 14.61 | 13.05 | 22.21 | 40.07 | 84.24 | 0.85× | 0.64× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `vespa_coord` | 74.2 | 13.46 | 12.65 | 20.65 | 25.32 | 27.66 | 0.92× | 0.69× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `es_shard` | 93.9 | 10.64 | 10.17 | 16.95 | 21.91 | 26.54 | - | 0.72× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `es_matched_shard` | 130.8 | 7.63 | 7.16 | 9.84 | 18.10 | 27.91 | 1.39× | - |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `redis_shard` | 108.9 | 9.14 | 8.31 | 14.02 | 19.20 | 20.13 | 1.16× | 0.83× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `qdrant_shard` | 51.7 | 19.30 | 16.76 | 33.90 | 54.23 | 91.55 | 0.55× | 0.40× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `milvus_shard` | 63.4 | 15.74 | 13.72 | 28.05 | 42.02 | 46.96 | 0.68× | 0.48× |
| 6. Live Traffic (Hybrid Full + 60 writes/s) | `vespa_shard` | 63.8 | 15.65 | 12.79 | 25.49 | 84.41 | 104.98 | 0.68× | 0.49× |

---

## Reproducing the Benchmark

```bash
# Run the complete production sequential isolated suite (default: 250k x 768d, c=1,16,32, 60 live writes/s, TLS/H2, AOF)
./benchmark/run-benchmark.sh

# Run a targeted sequential subset (e.g., compute-matched ES vs Qdrant and Vespa only)
./benchmark/run-benchmark.sh --engines=es,es_matched,qdrant,vespa

# Run a fast smaller-scale check (e.g., 50k x 384d, read-only)
./benchmark/run-benchmark.sh --docs=50000 --dims=384 --concurrency=1,8 --live-write-rate=0

# Regenerate all three SVG charts from benchmark/results/latest.json
python3 benchmark/generate-charts.py
```

Raw merged benchmark output is written locally to `benchmark/results/latest.json` (gitignored).
