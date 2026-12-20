# Dual-mode KNN benchmarks

We tested Elasticsearch 9.2.1 with native vector search and with Redis, Qdrant, Milvus, and Vespa. Each run used the same 250,000 vectors, 200 query vectors and six workloads. The two native configurations let you compare offloading with keeping six Elasticsearch CPUs or giving all twelve server CPUs to Elasticsearch.

**Run started** 2026-12-20 21:08 UTC · **Plugin revision** [`0a01c15`](https://github.com/erayarslan/elasticsearch-external-knn/commit/0a01c15974c9028ed6fcdd95fa301380b69d2ca8) · **Host** 16 vCPUs (AMD Ryzen 9 7945HX), 47 GiB RAM. Each configuration has one completed run on a shared host. CPU pinning separates the benchmark components, but other host activity can affect timings.

![Production Search Throughput Comparison — Coordinator vs. Shard Mode](charts/throughput-comparison.svg)

![Production Latency Comparison (p50 & p99 ms) — Coordinator vs. Shard Mode](charts/latency-comparison.svg)

![Production Mode Tradeoff & Elasticsearch Offload Savings](charts/footprint-and-modes.svg)

---

## Sequential execution and CPU allocation

[run-benchmark.sh](run-benchmark.sh) starts a fresh Docker Compose stack for each configuration in the order shown below. Only one backend runs at a time. Each Elasticsearch node has a 2 GiB heap.

| Configuration | Elasticsearch CPU IDs by node | Backend CPU IDs by node | Total server CPUs | Memory limit per ES node |
|---|---|---|---:|---:|
| Native ES 6c (`es`) | `0,1` / `2,3` / `4,5` | — | 6 | 5 GiB |
| Native ES 12c (`es_matched`) | `0,1,6,7` / `2,3,8,9` / `4,5,10,11` | — | 12 | 6 GiB |
| Redis, Qdrant, Milvus, Vespa (separate runs) | `0,1` / `2,3` / `4,5` | `6,7` / `8,9` / `10,11` | 12 | 5 GiB |

The benchmark client uses CPUs `12–15` and a 4 GiB heap. The 12-CPU comparison matches CPU counts only. Each external backend also has its own memory limit per node (4 GiB for Redis and Qdrant, 5 GiB for Milvus and Vespa).

For each configuration, [ExternalVsEsKnnLocalBenchmark](../plugin/src/test/java/org/elasticsearch/plugin/externalknn/benchmark/ExternalVsEsKnnLocalBenchmark.java) indexes the dataset, checks recall, scores and filter correctness, then runs the five read workloads followed by the live workload. The script removes each stack and its Docker volumes after the run. [merge-results.py](merge-results.py) combines the six reports.

---

## Methodology

| Parameter | Configuration |
|---|---|
| **Dataset** | `250,000` clustered Gaussian unit-normalized `768d FLOAT32` vectors (`256` clusters, cosine similarity, 732.4 MiB of raw vectors) and `200` unseen query vectors |
| **Document schema** | `ext_id` (long), `category` (`cat_0..cat_9`, 10% each), `in_stock` (bool, independent 50%), `price` (`10.0..1000.0`), `title` (text, ES only), `embedding` (`768d FLOAT32`) |
| **HNSW** | `M = 16`, `ef_construction = 100`, `ef_search = 100` across ES (`num_candidates`), Redis (`EF_RUNTIME`), Qdrant (`hnsw_ef`), Milvus (`ef`), and Vespa (`targetHits + exploreAdditionalHits`) |
| **Segments and caching** | No force merge. ES refresh is disabled for bulk indexing and set to `1s` for search. The ES request cache is disabled. Both external modes use the default [segment ID lookup cache](../docs/CONFIGURATION.md#segment-id-lookups) for eligible segments. Each search fetches fresh backend hits and scores. |
| **Routing** | Each external index sets `index.external_knn.routing_id_field` to `ext_id`. The decimal value of `ext_id` is also the document `_id` with default routing, so the coordinator can partition results by shard. |
| **Workloads** | 1. Pure KNN (`k=10`) · 2. High-K (`k=100`) · 3. Filtered 1% (`cat_0 AND in_stock=true AND price ∈ [100, 300]`, `k=10`) · 4. Hybrid (BM25 + KNN, `k=100`) · 5. Hybrid Full (adds aggregations and rescoring) · 6. Live Traffic (Hybrid Full with a target of 60 document upserts/s to ES and the active backend) |
| **Warmup** | Each mode runs 450 pure KNN and 225 Hybrid Full queries, then 50 warmup queries per scenario before measuring that scenario at the three concurrency levels. |
| **Measurements** | At concurrency 1, each mode runs 200 measured queries per read scenario and 150 for live traffic. At concurrency 16 and 32, each mode runs 500 measured queries per read scenario and at least 500 requests over at least 5 seconds for live traffic. |

### Backend settings

| Backend | Transport, persistence and indexes |
|---|---|
| Redis 8.4.0 | Plaintext binary RESP2 over TCP, AOF `everysec`, `--io-threads 1`, `--search-workers 2`, automatic hybrid policy |
| Qdrant 1.13.4 | HTTP/2 over TLS, WAL, `on_disk = false`, synchronous `?wait=true` live writes, default optimizer and payload indexes on `category`, `in_stock` and `price` |
| Milvus 2.5.10 | HTTP/2 over TLS on `:19532`, embedded etcd, `INVERTED` on `category` and `in_stock`, `STL_SORT` on `price`, `consistencyLevel = Eventually` |
| Vespa 8 | HTTP/2 over TLS on `:8443`, Proton WAL, `fast-search` on `category`, `in_stock` and `price`, `id_from_match_features = true`, `hex` tensors |

Vespa used a temporary 5 GiB disk-backed ext4 filesystem on the same host, with a separate directory mounted at `/opt/vespa/var` for each node. This kept disk usage below Vespa’s 95% limit with the WAL enabled. The separate storage path can affect feed and live-write timings.

### Execution modes

- **Coordinator (`_coord`)** merges external results into a global top `k`. Native ES uses top-level `knn` for all six scenarios and adds a `query` for hybrid search.
- **Shard (`_shard`)** asks each of three aligned shards for up to `k` local hits. ES reduces up to `3 × k` candidates to ten results. Native ES uses `query.knn` in scenarios 1–3 and `query.bool.should[].knn` in scenarios 4–6.

See [Global vs. per-shard top k](../docs/ARCHITECTURE.md#global-top-k-coordinator-vs-per-shard-local-top-k-shard).

---

## Key Production Takeaways

- **Throughput at concurrency 16 and 32.** Redis led five of six workloads in both modes. At concurrency 32, Redis handled 863.0 QPS for pure KNN in shard mode and 634.9 QPS in coordinator mode. For High-K, coordinator mode reached 995.2 QPS and shard mode reached 723.6 QPS.
- **Selective filters.** Native ES 12c led the 1% filter at all three concurrency levels in both modes. At concurrency 32, it reached 985.2 QPS in coordinator mode and 939.4 QPS in shard mode. Qdrant led the external backends at 770.6 and 449.2 QPS, respectively.
- **Live search.** At concurrency 32, Redis shard mode had the highest throughput (315.4 QPS) and lowest p99 (175.24 ms). In coordinator mode, Redis and Vespa reached 302.3 and 293.6 QPS. Native ES 12c had the lowest coordinator p99 at 187.81 ms, closely followed by Redis at 188.77 ms.
- **Run-to-run variation.** The [previous run](https://github.com/erayarslan/elasticsearch-external-knn/blob/0a01c15974c9028ed6fcdd95fa301380b69d2ca8/benchmark/README.md) measured 652.0 QPS for the same ES 12c filtered coordinator workload at concurrency 32. With the same plugin and workload code, throughput rose to 985.2 QPS in this run. Compare configurations within the same run because timings on the shared host can vary.

### Live traffic at concurrency 32

The writer targets **60 upserts/s**. The harness reports one achieved write rate per configuration over the entire live phase, including warmup, both modes and all concurrency levels. The QPS and p99 figures below cover only concurrency 32.

| Configuration | Writes/s | Coordinator QPS | Coordinator p99 (ms) | Shard QPS | Shard p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| ES 6c | 59.92 | 174.3 | 284.43 | 187.7 | 276.50 |
| ES 12c | 58.07 | 238.8 | 187.81 | 244.6 | 220.21 |
| Redis | 59.56 | 302.3 | 188.77 | 315.4 | 175.24 |
| Qdrant | 55.31 | 170.9 | 376.37 | 128.3 | 487.49 |
| Milvus | 56.53 | 158.0 | 364.60 | 128.3 | 484.33 |
| Vespa | 55.61 | 293.6 | 220.30 | 218.5 | 253.21 |

---

## Indexing time and footprint

| Tier | Index or feed time | ES index size | Backend memory across three nodes |
|---|---:|---:|---|
| Native ES 6c | 91.95 s | 765.7 MiB | — |
| Native ES 12c | 72.81 s | 765.9 MiB | — |
| ES with `external_knn` (mean) | 10.68 s | 20.2 MiB | — |
| Redis | 29.50 s | — | 1,947.7 MiB used / 1,912.8 MiB RSS |
| Qdrant | 140.75 s | — | 355.7 MiB allocated / 775.2 MiB resident |
| Milvus | 97.47 s | — | 96.1 MiB Go allocations / 1,876.1 MiB RSS |
| Vespa | 164.14 s feed + 75.37 s deploy | — | 370.6 MiB used / 1,199.9 MiB Proton allocation |

The Elasticsearch index without vectors used **97.4% less disk** than native ES 6c. ES bulk indexing was **8.6×** as fast as native ES 6c and **6.8×** as fast as ES 12c. The `external_knn` row averages the four ES runs and excludes the separate backend feed time and storage.

The harness sums each backend’s reported counters across nodes. Redis reports `used_memory_rss`, Qdrant reports `memory_resident_bytes`, and Milvus reports `process_resident_memory_bytes`. Vespa reports Proton allocation, excluding the container and config server JVM heaps. These figures cover different parts of memory usage.

---

## Recall@10 and score accuracy

Before live writes, the benchmark compares the top ten results for 50 unseen queries against exact brute-force cosine search. For external backends, the harness also measures the largest absolute score difference on hits shared with the reference. The table uses the score differences rounded to nine decimal places in the JSON report.

| Engine and mode | Recall@10 | Max absolute score difference | Overlapping hits |
| --- | ---: | ---: | ---: |
| `es_coord` | 100.00% | — | — |
| `es_shard` | 100.00% | — | — |
| `es_matched_coord` | 100.00% | — | — |
| `es_matched_shard` | 100.00% | — | — |
| `redis_coord` | 100.00% | `1.00e-07` | 500 / 500 |
| `redis_shard` | 100.00% | `1.00e-07` | 500 / 500 |
| `qdrant_coord` | 100.00% | `8.90e-08` | 500 / 500 |
| `qdrant_shard` | 100.00% | `8.90e-08` | 500 / 500 |
| `milvus_coord` | 100.00% | `1.04e-07` | 500 / 500 |
| `milvus_shard` | 100.00% | `1.04e-07` | 500 / 500 |
| `vespa_coord` | 100.00% | `9.10e-08` | 500 / 500 |
| `vespa_shard` | 100.00% | `9.10e-08` | 500 / 500 |

All 12 engine and mode combinations passed the 1% filter check. The benchmark completed 99,221 measured searches with no degradation headers, failed shards, timeouts or live-write errors.

The following tables compare QPS with each native ES baseline **in the same scenario, mode and concurrency**. Ratios use the values in the JSON report before rounding for display.

---

## Full Results — Concurrency 32 (High-Load Production)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 301.9 | 104.97 | 103.78 | 145.43 | 163.43 | 206.75 | - | 0.91× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 332.6 | 95.02 | 92.89 | 132.54 | 154.23 | 159.22 | 1.10× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 634.9 | 49.80 | 35.64 | 156.29 | 246.24 | 268.55 | 2.10× | 1.91× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 422.1 | 72.79 | 66.97 | 132.81 | 163.28 | 172.68 | 1.40× | 1.27× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 306.5 | 102.81 | 101.15 | 174.48 | 196.97 | 203.19 | 1.02× | 0.92× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 518.8 | 60.03 | 58.35 | 91.76 | 102.06 | 115.26 | 1.72× | 1.56× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 356.1 | 89.04 | 87.95 | 108.00 | 126.75 | 148.57 | - | 0.97× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 367.5 | 86.38 | 85.43 | 118.77 | 138.67 | 162.88 | 1.03× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 863.0 | 36.01 | 34.45 | 50.95 | 57.53 | 67.45 | 2.42× | 2.35× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 302.4 | 103.19 | 97.90 | 167.29 | 186.81 | 234.42 | 0.85× | 0.82× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 245.7 | 128.49 | 119.61 | 215.34 | 264.50 | 309.66 | 0.69× | 0.67× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 251.3 | 126.28 | 122.66 | 182.59 | 215.26 | 256.13 | 0.71× | 0.68× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 343.1 | 92.36 | 90.13 | 125.90 | 159.09 | 198.97 | - | 1.00× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 342.4 | 92.52 | 90.02 | 131.91 | 157.26 | 203.67 | 1.00× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 995.2 | 31.16 | 28.79 | 52.07 | 61.95 | 65.56 | 2.90× | 2.91× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 501.8 | 59.42 | 56.53 | 91.06 | 104.10 | 119.40 | 1.46× | 1.47× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 384.0 | 79.75 | 76.93 | 120.30 | 137.89 | 154.43 | 1.12× | 1.12× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 561.9 | 56.46 | 52.99 | 95.21 | 130.73 | 157.80 | 1.64× | 1.64× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 330.2 | 96.36 | 92.71 | 147.47 | 166.29 | 197.31 | - | 0.84× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 391.1 | 81.00 | 78.09 | 110.03 | 128.34 | 156.74 | 1.18× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 723.6 | 43.19 | 41.85 | 62.88 | 71.93 | 80.45 | 2.19× | 1.85× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 374.8 | 84.01 | 82.58 | 114.67 | 137.00 | 156.27 | 1.13× | 0.96× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 294.4 | 108.10 | 102.50 | 163.27 | 189.63 | 201.70 | 0.89× | 0.75× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 304.2 | 103.80 | 98.54 | 150.98 | 180.13 | 199.90 | 0.92× | 0.78× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 559.1 | 56.66 | 55.27 | 83.52 | 95.90 | 115.12 | - | 0.57× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 985.2 | 31.95 | 30.32 | 50.32 | 58.06 | 66.35 | 1.76× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 313.3 | 99.70 | 95.42 | 158.45 | 189.21 | 202.06 | 0.56× | 0.32× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 770.6 | 38.94 | 37.02 | 60.40 | 69.06 | 77.92 | 1.38× | 0.78× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 441.7 | 71.15 | 62.39 | 142.67 | 170.31 | 180.68 | 0.79× | 0.45× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 546.7 | 57.34 | 53.69 | 93.59 | 125.12 | 194.89 | 0.98× | 0.55× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 600.7 | 52.91 | 48.53 | 90.43 | 106.42 | 121.50 | - | 0.64× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 939.4 | 33.58 | 31.30 | 60.86 | 70.80 | 84.14 | 1.56× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 287.4 | 110.88 | 106.56 | 170.95 | 203.27 | 226.00 | 0.48× | 0.31× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 449.2 | 68.24 | 65.28 | 102.01 | 121.23 | 150.48 | 0.75× | 0.48× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 288.1 | 110.21 | 102.34 | 174.67 | 205.37 | 242.65 | 0.48× | 0.31× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 247.4 | 128.29 | 121.22 | 188.25 | 241.03 | 259.19 | 0.41× | 0.26× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 290.6 | 109.49 | 107.01 | 151.07 | 169.25 | 181.85 | - | 0.86× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 336.6 | 94.39 | 95.02 | 121.34 | 137.41 | 176.33 | 1.16× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 856.6 | 36.56 | 34.56 | 56.98 | 65.10 | 72.07 | 2.95× | 2.54× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 486.3 | 62.23 | 61.55 | 89.82 | 105.47 | 118.05 | 1.67× | 1.44× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 356.6 | 87.96 | 83.31 | 154.23 | 194.90 | 217.84 | 1.23× | 1.06× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 565.2 | 55.82 | 53.90 | 88.50 | 103.86 | 130.19 | 1.95× | 1.68× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 325.1 | 97.62 | 95.45 | 141.25 | 173.69 | 204.35 | - | 0.88× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 368.1 | 86.65 | 84.04 | 122.28 | 139.84 | 184.75 | 1.13× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 651.2 | 48.69 | 46.80 | 66.81 | 71.64 | 80.61 | 2.00× | 1.77× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 354.6 | 89.22 | 85.67 | 125.58 | 151.51 | 156.52 | 1.09× | 0.96× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 293.8 | 106.87 | 96.85 | 175.63 | 222.06 | 270.63 | 0.90× | 0.80× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 274.2 | 115.03 | 108.75 | 167.89 | 205.67 | 228.62 | 0.84× | 0.75× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 216.3 | 146.97 | 143.05 | 196.90 | 218.03 | 243.72 | - | 0.80× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 271.4 | 116.14 | 114.85 | 144.37 | 155.59 | 165.75 | 1.25× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 480.7 | 65.81 | 64.97 | 89.83 | 98.13 | 113.82 | 2.22× | 1.77× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 375.6 | 84.40 | 86.36 | 115.01 | 122.15 | 127.08 | 1.74× | 1.38× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 179.5 | 176.77 | 140.82 | 438.38 | 471.11 | 479.23 | 0.83× | 0.66× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 422.1 | 74.38 | 72.42 | 107.18 | 118.21 | 128.30 | 1.95× | 1.56× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 233.7 | 136.21 | 127.53 | 203.93 | 226.44 | 260.47 | - | 0.78× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 299.4 | 105.65 | 103.45 | 142.87 | 166.81 | 197.70 | 1.28× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 414.0 | 76.63 | 73.82 | 104.92 | 121.15 | 159.19 | 1.77× | 1.38× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 253.4 | 124.73 | 113.98 | 202.30 | 224.08 | 234.28 | 1.08× | 0.85× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 194.9 | 163.49 | 166.19 | 229.86 | 311.19 | 344.39 | 0.83× | 0.65× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 238.3 | 133.45 | 124.23 | 219.58 | 227.80 | 324.97 | 1.02× | 0.80× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 174.3 | 182.65 | 174.82 | 251.87 | 284.43 | 365.87 | - | 0.73× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 238.8 | 133.54 | 132.55 | 167.67 | 187.81 | 205.71 | 1.37× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 302.3 | 104.66 | 97.24 | 171.78 | 188.77 | 224.32 | 1.73× | 1.27× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 170.9 | 186.15 | 170.58 | 327.80 | 376.37 | 448.92 | 0.98× | 0.72× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 158.0 | 201.21 | 207.47 | 342.25 | 364.60 | 375.16 | 0.91× | 0.66× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 293.6 | 108.80 | 99.06 | 191.01 | 220.30 | 254.70 | 1.68× | 1.23× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 187.7 | 169.76 | 166.03 | 227.80 | 276.50 | 315.38 | - | 0.77× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 244.6 | 130.52 | 126.35 | 187.07 | 220.21 | 240.98 | 1.30× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 315.4 | 100.76 | 95.73 | 153.28 | 175.24 | 196.89 | 1.68× | 1.29× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 128.3 | 248.86 | 235.83 | 370.68 | 487.49 | 561.71 | 0.68× | 0.52× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 128.3 | 247.75 | 232.71 | 391.25 | 484.33 | 563.15 | 0.68× | 0.52× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 218.5 | 145.78 | 139.81 | 210.35 | 253.21 | 306.08 | 1.16× | 0.89× |

---

## Full Results — Concurrency 16 (Moderate Production Load)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 239.4 | 66.55 | 63.59 | 108.75 | 126.58 | 150.96 | - | 0.78× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 305.8 | 52.04 | 50.34 | 76.10 | 85.72 | 97.09 | 1.28× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 704.3 | 22.50 | 21.15 | 38.36 | 42.57 | 48.14 | 2.94× | 2.30× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 375.1 | 41.37 | 38.68 | 65.44 | 73.33 | 78.57 | 1.57× | 1.23× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 310.0 | 51.32 | 47.37 | 91.50 | 113.41 | 127.58 | 1.29× | 1.01× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 418.5 | 37.83 | 35.13 | 61.51 | 72.14 | 93.44 | 1.75× | 1.37× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 275.2 | 57.70 | 57.89 | 81.92 | 93.37 | 107.15 | - | 0.78× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 351.2 | 45.30 | 44.32 | 65.67 | 74.02 | 86.78 | 1.28× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 477.3 | 33.28 | 26.17 | 73.43 | 194.16 | 200.10 | 1.73× | 1.36× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 289.0 | 53.95 | 51.52 | 81.04 | 94.29 | 124.04 | 1.05× | 0.82× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 256.8 | 61.89 | 58.80 | 91.40 | 106.56 | 115.93 | 0.93× | 0.73× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 249.6 | 63.86 | 60.87 | 94.20 | 105.12 | 112.22 | 0.91× | 0.71× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 299.0 | 53.24 | 51.06 | 79.69 | 89.73 | 101.27 | - | 0.86× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 346.3 | 45.88 | 43.72 | 70.38 | 80.52 | 97.98 | 1.16× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 778.4 | 20.35 | 19.12 | 34.01 | 40.96 | 45.85 | 2.60× | 2.25× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 427.3 | 37.20 | 35.69 | 57.56 | 64.06 | 68.18 | 1.43× | 1.23× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 324.0 | 49.12 | 44.42 | 93.76 | 114.52 | 127.86 | 1.08× | 0.94× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 469.7 | 33.79 | 31.90 | 53.31 | 62.48 | 72.36 | 1.57× | 1.36× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 346.5 | 45.82 | 44.45 | 66.12 | 76.24 | 88.35 | - | 0.93× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 372.6 | 42.69 | 39.59 | 64.73 | 73.60 | 83.81 | 1.08× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 701.2 | 22.63 | 21.16 | 37.69 | 45.40 | 51.56 | 2.02× | 1.88× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 362.8 | 43.81 | 41.37 | 66.19 | 82.32 | 97.17 | 1.05× | 0.97× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 271.8 | 58.48 | 55.81 | 87.47 | 112.02 | 135.53 | 0.78× | 0.73× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 249.0 | 63.83 | 58.99 | 119.08 | 133.21 | 185.24 | 0.72× | 0.67× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 431.7 | 36.79 | 35.14 | 58.95 | 67.17 | 79.74 | - | 0.61× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 707.5 | 22.45 | 19.77 | 52.10 | 69.95 | 76.01 | 1.64× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 315.6 | 50.12 | 47.06 | 75.20 | 87.03 | 96.09 | 0.73× | 0.45× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 513.5 | 30.41 | 25.23 | 52.77 | 114.94 | 132.39 | 1.19× | 0.73× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 372.7 | 42.50 | 37.53 | 81.95 | 94.88 | 109.78 | 0.86× | 0.53× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 423.6 | 37.36 | 35.98 | 58.21 | 65.62 | 76.66 | 0.98× | 0.60× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 487.8 | 32.56 | 30.88 | 53.23 | 63.24 | 69.89 | - | 0.61× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 796.4 | 19.91 | 18.14 | 36.90 | 42.66 | 50.55 | 1.63× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 236.8 | 67.38 | 63.19 | 112.50 | 132.95 | 144.08 | 0.49× | 0.30× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 381.0 | 40.77 | 36.25 | 70.64 | 119.22 | 133.41 | 0.78× | 0.48× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 258.6 | 61.53 | 57.73 | 111.37 | 135.77 | 158.66 | 0.53× | 0.32× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 239.6 | 66.45 | 62.60 | 106.22 | 114.73 | 133.96 | 0.49× | 0.30× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 251.9 | 63.11 | 61.98 | 89.69 | 101.50 | 117.84 | - | 0.81× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 311.9 | 51.00 | 49.82 | 70.57 | 76.50 | 88.09 | 1.24× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 619.7 | 25.63 | 21.20 | 45.42 | 110.79 | 125.59 | 2.46× | 1.99× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 390.9 | 40.59 | 37.47 | 62.62 | 96.56 | 111.90 | 1.55× | 1.25× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 311.0 | 51.12 | 46.32 | 93.35 | 100.56 | 112.65 | 1.23× | 1.00× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 472.7 | 33.55 | 32.51 | 50.16 | 57.34 | 69.90 | 1.88× | 1.52× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 287.4 | 55.37 | 53.67 | 83.55 | 94.70 | 105.53 | - | 0.86× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 336.0 | 47.31 | 45.92 | 71.36 | 81.50 | 92.09 | 1.17× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 588.4 | 26.93 | 25.86 | 41.00 | 46.94 | 53.19 | 2.05× | 1.75× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 309.5 | 51.30 | 46.34 | 94.34 | 139.89 | 152.67 | 1.08× | 0.92× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 284.0 | 56.06 | 51.98 | 97.39 | 121.28 | 160.62 | 0.99× | 0.85× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 261.2 | 60.58 | 58.40 | 89.06 | 114.73 | 119.37 | 0.91× | 0.78× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 223.7 | 70.87 | 70.31 | 93.75 | 101.39 | 123.69 | - | 0.83× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 268.6 | 59.09 | 57.82 | 81.46 | 87.72 | 100.04 | 1.20× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 416.6 | 38.22 | 37.04 | 59.24 | 66.12 | 74.18 | 1.86× | 1.55× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 279.7 | 56.84 | 52.55 | 111.16 | 128.93 | 143.16 | 1.25× | 1.04× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 229.7 | 68.41 | 61.91 | 122.88 | 152.31 | 165.15 | 1.03× | 0.86× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 393.0 | 40.31 | 38.27 | 61.61 | 73.00 | 95.48 | 1.76× | 1.46× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 238.9 | 66.45 | 65.52 | 93.25 | 119.45 | 133.42 | - | 0.89× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 269.3 | 59.08 | 56.88 | 91.34 | 103.46 | 108.91 | 1.13× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 355.0 | 44.38 | 37.86 | 102.71 | 134.79 | 146.81 | 1.49× | 1.32× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 265.1 | 58.66 | 57.25 | 84.02 | 93.40 | 110.67 | 1.11× | 0.98× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 76.4 | 206.52 | 178.82 | 424.27 | 484.28 | 535.40 | 0.32× | 0.28× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 217.8 | 72.91 | 67.78 | 106.72 | 204.24 | 223.34 | 0.91× | 0.81× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 167.9 | 95.07 | 92.57 | 131.78 | 160.06 | 182.81 | - | 0.73× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 231.3 | 69.03 | 68.20 | 95.02 | 109.31 | 140.60 | 1.38× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 295.2 | 54.06 | 49.97 | 106.02 | 131.58 | 196.52 | 1.76× | 1.28× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 159.5 | 99.76 | 95.69 | 167.18 | 218.04 | 274.19 | 0.95× | 0.69× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 150.7 | 105.94 | 101.40 | 181.37 | 213.15 | 232.61 | 0.90× | 0.65× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 261.8 | 60.99 | 57.28 | 108.75 | 135.95 | 187.03 | 1.56× | 1.13× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 194.3 | 82.21 | 80.50 | 117.37 | 139.22 | 157.38 | - | 0.79× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 246.1 | 64.83 | 63.87 | 91.93 | 104.28 | 138.69 | 1.27× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 294.3 | 54.25 | 49.42 | 96.97 | 150.85 | 175.25 | 1.52× | 1.20× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 144.9 | 109.94 | 102.93 | 173.70 | 211.72 | 236.66 | 0.75× | 0.59× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 116.3 | 137.25 | 126.45 | 224.69 | 353.18 | 442.87 | 0.60× | 0.47× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 194.6 | 81.90 | 76.39 | 141.23 | 163.37 | 231.41 | 1.00× | 0.79× |

---

## Full Results — Concurrency 1 (Single-Query Latency)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 95.0 | 10.48 | 9.60 | 19.02 | 23.05 | 25.23 | - | 0.79× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 121.0 | 8.20 | 7.42 | 13.26 | 19.56 | 21.97 | 1.27× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 138.1 | 7.18 | 6.29 | 13.76 | 17.03 | 24.97 | 1.45× | 1.14× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 40.4 | 24.67 | 12.96 | 54.51 | 61.82 | 66.45 | 0.43× | 0.33× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 35.2 | 28.36 | 22.63 | 51.55 | 162.93 | 363.77 | 0.37× | 0.29× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 75.6 | 13.18 | 11.82 | 21.31 | 29.28 | 33.58 | 0.80× | 0.62× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 108.6 | 9.16 | 8.34 | 15.99 | 24.19 | 30.21 | - | 0.77× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 140.4 | 7.06 | 6.38 | 10.87 | 16.34 | 26.76 | 1.29× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 152.9 | 6.48 | 5.66 | 11.82 | 18.27 | 22.64 | 1.41× | 1.09× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 19.5 | 51.31 | 50.15 | 57.72 | 59.98 | 64.15 | 0.18× | 0.14× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 77.9 | 12.78 | 10.94 | 21.74 | 29.49 | 42.14 | 0.72× | 0.55× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 75.7 | 13.15 | 11.63 | 24.07 | 31.39 | 33.38 | 0.70× | 0.54× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 110.1 | 9.03 | 8.09 | 16.27 | 20.20 | 23.84 | - | 0.84× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 131.5 | 7.56 | 6.61 | 13.19 | 21.52 | 35.65 | 1.19× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 142.6 | 6.98 | 6.04 | 12.17 | 18.95 | 20.69 | 1.30× | 1.08× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 101.9 | 9.78 | 8.44 | 17.01 | 22.67 | 54.01 | 0.93× | 0.78× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 84.8 | 11.76 | 9.70 | 20.67 | 37.86 | 86.36 | 0.77× | 0.64× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 77.4 | 12.88 | 11.01 | 21.88 | 27.37 | 106.25 | 0.70× | 0.59× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 126.6 | 7.85 | 6.92 | 14.48 | 18.88 | 23.38 | - | 0.86× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 147.5 | 6.72 | 6.00 | 12.02 | 15.24 | 15.74 | 1.17× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 151.4 | 6.57 | 5.66 | 12.02 | 15.05 | 18.18 | 1.20× | 1.03× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 105.2 | 9.47 | 8.36 | 16.68 | 21.30 | 30.60 | 0.83× | 0.71× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 93.7 | 10.64 | 8.94 | 19.40 | 26.03 | 31.75 | 0.74× | 0.64× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 85.1 | 11.71 | 10.81 | 19.21 | 29.47 | 32.36 | 0.67× | 0.58× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 134.7 | 7.39 | 6.51 | 13.09 | 17.71 | 20.11 | - | 0.95× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 141.7 | 7.00 | 6.26 | 12.26 | 16.48 | 18.59 | 1.05× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 81.0 | 12.32 | 11.40 | 19.98 | 24.89 | 26.83 | 0.60× | 0.57× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 44.1 | 22.62 | 9.36 | 51.76 | 54.07 | 58.24 | 0.33× | 0.31× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 92.7 | 10.76 | 9.32 | 17.03 | 24.91 | 36.29 | 0.69× | 0.65× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 72.0 | 13.86 | 12.71 | 24.09 | 31.09 | 37.38 | 0.53× | 0.51× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 164.3 | 6.05 | 5.48 | 10.58 | 13.78 | 24.14 | - | 0.93× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 176.7 | 5.61 | 4.78 | 9.12 | 14.53 | 55.83 | 1.08× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 78.4 | 12.72 | 11.74 | 21.11 | 27.83 | 30.22 | 0.48× | 0.44× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 20.2 | 49.48 | 48.42 | 56.30 | 60.86 | 104.85 | 0.12× | 0.11× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 95.2 | 10.48 | 9.19 | 16.79 | 25.57 | 41.78 | 0.58× | 0.54× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 78.8 | 12.65 | 11.42 | 21.86 | 31.98 | 32.95 | 0.48× | 0.45× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 95.2 | 10.46 | 9.24 | 18.68 | 28.02 | 62.63 | - | 0.84× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 113.0 | 8.81 | 7.72 | 14.74 | 21.19 | 34.01 | 1.19× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 117.7 | 8.45 | 7.31 | 15.15 | 18.20 | 27.47 | 1.24× | 1.04× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 83.9 | 11.89 | 10.52 | 20.54 | 27.83 | 55.17 | 0.88× | 0.74× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 79.7 | 12.51 | 10.71 | 25.88 | 32.62 | 37.69 | 0.84× | 0.71× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 72.5 | 13.76 | 11.83 | 26.66 | 42.83 | 73.72 | 0.76× | 0.64× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 109.8 | 9.06 | 7.96 | 16.25 | 20.68 | 21.79 | - | 0.79× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 139.7 | 7.12 | 6.41 | 12.11 | 17.35 | 19.68 | 1.27× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 128.2 | 7.75 | 6.21 | 14.62 | 17.57 | 96.48 | 1.17× | 0.92× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 97.8 | 10.20 | 8.69 | 17.99 | 26.63 | 48.57 | 0.89× | 0.70× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 89.9 | 11.09 | 9.27 | 20.73 | 35.01 | 39.53 | 0.82× | 0.64× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 75.5 | 13.21 | 11.24 | 22.11 | 32.30 | 128.38 | 0.69× | 0.54× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 79.3 | 12.57 | 11.07 | 26.34 | 31.63 | 35.13 | - | 0.84× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 94.7 | 10.51 | 9.45 | 19.06 | 24.16 | 25.67 | 1.19× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 96.6 | 10.30 | 9.20 | 18.71 | 23.38 | 31.45 | 1.22× | 1.02× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 80.5 | 12.39 | 11.03 | 20.59 | 26.01 | 27.74 | 1.02× | 0.85× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 67.0 | 14.89 | 12.76 | 29.10 | 36.89 | 44.15 | 0.85× | 0.71× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 68.6 | 14.53 | 12.89 | 26.48 | 33.31 | 47.23 | 0.87× | 0.72× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 92.0 | 10.82 | 9.19 | 21.75 | 29.01 | 46.69 | - | 0.89× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 103.8 | 9.59 | 8.57 | 18.41 | 23.20 | 28.03 | 1.13× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 106.8 | 9.32 | 7.77 | 18.90 | 26.86 | 84.67 | 1.16× | 1.03× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 82.4 | 12.10 | 10.96 | 19.55 | 25.04 | 26.50 | 0.90× | 0.79× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 76.1 | 13.11 | 11.39 | 24.64 | 28.06 | 42.25 | 0.83× | 0.73× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 64.3 | 15.51 | 12.72 | 27.31 | 38.17 | 141.43 | 0.70× | 0.62× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 63.5 | 15.69 | 14.32 | 29.95 | 36.48 | 38.09 | - | 0.84× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 75.5 | 13.19 | 11.35 | 24.55 | 34.84 | 37.78 | 1.19× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 79.6 | 12.52 | 11.23 | 24.19 | 39.42 | 41.52 | 1.25× | 1.05× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 53.1 | 18.78 | 16.66 | 32.62 | 43.12 | 51.07 | 0.84× | 0.70× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 33.8 | 29.54 | 26.52 | 51.50 | 91.74 | 123.12 | 0.53× | 0.45× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 63.0 | 15.83 | 13.94 | 29.15 | 36.94 | 37.92 | 0.99× | 0.83× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 75.5 | 13.18 | 11.63 | 23.03 | 27.49 | 32.95 | - | 0.80× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 94.3 | 10.56 | 9.16 | 19.68 | 26.90 | 27.32 | 1.25× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 90.1 | 11.05 | 8.47 | 23.20 | 72.43 | 91.64 | 1.19× | 0.96× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 55.1 | 18.07 | 16.00 | 33.37 | 43.28 | 43.62 | 0.73× | 0.58× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 43.2 | 23.10 | 20.02 | 43.92 | 61.84 | 86.46 | 0.57× | 0.46× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 63.1 | 15.80 | 13.29 | 29.75 | 45.43 | 85.87 | 0.84× | 0.67× |

---

## Reproducing the Benchmark

```bash
# Run the complete production sequential isolated suite (default: 250k x 768d, c=1,16,32, target 60 writes/s, TLS/H2, AOF)
./benchmark/run-benchmark.sh

# Run a targeted sequential subset (e.g., compute-matched ES vs Qdrant and Vespa only)
./benchmark/run-benchmark.sh --engines=es,es_matched,qdrant,vespa

# Run a fast smaller-scale check (e.g., 50k x 384d, read-only)
./benchmark/run-benchmark.sh --docs=50000 --dims=384 --concurrency=1,8 --live-write-rate=0

# Regenerate all three SVG charts from benchmark/results/latest.json
python3 benchmark/generate-charts.py
```

Raw merged benchmark output is written locally to `benchmark/results/latest.json` (gitignored).
