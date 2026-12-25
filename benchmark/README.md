# Dual-mode KNN benchmarks

We tested Elasticsearch 9.2.1 with native vector search and with Redis, Qdrant, Milvus, and Vespa. Each run used the same 250,000 vectors, 200 query vectors and seven workloads (six 3-shard dual-mode workloads plus a dedicated 10-shard heavy-hybrid coordinator workload). The two native configurations let you compare offloading with keeping six Elasticsearch CPUs or giving all twelve server CPUs to Elasticsearch.

**Run started** 2026-12-25 19:17 UTC · **Host** 16 vCPUs (AMD Ryzen 9 7945HX), 47 GiB RAM · **ID lookup** native `_id` via `TermsEnum.seekExact` (no segment lookup cache). Each configuration has one completed run on a shared host. CPU pinning separates the benchmark components, but other host activity can affect timings.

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

For each configuration, [ExternalVsEsKnnLocalBenchmark](../plugin/src/test/java/org/elasticsearch/plugin/externalknn/benchmark/ExternalVsEsKnnLocalBenchmark.java) indexes the 3-shard dataset, checks recall, scores and filter correctness, runs read workloads 1–5, creates and benchmarks the dedicated 10-shard ES index for read-only Scenario 7 (before deleting it so Scenario 6 memory stays clean), and then runs Scenario 6 live traffic. The script removes each stack and its Docker volumes after the run. [merge-results.py](merge-results.py) combines the six reports.

---

## Methodology

| Parameter | Configuration |
|---|---|
| **Dataset** | `250,000` clustered Gaussian unit-normalized `768d FLOAT32` vectors (`256` clusters, cosine similarity, 732.4 MiB of raw vectors) and `200` unseen query vectors |
| **Document schema** | `category` (`cat_0..cat_9`, 10% each), `in_stock` (bool, independent 50%), `price` (`10.0..1000.0`), `title` (text, ES only), `embedding` (`768d FLOAT32`). Elasticsearch stores no `ext_id` field; external hits resolve directly against native `_id`. |
| **HNSW** | `M = 16`, `ef_construction = 100`, `ef_search = 100` (`1000` in Scenario 7 where `k=1000`) across ES (`num_candidates`), Redis (`EF_RUNTIME`), Qdrant (`hnsw_ef`), Milvus (`ef`), and Vespa (`targetHits + exploreAdditionalHits`) |
| **Segments and caching** | No force merge. ES refresh is disabled for bulk indexing and set to `1s` for search. The ES request cache is disabled. Both external modes resolve IDs directly against Lucene's native `_id` inverted index (`TermsEnum.seekExact` with `Uid.encodeId`) with zero extra heap cache. Each search fetches fresh backend hits and scores. |
| **Routing** | Each external ES index (`bench_ext_knn` 3-shard and `bench_ext_knn_10s` 10-shard) sets `index.external_knn.routing_id_field` to `_id`. Document `_id` is the decimal integer ID with default routing, so the coordinator partitions results cleanly across 3 or 10 ES shards. |
| **Workloads** | 1. Pure KNN (`k=10`) · 2. High-K (`k=100`) · 3. Filtered 1% (`cat_0 AND in_stock=true AND price ∈ [100, 300]`, `k=10`) · 4. Hybrid (BM25 + KNN, `k=100`) · 5. Hybrid Full (BM25 + KNN + aggs + `rescore(50)`, `k=100`) · 6. Live Traffic (Hybrid Full + target 60 document upserts/s to ES and the active backend) · 7. Heavy Hybrid 10s (dedicated **10-shard** ES index, coordinator mode, `k=1000`, 10% `category=cat_0` pre-filter, BM25 + 3 aggs + `rescore(window=1000)`, `size=20`) |
| **Warmup** | Each mode runs 450 pure KNN and 225 Hybrid Full queries, then 50 warmup queries per scenario before measuring that scenario at the three concurrency levels. |
| **Measurements** | At concurrency 1, each mode runs 200 measured queries per read scenario and 150 for live traffic. At concurrency 16 and 32, each mode runs 500 measured queries per read scenario and at least 500 requests over at least 5 seconds for live traffic. |

### Backend settings

| Backend | Transport, persistence and indexes |
|---|---|
| Redis 8.4.0 | Plaintext binary RESP2 over TCP, AOF `everysec`, `--io-threads 1`, `--search-workers 2`, automatic hybrid policy, `key_id_prefix = "doc:"` |
| Qdrant 1.13.4 | HTTP/2 over TLS, WAL, `on_disk = false`, synchronous `?wait=true` live writes, default optimizer, `id_from_point_id = true`, payload indexes on `category`, `in_stock` and `price` |
| Milvus 2.5.10 | HTTP/2 over TLS on `:19532`, embedded etcd, `INVERTED` on `category` and `in_stock`, `STL_SORT` on `price`, `id_from_primary_key = true`, `consistencyLevel = Eventually` |
| Vespa 8 | HTTP/2 over TLS on `:8443`, Proton WAL, `fast-search` on `category`, `in_stock` and `price`, `id_from_match_features = true` (`vespa.id_field = ext_id`), `hex` tensors |

### Execution modes

- **Coordinator (`_coord`)** merges external results into a global top `k` across all 7 workloads (including Scenario 7 on a 10-shard ES index reusing the 3-node external backends). Native ES uses top-level `knn` and adds a `query` for hybrid search.
- **Shard (`_shard`)** runs on the 6 shard-aligned 3-shard workloads, asking each of three aligned shards for up to `k` local hits. ES reduces up to `3 × k` candidates to ten results. Native ES uses `query.knn` in scenarios 1–3 and `query.bool.should[].knn` in scenarios 4–6.

See [Global vs. per-shard top k](../docs/ARCHITECTURE.md#global-top-k-coordinator-vs-per-shard-local-top-k-shard).

---

## Key Production Takeaways

- **Coordinator throughput at concurrency 16 and 32.** Redis led five of seven coordinator workloads at both concurrency 16 and 32. At concurrency 32, Redis reached 1,028.5 QPS on Pure KNN, 861.7 QPS on High-K, 807.2 QPS on Hybrid, 578.1 QPS on Hybrid Full, and 511.8 QPS on Live Traffic. Vespa also outperformed Native ES 12c across those same five workloads (668.9 vs. 502.8 QPS on Pure KNN, 700.9 vs. 595.0 QPS on High-K, 583.2 vs. 485.6 QPS on Hybrid, 511.9 vs. 401.1 QPS on Hybrid Full, and 396.9 vs. 391.9 QPS on Live Traffic), while Qdrant beat Native ES 12c on High-K (597.9 QPS) and Hybrid Full (444.9 QPS).
- **Scenario 7 — Heavy Hybrid 10-Shard (`k=1000`, 10% filter, `rescore=1000`, `size=20`).** When Elasticsearch fans out BM25 + 3 aggregations + `rescore(window=1000)` across 10 shards, Native ES 12c led at 211.5 QPS (p99 190.88 ms) at concurrency 32 because all 12 CPUs serve ES shard execution. Among external backends (6 ES CPUs + 6 vector CPUs), **Redis** led at **174.8 QPS** (1.56× ES 6c, p99 295.40 ms), closely followed by **Qdrant** at **163.5 QPS** (1.46× ES 6c, p99 396.80 ms) and **Vespa** at **132.0 QPS** (1.18× ES 6c), while Milvus slowed to 40.8 QPS (p99 1,087.56 ms) under `k=1000` filtered HNSW concurrency.
- **Shard mode at concurrency 16 and 32 (3-shard workloads).** Redis led four of six shard-mode workloads at concurrency 32 (735.4 QPS Pure KNN, 657.9 QPS High-K, 674.8 QPS Hybrid, and 478.2 QPS Hybrid Full) and five of six at concurrency 16, while Native ES 12c led Filtered 1% (1,146.5 QPS) and Live Traffic (428.4 QPS) at concurrency 32.
- **Selective 1% filter.** Native ES led the 1% multi-predicate filter across all three concurrency levels in both modes, with Native ES 12c reaching 1,037.8 QPS coordinator and 1,146.5 QPS shard at concurrency 32. Qdrant led the external backends at 668.3 QPS coordinator (1.17× ES 6c), followed by Vespa at 603.9 QPS (1.06× ES 6c) and Milvus at 536.9 QPS (0.94× ES 6c).
- **Live search at concurrency 32.** In coordinator mode, Redis led both throughput and tail latency (511.8 QPS, 2.02× ES 6c / 1.31× ES 12c, p99 124.97 ms), ahead of Vespa (396.9 QPS, 1.56× ES 6c / 1.01× ES 12c, p99 203.12 ms) and Native ES 12c (391.9 QPS, p99 148.69 ms). In shard mode, Native ES 12c led throughput and tail latency (428.4 QPS, 1.64× ES 6c, p99 123.96 ms), ahead of Redis (392.4 QPS, 1.50× ES 6c / 0.92× ES 12c, p99 149.93 ms).

### Heavy Hybrid 10-Shard (`k=1000`, 10% filter, `rescore=1000`, `size=20`) at concurrency 32

| Configuration | Coordinator QPS | p50 (ms) | p99 (ms) | vs ES (6c) | vs ES (12c) |
| --- | ---: | ---: | ---: | ---: | ---: |
| ES 6c | 112.0 | 281.23 | 367.50 | - | 0.53× |
| ES 12c | 211.5 | 151.44 | 190.88 | 1.89× | - |
| Redis | 174.8 | 178.01 | 295.40 | 1.56× | 0.83× |
| Qdrant | 163.5 | 181.96 | 396.80 | 1.46× | 0.77× |
| Milvus | 40.8 | 848.01 | 1087.56 | 0.36× | 0.19× |
| Vespa | 132.0 | 235.43 | 423.00 | 1.18× | 0.62× |

### Live traffic at concurrency 32

The writer targets **60 upserts/s**. The harness reports one achieved write rate per configuration over the entire live phase, including warmup, both modes and all concurrency levels. The QPS and p99 figures below cover only concurrency 32.

| Configuration | Writes/s | Coordinator QPS | Coordinator p99 (ms) | Shard QPS | Shard p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| ES 6c | 57.53 | 253.9 | 190.52 | 261.8 | 538.30 |
| ES 12c | 54.98 | 391.9 | 148.69 | 428.4 | 123.96 |
| Redis | 58.01 | 511.8 | 124.97 | 392.4 | 149.93 |
| Qdrant | 52.60 | 290.5 | 228.61 | 193.2 | 361.19 |
| Milvus | 56.61 | 277.9 | 227.81 | 250.2 | 219.13 |
| Vespa | 53.55 | 396.9 | 203.12 | 316.0 | 161.74 |

---

## Indexing time and footprint

| Tier | Index or feed time | ES index size | Backend memory across three nodes |
|---|---:|---:|---|
| Native ES 6c | 86.36 s | 762.7 MiB | — |
| Native ES 12c | 62.25 s | 763.2 MiB | — |
| ES with `external_knn` (mean) | 9.07 s | 18.0 MiB | — |
| Redis | 22.77 s | — | 1,947.5 MiB used / 1,905.4 MiB RSS |
| Qdrant | 127.32 s | — | 355.7 MiB allocated / 770.9 MiB resident |
| Milvus | 85.50 s | — | 96.7 MiB Go allocations / 1,933.7 MiB RSS |
| Vespa | 144.62 s feed + 74.31 s deploy | — | 529.5 MiB used / 1,507.2 MiB Proton allocation |

The Elasticsearch index without vectors used **97.6% less disk** than native ES 6c. ES bulk indexing was **9.5×** as fast as native ES 6c and **6.9×** as fast as ES 12c. The `external_knn` row averages the four ES runs and excludes the separate backend feed time and storage.

The harness sums each backend’s reported counters across nodes. Redis reports `used_memory_rss`, Qdrant reports `memory_resident_bytes`, and Milvus reports `process_resident_memory_bytes`. Vespa reports Proton allocation, excluding the container and config server JVM heaps. These figures cover different parts of memory usage.

---

## Recall@10 and score accuracy

Before live writes, the benchmark compares the top ten results for 50 unseen queries against exact brute-force cosine search. For external backends, the harness also measures the largest absolute score difference on hits shared with the reference. The table uses the score differences rounded to nine decimal places in the JSON report.

| Engine and mode | Recall@10 | Max absolute score difference | Overlapping hits |
| --- | ---: | ---: | ---: |
| `es_coord` | 100.00% | — | — |
| `es_matched_coord` | 100.00% | — | — |
| `redis_coord` | 100.00% | `1.00e-07` | 500 / 500 |
| `qdrant_coord` | 100.00% | `8.90e-08` | 500 / 500 |
| `milvus_coord` | 100.00% | `1.04e-07` | 500 / 500 |
| `vespa_coord` | 99.20% | `9.10e-08` | 496 / 500 |
| `es_shard` | 100.00% | — | — |
| `es_matched_shard` | 100.00% | — | — |
| `redis_shard` | 100.00% | `1.00e-07` | 500 / 500 |
| `qdrant_shard` | 100.00% | `8.90e-08` | 500 / 500 |
| `milvus_shard` | 100.00% | `1.04e-07` | 500 / 500 |
| `vespa_shard` | 99.20% | `9.10e-08` | 496 / 500 |

All 12 engine and mode combinations passed the 1% filter check, and all 6 coordinator configurations passed the Scenario 7 10-shard (`size=20`, `category=cat_0`) filter sanity check. The benchmark completed 117,531 measured searches with no degradation headers, failed shards, timeouts or live-write errors.

The following tables compare QPS with each native ES baseline **in the same scenario, mode and concurrency**. Ratios use the values in the JSON report before rounding for display.

---

## Full Results — Concurrency 32 (High-Load Production)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 394.4 | 80.26 | 74.81 | 119.96 | 139.15 | 154.87 | - | 0.78× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 502.8 | 62.87 | 62.58 | 84.40 | 98.56 | 115.59 | 1.27× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 1028.5 | 30.45 | 30.18 | 43.47 | 48.66 | 57.31 | 2.61× | 2.05× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 488.2 | 62.77 | 58.86 | 105.56 | 137.55 | 144.80 | 1.24× | 0.97× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 403.3 | 78.41 | 72.70 | 132.23 | 194.55 | 230.91 | 1.02× | 0.80× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 668.9 | 46.80 | 44.26 | 73.43 | 89.65 | 98.99 | 1.70× | 1.33× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 435.1 | 72.85 | 68.32 | 105.95 | 125.84 | 141.05 | - | 0.75× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 580.5 | 54.34 | 53.52 | 74.16 | 81.62 | 91.25 | 1.33× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 735.4 | 42.98 | 36.74 | 125.54 | 134.58 | 141.40 | 1.69× | 1.27× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 341.1 | 90.52 | 84.25 | 141.66 | 153.41 | 183.03 | 0.78× | 0.59× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 339.2 | 92.99 | 88.61 | 131.96 | 154.64 | 172.75 | 0.78× | 0.58× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 323.3 | 95.44 | 92.52 | 124.73 | 168.96 | 185.46 | 0.74× | 0.56× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 476.0 | 66.66 | 66.25 | 84.37 | 101.39 | 121.49 | - | 0.80× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 595.0 | 53.16 | 51.79 | 70.62 | 88.02 | 101.51 | 1.25× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 861.7 | 36.56 | 35.45 | 53.34 | 68.03 | 72.64 | 1.81× | 1.45× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 597.9 | 50.78 | 50.05 | 70.55 | 79.12 | 85.22 | 1.26× | 1.00× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 221.5 | 139.86 | 120.34 | 377.84 | 426.05 | 445.61 | 0.47× | 0.37× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 700.9 | 44.88 | 41.65 | 72.17 | 89.22 | 110.93 | 1.47× | 1.18× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 407.0 | 77.87 | 75.44 | 110.56 | 121.58 | 148.93 | - | 0.71× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 573.4 | 55.04 | 54.27 | 73.64 | 88.78 | 107.65 | 1.41× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 657.9 | 47.85 | 42.50 | 123.47 | 141.90 | 159.02 | 1.62× | 1.15× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 376.4 | 84.35 | 76.43 | 135.48 | 148.96 | 191.61 | 0.92× | 0.66× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 166.9 | 189.83 | 153.59 | 525.75 | 539.55 | 758.97 | 0.41× | 0.29× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 371.7 | 84.74 | 81.69 | 118.57 | 153.41 | 177.42 | 0.91× | 0.65× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 570.1 | 55.63 | 54.73 | 79.79 | 91.47 | 101.45 | - | 0.55× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 1037.8 | 30.33 | 29.69 | 44.85 | 53.56 | 57.81 | 1.82× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 360.2 | 86.30 | 83.73 | 128.46 | 156.16 | 177.83 | 0.63× | 0.35× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 668.3 | 45.32 | 43.05 | 74.83 | 90.39 | 98.87 | 1.17× | 0.64× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 536.9 | 58.70 | 53.41 | 97.89 | 105.37 | 114.94 | 0.94× | 0.52× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 603.9 | 52.30 | 43.30 | 115.26 | 180.44 | 199.05 | 1.06× | 0.58× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 808.7 | 39.10 | 38.52 | 54.55 | 62.09 | 66.42 | - | 0.71× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 1146.5 | 27.37 | 26.45 | 41.45 | 47.61 | 59.82 | 1.42× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 319.1 | 99.87 | 91.81 | 166.64 | 193.84 | 241.72 | 0.39× | 0.28× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 472.6 | 65.01 | 61.90 | 97.92 | 122.95 | 134.85 | 0.58× | 0.41× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 328.8 | 96.76 | 88.85 | 153.11 | 181.36 | 206.95 | 0.41× | 0.29× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 320.4 | 99.09 | 94.39 | 143.95 | 182.40 | 199.08 | 0.40× | 0.28× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 357.5 | 88.68 | 85.84 | 117.97 | 128.46 | 143.97 | - | 0.74× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 485.6 | 65.17 | 65.33 | 83.46 | 93.97 | 103.82 | 1.36× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 807.2 | 39.25 | 33.13 | 114.47 | 137.78 | 145.84 | 2.26× | 1.66× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 341.2 | 92.60 | 90.28 | 133.24 | 149.89 | 182.96 | 0.95× | 0.70× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 459.4 | 68.56 | 66.27 | 116.24 | 129.13 | 138.11 | 1.28× | 0.95× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 583.2 | 50.83 | 41.91 | 112.23 | 125.34 | 128.67 | 1.63× | 1.20× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 380.0 | 83.50 | 80.24 | 118.55 | 136.86 | 175.02 | - | 0.75× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 506.6 | 62.63 | 61.33 | 86.96 | 108.04 | 133.99 | 1.33× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 674.8 | 46.85 | 45.81 | 63.31 | 72.84 | 92.56 | 1.78× | 1.33× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 245.6 | 128.99 | 124.26 | 198.06 | 225.32 | 246.99 | 0.65× | 0.48× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 317.3 | 99.24 | 97.07 | 135.72 | 164.46 | 175.87 | 0.83× | 0.63× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 363.6 | 87.15 | 83.55 | 127.20 | 154.96 | 185.93 | 0.96× | 0.72× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 296.4 | 106.93 | 104.36 | 143.04 | 167.76 | 211.91 | - | 0.74× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 401.1 | 78.17 | 76.86 | 99.64 | 110.26 | 115.54 | 1.35× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 578.1 | 54.51 | 51.73 | 88.53 | 119.90 | 126.64 | 1.95× | 1.44× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 444.9 | 71.22 | 68.07 | 115.53 | 145.49 | 161.65 | 1.50× | 1.11× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 326.8 | 96.20 | 98.06 | 156.13 | 173.61 | 178.49 | 1.10× | 0.81× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 511.9 | 61.51 | 63.34 | 83.01 | 94.98 | 110.35 | 1.73× | 1.28× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 326.3 | 96.94 | 97.72 | 127.82 | 137.71 | 153.95 | - | 0.70× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 465.6 | 67.97 | 67.96 | 89.56 | 107.25 | 122.84 | 1.43× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 478.2 | 66.20 | 63.39 | 108.13 | 121.72 | 129.52 | 1.47× | 1.03× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 336.6 | 93.64 | 94.02 | 120.91 | 138.67 | 174.72 | 1.03× | 0.72× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 265.3 | 119.56 | 114.50 | 182.54 | 220.43 | 238.90 | 0.81× | 0.57× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 315.7 | 100.09 | 98.22 | 140.07 | 152.65 | 206.30 | 0.97× | 0.68× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 253.9 | 125.67 | 122.90 | 163.40 | 190.52 | 228.34 | - | 0.65× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 391.9 | 81.40 | 78.86 | 111.28 | 148.69 | 197.78 | 1.54× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 511.8 | 62.40 | 58.02 | 104.07 | 124.97 | 186.19 | 2.02× | 1.31× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 290.5 | 109.22 | 103.86 | 177.69 | 228.61 | 316.79 | 1.14× | 0.74× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 277.9 | 114.26 | 116.23 | 186.71 | 227.81 | 248.16 | 1.09× | 0.71× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 396.9 | 80.36 | 74.12 | 153.29 | 203.12 | 359.09 | 1.56× | 1.01× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 261.8 | 121.91 | 106.76 | 172.02 | 538.30 | 582.55 | - | 0.61× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 428.4 | 74.40 | 71.48 | 105.56 | 123.96 | 198.47 | 1.64× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 392.4 | 81.32 | 76.66 | 121.94 | 149.93 | 205.54 | 1.50× | 0.92× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 193.2 | 164.92 | 153.32 | 272.19 | 361.19 | 409.92 | 0.74× | 0.45× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 250.2 | 127.53 | 121.16 | 185.19 | 219.13 | 270.78 | 0.96× | 0.58× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 316.0 | 101.01 | 98.33 | 138.32 | 161.74 | 211.12 | 1.21× | 0.74× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_coord` | 112.0 | 284.02 | 281.23 | 340.75 | 367.50 | 382.47 | - | 0.53× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_matched_coord` | 211.5 | 150.11 | 151.44 | 181.28 | 190.88 | 204.87 | 1.89× | - |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `redis_coord` | 174.8 | 181.23 | 178.01 | 240.07 | 295.40 | 316.74 | 1.56× | 0.83× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `qdrant_coord` | 163.5 | 192.30 | 181.96 | 294.13 | 396.80 | 430.28 | 1.46× | 0.77× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `milvus_coord` | 40.8 | 768.44 | 848.01 | 1055.67 | 1087.56 | 1106.43 | 0.36× | 0.19× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `vespa_coord` | 132.0 | 239.68 | 235.43 | 378.38 | 423.00 | 455.10 | 1.18× | 0.62× |

---

## Full Results — Concurrency 16 (Moderate Production Load)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 348.8 | 45.57 | 44.19 | 66.30 | 83.39 | 102.14 | - | 0.79× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 439.1 | 36.17 | 35.37 | 51.69 | 60.20 | 74.28 | 1.26× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 566.3 | 27.87 | 23.57 | 40.42 | 143.88 | 161.53 | 1.62× | 1.29× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 432.5 | 35.84 | 34.58 | 51.44 | 60.73 | 73.80 | 1.24× | 0.98× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 352.2 | 45.08 | 43.19 | 74.07 | 87.28 | 92.08 | 1.01× | 0.80× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 525.4 | 30.15 | 29.10 | 45.01 | 54.48 | 74.56 | 1.51× | 1.20× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 322.2 | 49.44 | 48.11 | 73.74 | 89.23 | 100.26 | - | 0.64× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 505.5 | 31.44 | 30.34 | 46.63 | 52.00 | 61.88 | 1.57× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 722.3 | 21.89 | 19.93 | 32.39 | 74.50 | 79.98 | 2.24× | 1.43× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 312.9 | 49.78 | 46.06 | 78.74 | 120.67 | 141.55 | 0.97× | 0.62× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 325.7 | 48.87 | 47.00 | 68.12 | 80.38 | 89.44 | 1.01× | 0.64× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 304.0 | 52.17 | 50.33 | 75.67 | 93.23 | 97.09 | 0.94× | 0.60× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 411.9 | 38.47 | 37.16 | 52.79 | 62.50 | 68.47 | - | 0.83× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 496.7 | 32.00 | 30.30 | 54.15 | 63.16 | 78.28 | 1.21× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 807.4 | 19.45 | 18.98 | 29.43 | 33.95 | 36.12 | 1.96× | 1.63× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 495.4 | 32.03 | 31.23 | 47.39 | 56.50 | 70.89 | 1.20× | 1.00× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 377.0 | 42.03 | 39.62 | 64.71 | 81.03 | 92.31 | 0.92× | 0.76× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 560.9 | 28.08 | 27.11 | 42.16 | 50.47 | 60.75 | 1.36× | 1.13× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 452.7 | 35.15 | 34.42 | 49.09 | 58.39 | 88.85 | - | 0.77× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 584.6 | 27.18 | 26.38 | 37.24 | 44.17 | 54.22 | 1.29× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 691.8 | 22.75 | 22.28 | 32.89 | 36.69 | 41.67 | 1.53× | 1.18× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 394.9 | 40.23 | 38.57 | 58.43 | 63.32 | 74.34 | 0.87× | 0.68× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 278.0 | 56.84 | 52.90 | 89.93 | 106.02 | 135.62 | 0.61× | 0.48× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 342.7 | 46.51 | 43.62 | 65.97 | 74.55 | 76.94 | 0.76× | 0.59× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 528.0 | 30.12 | 28.68 | 47.04 | 60.08 | 73.86 | - | 0.80× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 662.9 | 23.93 | 20.97 | 50.30 | 64.67 | 71.55 | 1.26× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 359.9 | 43.63 | 41.82 | 61.50 | 81.80 | 95.92 | 0.68× | 0.54× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 648.7 | 23.63 | 22.82 | 35.06 | 51.26 | 57.49 | 1.23× | 0.98× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 388.7 | 40.97 | 38.38 | 70.86 | 84.71 | 95.87 | 0.74× | 0.59× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 478.3 | 33.09 | 31.72 | 50.61 | 60.17 | 70.30 | 0.91× | 0.72× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 623.2 | 25.44 | 23.98 | 41.95 | 50.16 | 62.75 | - | 0.66× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 949.2 | 16.73 | 16.30 | 24.84 | 30.62 | 34.23 | 1.52× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 262.9 | 60.22 | 56.92 | 98.13 | 121.32 | 127.70 | 0.42× | 0.28× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 476.3 | 32.15 | 30.53 | 47.88 | 54.96 | 59.34 | 0.76× | 0.50× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 294.1 | 54.05 | 49.12 | 91.49 | 140.63 | 179.93 | 0.47× | 0.31× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 293.7 | 54.15 | 48.86 | 92.22 | 120.02 | 153.33 | 0.47× | 0.31× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 323.6 | 49.19 | 48.84 | 65.47 | 77.58 | 82.31 | - | 0.74× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 434.4 | 36.55 | 36.29 | 48.78 | 54.64 | 60.39 | 1.34× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 655.7 | 24.13 | 21.62 | 35.14 | 98.89 | 109.60 | 2.03× | 1.51× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 288.1 | 54.93 | 52.46 | 82.38 | 103.75 | 136.57 | 0.89× | 0.66× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 334.4 | 47.48 | 42.50 | 91.35 | 129.19 | 143.27 | 1.03× | 0.77× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 529.1 | 29.82 | 29.21 | 44.88 | 55.37 | 63.28 | 1.64× | 1.22× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 287.7 | 55.31 | 55.41 | 77.74 | 90.96 | 106.54 | - | 0.64× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 448.8 | 35.47 | 34.54 | 51.77 | 62.20 | 68.40 | 1.56× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 647.8 | 24.45 | 24.15 | 32.43 | 38.35 | 48.53 | 2.25× | 1.44× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 244.2 | 65.10 | 61.40 | 97.33 | 114.36 | 135.04 | 0.85× | 0.54× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 331.0 | 48.13 | 42.75 | 99.26 | 123.90 | 162.29 | 1.15× | 0.74× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 322.3 | 49.36 | 47.60 | 70.68 | 82.45 | 86.67 | 1.12× | 0.72× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 255.3 | 62.42 | 60.25 | 87.29 | 109.56 | 117.04 | - | 0.66× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 388.9 | 40.90 | 40.17 | 55.65 | 64.03 | 71.51 | 1.52× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 476.7 | 33.37 | 30.73 | 50.06 | 94.85 | 105.54 | 1.87× | 1.23× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 352.7 | 44.23 | 41.76 | 70.08 | 82.50 | 86.68 | 1.38× | 0.91× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 284.8 | 55.78 | 49.73 | 111.59 | 163.87 | 166.94 | 1.12× | 0.73× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 437.2 | 36.30 | 35.78 | 50.74 | 56.90 | 65.39 | 1.71× | 1.12× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 294.0 | 53.98 | 52.26 | 76.75 | 88.41 | 107.98 | - | 0.69× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 428.7 | 37.01 | 35.87 | 53.33 | 62.81 | 71.12 | 1.46× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 470.4 | 33.75 | 33.37 | 45.66 | 51.47 | 57.30 | 1.60× | 1.10× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 299.1 | 53.08 | 48.92 | 98.54 | 122.47 | 129.53 | 1.02× | 0.70× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 263.3 | 60.30 | 57.11 | 92.56 | 122.73 | 136.52 | 0.90× | 0.61× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 256.2 | 62.07 | 56.94 | 110.50 | 127.54 | 145.98 | 0.87× | 0.60× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 239.7 | 66.63 | 65.37 | 88.71 | 98.53 | 126.47 | - | 0.65× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 367.9 | 43.38 | 41.38 | 64.84 | 79.23 | 118.14 | 1.53× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 409.4 | 38.99 | 33.84 | 77.47 | 123.01 | 194.48 | 1.71× | 1.11× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 210.8 | 75.67 | 72.08 | 125.72 | 148.55 | 186.30 | 0.88× | 0.57× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 185.0 | 85.67 | 79.87 | 153.25 | 171.98 | 184.08 | 0.77× | 0.50× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 355.4 | 44.92 | 40.32 | 88.94 | 124.24 | 159.66 | 1.48× | 0.97× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 179.4 | 88.96 | 65.03 | 254.47 | 523.72 | 683.78 | - | 0.55× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 328.4 | 48.64 | 43.03 | 72.31 | 228.10 | 444.90 | 1.83× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 363.9 | 43.87 | 39.45 | 87.14 | 103.55 | 117.68 | 2.03× | 1.11× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 188.3 | 84.58 | 76.89 | 152.76 | 186.03 | 210.79 | 1.05× | 0.57× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 196.8 | 81.12 | 69.48 | 153.00 | 193.57 | 291.69 | 1.10× | 0.60× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 258.5 | 61.77 | 56.30 | 109.02 | 140.35 | 168.12 | 1.44× | 0.79× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_coord` | 104.3 | 152.58 | 150.12 | 186.09 | 206.63 | 238.48 | - | 0.59× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_matched_coord` | 177.4 | 89.70 | 86.53 | 125.38 | 144.24 | 167.82 | 1.70× | - |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `redis_coord` | 142.3 | 111.42 | 103.70 | 171.95 | 215.25 | 229.01 | 1.36× | 0.80× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `qdrant_coord` | 135.9 | 116.95 | 108.22 | 201.29 | 232.47 | 278.20 | 1.30× | 0.77× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `milvus_coord` | 36.6 | 433.22 | 442.56 | 514.39 | 579.15 | 603.62 | 0.35× | 0.21× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `vespa_coord` | 113.4 | 140.49 | 144.31 | 218.63 | 254.91 | 270.02 | 1.09× | 0.64× |

---

## Full Results — Concurrency 1 (Single-Query Latency)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 116.2 | 8.56 | 8.32 | 11.85 | 13.31 | 19.90 | - | 0.82× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 142.1 | 7.00 | 6.66 | 8.86 | 10.93 | 29.90 | 1.22× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 132.7 | 7.46 | 6.88 | 11.45 | 13.17 | 14.44 | 1.14× | 0.93× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 41.5 | 24.08 | 11.48 | 51.54 | 53.95 | 56.47 | 0.36× | 0.29× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 75.3 | 13.22 | 11.91 | 20.09 | 23.88 | 44.73 | 0.65× | 0.53× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 83.6 | 11.92 | 11.01 | 17.17 | 19.52 | 21.55 | 0.72× | 0.59× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 145.6 | 6.83 | 6.23 | 9.76 | 11.95 | 14.27 | - | 0.89× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 163.1 | 6.10 | 5.67 | 8.62 | 9.94 | 24.20 | 1.12× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 154.2 | 6.41 | 5.84 | 9.25 | 11.73 | 12.51 | 1.06× | 0.95× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 20.1 | 49.70 | 49.35 | 52.95 | 54.42 | 59.33 | 0.14× | 0.12× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 91.8 | 10.85 | 10.15 | 15.08 | 18.59 | 34.68 | 0.63× | 0.56× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 83.1 | 11.99 | 11.36 | 17.66 | 22.10 | 30.66 | 0.57× | 0.51× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 128.6 | 7.73 | 7.37 | 11.11 | 12.75 | 14.51 | - | 0.77× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 167.8 | 5.92 | 5.74 | 7.10 | 8.65 | 13.80 | 1.30× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 137.4 | 7.24 | 6.51 | 11.39 | 13.79 | 22.77 | 1.07× | 0.82× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 103.5 | 9.63 | 9.20 | 12.88 | 15.04 | 18.05 | 0.80× | 0.62× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 93.7 | 10.64 | 9.75 | 14.79 | 20.56 | 38.76 | 0.73× | 0.56× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 89.2 | 11.18 | 10.40 | 15.86 | 18.41 | 18.92 | 0.69× | 0.53× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 132.4 | 7.51 | 7.25 | 10.31 | 13.33 | 16.72 | - | 0.73× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 182.2 | 5.45 | 5.06 | 6.93 | 12.18 | 38.89 | 1.38× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 145.6 | 6.83 | 6.29 | 10.76 | 12.85 | 16.30 | 1.10× | 0.80× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 115.3 | 8.64 | 8.13 | 12.05 | 14.18 | 15.54 | 0.87× | 0.63× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 95.0 | 10.50 | 9.58 | 16.50 | 23.39 | 31.26 | 0.72× | 0.52× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 88.2 | 11.30 | 9.99 | 15.82 | 28.76 | 78.05 | 0.67× | 0.48× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 136.9 | 7.27 | 6.77 | 10.84 | 13.06 | 35.69 | - | 0.85× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 160.9 | 6.17 | 5.91 | 8.30 | 10.87 | 12.89 | 1.18× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 86.9 | 11.46 | 10.87 | 15.79 | 18.09 | 18.99 | 0.64× | 0.54× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 43.1 | 23.19 | 10.88 | 52.06 | 58.36 | 61.93 | 0.31× | 0.27× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 88.5 | 11.27 | 10.36 | 16.22 | 25.86 | 40.89 | 0.65× | 0.55× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 80.9 | 12.34 | 11.88 | 17.22 | 18.25 | 20.24 | 0.59× | 0.50× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 176.9 | 5.62 | 5.36 | 7.97 | 9.22 | 10.29 | - | 0.87× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 202.6 | 4.89 | 4.57 | 7.14 | 8.85 | 11.25 | 1.15× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 94.2 | 10.57 | 9.98 | 13.94 | 16.30 | 23.63 | 0.53× | 0.47× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 20.1 | 49.74 | 48.85 | 56.67 | 61.33 | 63.19 | 0.11× | 0.10× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 98.6 | 10.11 | 9.39 | 14.82 | 18.44 | 25.04 | 0.56× | 0.49× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 77.7 | 12.85 | 12.35 | 18.73 | 23.13 | 25.96 | 0.44× | 0.38× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 106.0 | 9.39 | 9.10 | 13.33 | 16.56 | 30.72 | - | 0.79× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 134.4 | 7.40 | 6.99 | 9.22 | 10.69 | 30.08 | 1.27× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 133.9 | 7.45 | 6.93 | 11.31 | 13.57 | 16.58 | 1.26× | 1.00× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 90.0 | 11.09 | 10.54 | 14.60 | 17.82 | 71.32 | 0.85× | 0.67× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 81.2 | 12.29 | 10.93 | 19.12 | 31.00 | 54.62 | 0.77× | 0.60× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 91.4 | 10.92 | 10.08 | 16.13 | 18.78 | 21.27 | 0.86× | 0.68× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 135.7 | 7.33 | 6.75 | 10.16 | 11.70 | 12.63 | - | 0.82× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 164.9 | 6.03 | 5.96 | 7.11 | 7.76 | 8.06 | 1.21× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 148.9 | 6.70 | 6.08 | 10.70 | 11.52 | 12.09 | 1.10× | 0.90× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 83.6 | 11.94 | 10.39 | 17.77 | 54.12 | 118.97 | 0.62× | 0.51× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 91.0 | 10.96 | 10.01 | 17.22 | 20.64 | 27.85 | 0.67× | 0.55× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 98.2 | 10.15 | 9.53 | 15.02 | 17.58 | 18.14 | 0.72× | 0.60× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 94.9 | 10.49 | 9.91 | 14.32 | 19.29 | 26.85 | - | 0.85× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 111.4 | 8.94 | 8.85 | 10.22 | 11.77 | 13.91 | 1.17× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 95.9 | 10.40 | 9.88 | 13.63 | 20.33 | 68.37 | 1.01× | 0.86× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 60.7 | 16.45 | 15.34 | 22.91 | 26.46 | 122.00 | 0.64× | 0.54× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 65.6 | 15.21 | 14.45 | 22.49 | 25.38 | 28.11 | 0.69× | 0.59× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 80.7 | 12.36 | 11.54 | 17.75 | 22.63 | 27.27 | 0.85× | 0.72× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 113.3 | 8.79 | 7.96 | 12.93 | 14.81 | 18.14 | - | 0.87× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 129.6 | 7.67 | 7.57 | 8.69 | 9.59 | 9.96 | 1.14× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 122.8 | 8.12 | 7.44 | 11.30 | 13.89 | 15.56 | 1.08× | 0.95× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 73.7 | 13.55 | 12.46 | 20.64 | 24.74 | 54.90 | 0.65× | 0.57× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 79.2 | 12.59 | 11.34 | 16.03 | 36.87 | 89.35 | 0.70× | 0.61× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 82.1 | 12.15 | 11.50 | 16.91 | 18.40 | 21.25 | 0.72× | 0.63× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 75.0 | 13.32 | 12.47 | 21.71 | 27.97 | 35.28 | - | 0.74× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 101.0 | 9.88 | 9.11 | 13.93 | 25.21 | 26.98 | 1.35× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 99.7 | 10.00 | 9.45 | 16.15 | 18.79 | 22.91 | 1.33× | 0.99× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 63.0 | 15.83 | 14.21 | 23.75 | 42.86 | 74.37 | 0.84× | 0.62× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 51.0 | 19.56 | 17.87 | 30.38 | 40.51 | 101.11 | 0.68× | 0.51× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 78.2 | 12.76 | 11.81 | 18.94 | 21.24 | 26.84 | 1.04× | 0.77× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 103.8 | 9.62 | 9.41 | 13.96 | 17.20 | 17.52 | - | 0.82× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 127.2 | 7.84 | 7.54 | 10.23 | 11.60 | 21.73 | 1.23× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 107.8 | 9.25 | 8.59 | 13.17 | 16.74 | 22.57 | 1.04× | 0.85× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 56.7 | 17.58 | 15.60 | 26.06 | 43.16 | 71.89 | 0.55× | 0.45× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 50.8 | 19.64 | 17.59 | 33.68 | 51.30 | 63.80 | 0.49× | 0.40× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 77.4 | 12.90 | 10.94 | 18.62 | 85.39 | 100.58 | 0.75× | 0.61× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_coord` | 44.4 | 22.49 | 21.89 | 28.95 | 36.07 | 42.54 | - | 0.68× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_matched_coord` | 65.8 | 15.18 | 14.44 | 21.56 | 28.17 | 32.48 | 1.48× | - |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `redis_coord` | 36.9 | 27.09 | 25.89 | 34.40 | 38.70 | 74.46 | 0.83× | 0.56× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `qdrant_coord` | 30.9 | 32.35 | 31.22 | 41.25 | 60.44 | 72.09 | 0.70× | 0.47× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `milvus_coord` | 14.3 | 69.80 | 53.98 | 157.17 | 259.39 | 263.13 | 0.32× | 0.22× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `vespa_coord` | 29.2 | 34.26 | 32.51 | 44.47 | 51.22 | 100.14 | 0.66× | 0.44× |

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
