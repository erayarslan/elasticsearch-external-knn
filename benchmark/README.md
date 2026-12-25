# Dual-mode KNN benchmarks

We tested Elasticsearch 9.2.1 with native vector search and with Redis, Qdrant, Milvus, and Vespa. Each run used the same 250,000 vectors, 200 query vectors and seven workloads (six 3-shard dual-mode workloads plus a dedicated 10-shard heavy-hybrid coordinator workload). The two native configurations let you compare offloading with keeping six Elasticsearch CPUs or giving all twelve server CPUs to Elasticsearch.

**Run started** 2026-12-25 18:02 UTC · **Host** 16 vCPUs (AMD Ryzen 9 7945HX), 47 GiB RAM · **ID lookup** native `_id` via `TermsEnum.seekExact` (no segment lookup cache). Each configuration has one completed run on a shared host. CPU pinning separates the benchmark components, but other host activity can affect timings.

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

- **Coordinator throughput at concurrency 16 and 32.** Redis led five of seven coordinator workloads at both concurrency 16 and 32. At concurrency 32, Redis reached 801.0 QPS on Pure KNN, 1,065.6 QPS on High-K, 838.0 QPS on Hybrid, 522.6 QPS on Hybrid Full, and 505.9 QPS on Live Traffic. Vespa also outperformed Native ES 12c across those same five workloads (656.8 vs. 537.9 QPS on Pure KNN, 658.3 vs. 610.0 QPS on High-K, 643.9 vs. 522.7 QPS on Hybrid, 474.4 vs. 376.7 QPS on Hybrid Full, and 413.0 vs. 405.4 QPS on Live Traffic), while Qdrant beat Native ES 12c on Pure KNN (565.0 QPS), Hybrid (601.3 QPS), and Hybrid Full (438.4 QPS).
- **Scenario 7 — Heavy Hybrid 10-Shard (`k=1000`, 10% filter, `rescore=1000`, `size=20`).** When Elasticsearch fans out BM25 + 3 aggregations + `rescore(window=1000)` across 10 shards, Native ES 12c led at 211.5 QPS (p99 198.39 ms) at concurrency 32 because all 12 CPUs serve ES shard execution. Among external backends (6 ES CPUs + 6 vector CPUs), **Redis** led at **170.2 QPS** (1.47× ES 6c, p99 350.55 ms), closely followed by **Qdrant** at **163.0 QPS** (1.41× ES 6c, p99 368.92 ms) and **Vespa** at **129.2 QPS** (1.12× ES 6c), while Milvus slowed to 39.1 QPS (p99 1,088.17 ms) under `k=1000` filtered HNSW concurrency.
- **Shard mode at concurrency 32 (3-shard workloads).** Redis led three of six shard-mode workloads (905.6 QPS Pure KNN, 758.5 QPS High-K, and 723.1 QPS Hybrid) and led four of six at concurrency 16, while Native ES 12c led Filtered 1% (1,126.2 QPS), Hybrid Full (467.7 QPS), and Live Traffic (443.9 QPS) at concurrency 32.
- **Selective 1% filter.** Native ES led the 1% multi-predicate filter across all three concurrency levels in both modes, with Native ES 12c reaching 1,183.8 QPS coordinator and 1,126.2 QPS shard at concurrency 32. Qdrant led the external backends at 710.7 QPS coordinator (1.15× ES 6c), followed by Milvus at 611.7 QPS (0.99× ES 6c) and Vespa at 582.6 QPS (0.94× ES 6c).
- **Live search at concurrency 32.** In coordinator mode, Redis led throughput (505.9 QPS, 2.09× ES 6c / 1.25× ES 12c, p99 148.54 ms), ahead of Vespa (413.0 QPS, 1.71× ES 6c / 1.02× ES 12c, p99 165.09 ms) and Native ES 12c (405.4 QPS, lowest coordinator p99 at 128.13 ms). In shard mode, Native ES 12c led throughput and tail latency (443.9 QPS, 1.71× ES 6c, p99 122.15 ms), ahead of Redis (405.4 QPS, 1.57× ES 6c / 0.91× ES 12c, p99 141.04 ms).

### Heavy Hybrid 10-Shard (`k=1000`, 10% filter, `rescore=1000`, `size=20`) at concurrency 32

| Configuration | Coordinator QPS | p50 (ms) | p99 (ms) | vs ES (6c) | vs ES (12c) |
| --- | ---: | ---: | ---: | ---: | ---: |
| ES 6c | 115.6 | 274.20 | 351.45 | - | 0.55× |
| ES 12c | 211.5 | 148.93 | 198.39 | 1.83× | - |
| Redis | 170.2 | 182.39 | 350.55 | 1.47× | 0.80× |
| Qdrant | 163.0 | 179.05 | 368.92 | 1.41× | 0.77× |
| Milvus | 39.1 | 864.17 | 1088.17 | 0.34× | 0.18× |
| Vespa | 129.2 | 233.85 | 473.92 | 1.12× | 0.61× |

### Live traffic at concurrency 32

The writer targets **60 upserts/s**. The harness reports one achieved write rate per configuration over the entire live phase, including warmup, both modes and all concurrency levels. The QPS and p99 figures below cover only concurrency 32.

| Configuration | Writes/s | Coordinator QPS | Coordinator p99 (ms) | Shard QPS | Shard p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| ES 6c | 56.07 | 241.5 | 196.36 | 258.9 | 401.50 |
| ES 12c | 56.05 | 405.4 | 128.13 | 443.9 | 122.15 |
| Redis | 58.80 | 505.9 | 148.54 | 405.4 | 141.04 |
| Qdrant | 55.50 | 296.6 | 203.97 | 210.9 | 303.16 |
| Milvus | 58.72 | 221.8 | 434.67 | 218.0 | 269.90 |
| Vespa | 56.98 | 413.0 | 165.09 | 301.1 | 190.28 |

---

## Indexing time and footprint

| Tier | Index or feed time | ES index size | Backend memory across three nodes |
|---|---:|---:|---|
| Native ES 6c | 80.60 s | 762.7 MiB | — |
| Native ES 12c | 62.37 s | 763.3 MiB | — |
| ES with `external_knn` (mean) | 9.03 s | 18.0 MiB | — |
| Redis | 22.87 s | — | 1,947.6 MiB used / 1,908.4 MiB RSS |
| Qdrant | 117.45 s | — | 429.2 MiB allocated / 907.0 MiB resident |
| Milvus | 84.78 s | — | 98.5 MiB Go allocations / 1,902.6 MiB RSS |
| Vespa | 131.49 s feed + 73.10 s deploy | — | 178.2 MiB used / 717.6 MiB Proton allocation |

The Elasticsearch index without vectors used **97.6% less disk** than native ES 6c. ES bulk indexing was **8.9×** as fast as native ES 6c and **6.9×** as fast as ES 12c. The `external_knn` row averages the four ES runs and excludes the separate backend feed time and storage.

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
| `vespa_coord` | 100.00% | `9.10e-08` | 500 / 500 |
| `es_shard` | 100.00% | — | — |
| `es_matched_shard` | 100.00% | — | — |
| `redis_shard` | 100.00% | `1.00e-07` | 500 / 500 |
| `qdrant_shard` | 100.00% | `8.90e-08` | 500 / 500 |
| `milvus_shard` | 100.00% | `1.04e-07` | 500 / 500 |
| `vespa_shard` | 100.00% | `9.10e-08` | 500 / 500 |

All 12 engine and mode combinations passed the 1% filter check, and all 6 coordinator configurations passed the Scenario 7 10-shard (`size=20`, `category=cat_0`) filter sanity check. The benchmark completed 117,295 measured searches with no degradation headers, failed shards, timeouts or live-write errors.

The following tables compare QPS with each native ES baseline **in the same scenario, mode and concurrency**. Ratios use the values in the JSON report before rounding for display.

---

## Full Results — Concurrency 32 (High-Load Production)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 331.1 | 96.00 | 92.87 | 139.91 | 159.38 | 188.86 | - | 0.62× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 537.9 | 58.71 | 57.71 | 78.26 | 85.31 | 105.88 | 1.62× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 801.0 | 39.35 | 32.11 | 108.24 | 128.37 | 139.62 | 2.42× | 1.49× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 565.0 | 54.06 | 48.84 | 108.45 | 123.85 | 138.44 | 1.71× | 1.05× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 410.0 | 76.73 | 70.13 | 131.61 | 147.72 | 221.06 | 1.24× | 0.76× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 656.8 | 48.06 | 46.55 | 70.56 | 81.95 | 87.03 | 1.98× | 1.22× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 390.4 | 81.24 | 78.14 | 107.60 | 117.98 | 123.28 | - | 0.63× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 623.4 | 50.88 | 50.13 | 65.93 | 74.76 | 86.57 | 1.60× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 905.6 | 34.82 | 34.27 | 48.53 | 58.45 | 62.21 | 2.32× | 1.45× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 350.7 | 88.13 | 81.11 | 143.15 | 155.21 | 200.37 | 0.90× | 0.56× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 326.6 | 96.94 | 93.07 | 141.38 | 158.14 | 197.70 | 0.84× | 0.52× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 324.0 | 97.69 | 92.22 | 154.29 | 180.82 | 189.92 | 0.83× | 0.52× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 431.9 | 73.50 | 69.15 | 115.79 | 127.86 | 139.83 | - | 0.71× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 610.0 | 51.73 | 49.41 | 72.48 | 90.16 | 111.40 | 1.41× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 1065.6 | 29.41 | 28.52 | 44.91 | 53.17 | 60.41 | 2.47× | 1.75× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 582.6 | 51.92 | 51.35 | 77.72 | 93.90 | 107.09 | 1.35× | 0.96× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 514.6 | 59.21 | 58.29 | 89.33 | 104.39 | 113.84 | 1.19× | 0.84× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 658.3 | 47.55 | 46.02 | 76.29 | 90.91 | 145.52 | 1.52× | 1.08× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 424.2 | 74.73 | 69.73 | 113.98 | 128.52 | 137.87 | - | 0.63× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 673.0 | 46.93 | 46.08 | 62.90 | 71.65 | 83.88 | 1.59× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 758.5 | 41.63 | 36.97 | 103.68 | 117.25 | 122.99 | 1.79× | 1.13× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 397.7 | 79.46 | 69.88 | 141.28 | 173.19 | 199.55 | 0.94× | 0.59× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 359.9 | 87.66 | 85.15 | 122.10 | 146.59 | 172.18 | 0.85× | 0.53× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 350.9 | 90.06 | 86.36 | 131.92 | 155.50 | 166.50 | 0.83× | 0.52× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 617.7 | 51.28 | 49.88 | 78.29 | 91.53 | 110.83 | - | 0.52× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 1183.8 | 26.61 | 25.93 | 38.99 | 44.35 | 50.98 | 1.92× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 397.7 | 78.01 | 78.42 | 99.61 | 118.06 | 126.48 | 0.64× | 0.34× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 710.7 | 42.77 | 39.98 | 69.81 | 84.73 | 96.58 | 1.15× | 0.60× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 611.7 | 51.45 | 48.15 | 79.14 | 86.03 | 88.19 | 0.99× | 0.52× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 582.6 | 53.80 | 46.20 | 111.32 | 130.26 | 151.93 | 0.94× | 0.49× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 752.3 | 42.05 | 38.62 | 78.66 | 93.83 | 106.50 | - | 0.67× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 1126.2 | 26.66 | 23.93 | 49.96 | 62.80 | 72.27 | 1.50× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 327.2 | 97.50 | 87.09 | 177.12 | 223.82 | 255.98 | 0.43× | 0.29× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 467.0 | 65.71 | 62.41 | 96.59 | 114.61 | 123.26 | 0.62× | 0.41× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 303.4 | 104.04 | 94.58 | 160.57 | 195.64 | 220.93 | 0.40× | 0.27× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 310.0 | 102.35 | 98.18 | 154.31 | 179.62 | 211.75 | 0.41× | 0.28× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 366.4 | 86.66 | 85.92 | 106.20 | 112.61 | 127.28 | - | 0.70× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 522.7 | 60.51 | 59.80 | 76.42 | 85.45 | 89.06 | 1.43× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 838.0 | 37.59 | 32.16 | 104.83 | 128.29 | 134.60 | 2.29× | 1.60× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 601.3 | 52.13 | 51.60 | 75.65 | 90.14 | 94.92 | 1.64× | 1.15× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 482.5 | 65.29 | 63.88 | 100.71 | 115.47 | 124.33 | 1.32× | 0.92× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 643.9 | 48.91 | 42.24 | 104.50 | 123.17 | 136.58 | 1.76× | 1.23× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 372.1 | 85.03 | 80.45 | 142.09 | 175.07 | 210.37 | - | 0.69× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 538.8 | 58.71 | 56.08 | 84.29 | 112.55 | 133.13 | 1.45× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 723.1 | 43.73 | 43.55 | 55.26 | 61.95 | 70.88 | 1.94× | 1.34× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 391.2 | 78.18 | 74.19 | 122.39 | 148.96 | 179.23 | 1.05× | 0.73× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 336.6 | 94.15 | 89.03 | 135.52 | 168.55 | 203.34 | 0.90× | 0.62× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 347.6 | 91.67 | 90.15 | 123.44 | 145.46 | 189.99 | 0.93× | 0.65× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 281.4 | 112.93 | 112.10 | 138.46 | 154.17 | 165.15 | - | 0.75× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 376.7 | 84.10 | 82.96 | 113.03 | 131.40 | 150.10 | 1.34× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 522.6 | 60.12 | 56.21 | 124.04 | 144.64 | 164.50 | 1.86× | 1.39× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 438.4 | 72.49 | 69.70 | 121.85 | 132.31 | 141.28 | 1.56× | 1.16× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 352.1 | 89.93 | 92.69 | 136.38 | 165.03 | 174.01 | 1.25× | 0.93× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 474.4 | 66.59 | 68.92 | 90.39 | 100.27 | 106.98 | 1.69× | 1.26× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 306.2 | 103.45 | 104.50 | 130.59 | 144.21 | 170.70 | - | 0.65× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 467.7 | 67.62 | 64.80 | 93.84 | 111.08 | 144.44 | 1.53× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 410.9 | 76.86 | 73.26 | 121.79 | 150.75 | 176.49 | 1.34× | 0.88× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 335.3 | 92.30 | 88.90 | 124.34 | 147.69 | 173.26 | 1.09× | 0.72× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 271.5 | 116.81 | 110.22 | 178.97 | 199.71 | 229.39 | 0.89× | 0.58× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 286.3 | 109.62 | 106.08 | 152.75 | 195.10 | 208.02 | 0.93× | 0.61× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 241.5 | 131.93 | 129.65 | 170.56 | 196.36 | 217.82 | - | 0.60× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 405.4 | 78.77 | 76.60 | 102.41 | 128.13 | 166.53 | 1.68× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 505.9 | 63.14 | 58.26 | 106.98 | 148.54 | 207.73 | 2.09× | 1.25× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 296.6 | 107.19 | 101.93 | 176.12 | 203.97 | 232.39 | 1.23× | 0.73× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 221.8 | 143.46 | 121.11 | 366.23 | 434.67 | 448.87 | 0.92× | 0.55× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 413.0 | 77.28 | 74.06 | 126.58 | 165.09 | 291.34 | 1.71× | 1.02× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 258.9 | 123.38 | 112.73 | 172.90 | 401.50 | 448.95 | - | 0.58× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 443.9 | 71.91 | 68.96 | 103.86 | 122.15 | 249.09 | 1.71× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 405.4 | 78.71 | 75.50 | 116.66 | 141.04 | 215.79 | 1.57× | 0.91× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 210.9 | 151.24 | 140.98 | 244.30 | 303.16 | 338.37 | 0.81× | 0.48× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 218.0 | 146.52 | 138.22 | 225.25 | 269.90 | 308.47 | 0.84× | 0.49× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 301.1 | 106.03 | 101.58 | 156.67 | 190.28 | 216.76 | 1.16× | 0.68× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_coord` | 115.6 | 274.80 | 274.20 | 330.64 | 351.45 | 376.71 | - | 0.55× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_matched_coord` | 211.5 | 150.11 | 148.93 | 178.60 | 198.39 | 251.35 | 1.83× | - |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `redis_coord` | 170.2 | 185.72 | 182.39 | 302.62 | 350.55 | 392.91 | 1.47× | 0.80× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `qdrant_coord` | 163.0 | 191.59 | 179.05 | 314.50 | 368.92 | 408.12 | 1.41× | 0.77× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `milvus_coord` | 39.1 | 797.03 | 864.17 | 1059.60 | 1088.17 | 1107.85 | 0.34× | 0.18× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `vespa_coord` | 129.2 | 243.36 | 233.85 | 392.32 | 473.92 | 589.16 | 1.12× | 0.61× |

---

## Full Results — Concurrency 16 (Moderate Production Load)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 301.9 | 52.77 | 51.79 | 78.96 | 86.33 | 116.65 | - | 0.64× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 469.7 | 33.71 | 33.38 | 47.40 | 56.61 | 67.48 | 1.56× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 656.3 | 24.09 | 19.88 | 55.69 | 114.42 | 141.60 | 2.17× | 1.40× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 462.7 | 33.37 | 32.59 | 45.74 | 53.50 | 60.87 | 1.53× | 0.99× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 402.4 | 39.02 | 36.56 | 62.94 | 74.11 | 85.20 | 1.33× | 0.86× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 514.9 | 30.51 | 29.20 | 43.45 | 54.62 | 62.71 | 1.71× | 1.10× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 351.8 | 45.18 | 43.04 | 69.32 | 77.69 | 90.59 | - | 0.71× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 493.5 | 32.16 | 31.31 | 45.79 | 52.69 | 75.45 | 1.40× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 756.5 | 20.89 | 20.86 | 28.11 | 31.88 | 36.75 | 2.15× | 1.53× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 347.2 | 44.69 | 41.49 | 68.26 | 93.04 | 113.12 | 0.99× | 0.70× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 339.2 | 46.80 | 44.35 | 70.72 | 84.60 | 120.33 | 0.96× | 0.69× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 292.8 | 54.26 | 52.25 | 78.53 | 93.41 | 123.47 | 0.83× | 0.59× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 389.6 | 40.80 | 40.48 | 55.69 | 63.07 | 80.00 | - | 0.71× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 551.3 | 28.89 | 27.98 | 41.86 | 59.67 | 79.34 | 1.42× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 762.0 | 20.59 | 20.27 | 28.92 | 34.78 | 40.19 | 1.96× | 1.38× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 449.3 | 34.16 | 33.44 | 48.29 | 55.65 | 66.73 | 1.15× | 0.82× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 426.6 | 36.99 | 35.83 | 56.95 | 65.60 | 71.67 | 1.10× | 0.77× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 570.9 | 27.74 | 26.95 | 39.75 | 47.85 | 53.86 | 1.47× | 1.04× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 427.3 | 37.20 | 35.07 | 58.01 | 84.70 | 95.34 | - | 0.67× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 635.1 | 24.99 | 24.51 | 34.57 | 40.39 | 44.45 | 1.49× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 786.7 | 20.07 | 19.63 | 27.26 | 31.86 | 36.71 | 1.84× | 1.24× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 417.4 | 37.97 | 36.34 | 54.39 | 63.23 | 71.03 | 0.98× | 0.66× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 317.4 | 50.08 | 45.64 | 81.15 | 111.04 | 127.41 | 0.74× | 0.50× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 332.3 | 47.69 | 44.83 | 73.48 | 85.10 | 100.07 | 0.78× | 0.52× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 519.0 | 30.62 | 29.07 | 49.91 | 56.82 | 61.58 | - | 0.72× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 720.4 | 22.03 | 20.05 | 47.64 | 55.73 | 68.83 | 1.39× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 384.1 | 40.97 | 40.32 | 52.56 | 58.36 | 72.92 | 0.74× | 0.53× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 590.0 | 26.12 | 24.76 | 38.83 | 51.43 | 55.08 | 1.14× | 0.82× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 390.9 | 40.44 | 36.43 | 55.90 | 153.25 | 159.95 | 0.75× | 0.54× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 537.2 | 29.54 | 29.34 | 41.23 | 46.81 | 50.13 | 1.04× | 0.75× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 551.0 | 28.91 | 28.15 | 44.05 | 56.28 | 68.29 | - | 0.52× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 1062.0 | 14.95 | 14.62 | 22.35 | 25.36 | 30.31 | 1.93× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 324.3 | 49.10 | 44.97 | 78.37 | 86.00 | 99.23 | 0.59× | 0.31× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 376.2 | 41.12 | 39.17 | 61.26 | 76.72 | 86.02 | 0.68× | 0.35× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 302.1 | 52.56 | 46.29 | 102.02 | 112.68 | 138.61 | 0.55× | 0.28× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 286.6 | 55.57 | 50.28 | 87.60 | 156.69 | 181.84 | 0.52× | 0.27× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 317.1 | 50.20 | 47.90 | 73.92 | 83.22 | 90.95 | - | 0.70× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 454.2 | 35.01 | 33.65 | 52.96 | 60.01 | 67.75 | 1.43× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 713.4 | 22.27 | 21.29 | 34.46 | 42.94 | 63.00 | 2.25× | 1.57× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 481.1 | 32.98 | 30.00 | 54.19 | 97.62 | 117.38 | 1.52× | 1.06× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 359.0 | 44.41 | 38.02 | 91.24 | 109.76 | 121.77 | 1.13× | 0.79× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 565.2 | 27.94 | 27.12 | 41.54 | 47.87 | 53.83 | 1.78× | 1.24× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 347.9 | 45.77 | 43.33 | 69.79 | 87.96 | 94.26 | - | 0.67× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 518.7 | 30.62 | 29.61 | 44.71 | 54.88 | 78.93 | 1.49× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 646.8 | 24.56 | 23.82 | 35.82 | 40.81 | 43.24 | 1.86× | 1.25× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 405.5 | 39.02 | 38.34 | 52.19 | 59.44 | 77.90 | 1.17× | 0.78× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 305.0 | 51.47 | 46.31 | 93.89 | 123.10 | 130.45 | 0.88× | 0.59× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 338.9 | 46.86 | 42.47 | 73.68 | 122.87 | 152.84 | 0.97× | 0.65× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 263.0 | 60.40 | 59.35 | 81.40 | 90.34 | 99.58 | - | 0.69× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 379.9 | 41.84 | 40.15 | 61.86 | 77.88 | 87.08 | 1.44× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 494.1 | 32.15 | 31.28 | 45.83 | 55.18 | 81.58 | 1.88× | 1.30× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 389.2 | 40.75 | 40.08 | 58.57 | 68.74 | 85.24 | 1.48× | 1.02× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 286.8 | 55.45 | 52.09 | 95.74 | 128.48 | 144.97 | 1.09× | 0.75× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 415.6 | 38.21 | 35.66 | 53.27 | 107.31 | 128.71 | 1.58× | 1.09× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 295.3 | 53.89 | 53.00 | 71.91 | 83.86 | 97.13 | - | 0.70× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 423.3 | 37.51 | 36.77 | 49.67 | 61.12 | 75.56 | 1.43× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 477.6 | 33.19 | 32.36 | 44.21 | 49.12 | 56.26 | 1.62× | 1.13× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 283.9 | 56.05 | 53.27 | 84.05 | 124.11 | 135.50 | 0.96× | 0.67× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 275.8 | 57.68 | 54.69 | 81.80 | 103.26 | 116.24 | 0.93× | 0.65× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 256.9 | 61.83 | 56.99 | 101.55 | 124.73 | 141.60 | 0.87× | 0.61× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 236.7 | 67.41 | 65.00 | 94.70 | 109.13 | 133.56 | - | 0.69× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 344.2 | 46.41 | 42.07 | 64.81 | 170.53 | 396.53 | 1.45× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 378.4 | 42.14 | 37.02 | 80.26 | 129.38 | 158.15 | 1.60× | 1.10× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 227.9 | 69.98 | 67.20 | 117.25 | 143.10 | 210.79 | 0.96× | 0.66× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 189.0 | 84.54 | 81.66 | 143.27 | 200.22 | 245.53 | 0.80× | 0.55× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 353.9 | 45.13 | 42.05 | 80.82 | 108.57 | 190.48 | 1.50× | 1.03× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 183.1 | 87.18 | 63.26 | 293.38 | 523.55 | 671.31 | - | 0.45× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 403.6 | 39.53 | 38.38 | 56.40 | 70.51 | 179.95 | 2.20× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 363.3 | 43.90 | 39.29 | 86.19 | 114.18 | 168.08 | 1.98× | 0.90× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 188.0 | 84.08 | 79.69 | 134.17 | 158.68 | 234.94 | 1.03× | 0.47× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 165.2 | 96.56 | 90.17 | 155.83 | 197.01 | 255.74 | 0.90× | 0.41× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 246.2 | 64.78 | 58.77 | 116.92 | 153.79 | 192.73 | 1.34× | 0.61× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_coord` | 108.4 | 146.88 | 145.08 | 176.01 | 191.97 | 207.79 | - | 0.57× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_matched_coord` | 189.5 | 83.89 | 80.07 | 122.45 | 150.38 | 167.35 | 1.75× | - |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `redis_coord` | 153.2 | 103.25 | 96.48 | 163.38 | 182.10 | 200.80 | 1.41× | 0.81× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `qdrant_coord` | 146.2 | 108.11 | 105.04 | 160.41 | 195.90 | 235.79 | 1.35× | 0.77× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `milvus_coord` | 37.4 | 422.88 | 432.27 | 543.28 | 600.77 | 618.81 | 0.34× | 0.20× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `vespa_coord` | 109.8 | 144.81 | 145.15 | 218.71 | 261.04 | 287.75 | 1.01× | 0.58× |

---

## Full Results — Concurrency 1 (Single-Query Latency)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 104.3 | 9.54 | 9.43 | 13.28 | 16.75 | 17.80 | - | 0.72× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 145.1 | 6.85 | 6.50 | 8.82 | 11.04 | 25.67 | 1.39× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 140.4 | 7.06 | 6.52 | 10.37 | 12.51 | 12.84 | 1.35× | 0.97× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 41.4 | 24.10 | 11.72 | 51.73 | 53.02 | 55.25 | 0.40× | 0.29× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 86.6 | 11.50 | 10.80 | 15.78 | 21.53 | 40.49 | 0.83× | 0.60× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 88.5 | 11.26 | 10.37 | 15.62 | 20.74 | 21.34 | 0.85× | 0.61× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 128.4 | 7.75 | 7.22 | 10.59 | 14.02 | 55.19 | - | 0.72× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 179.3 | 5.54 | 5.34 | 6.83 | 9.03 | 9.62 | 1.40× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 165.0 | 6.01 | 5.52 | 9.01 | 12.02 | 14.57 | 1.29× | 0.92× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 20.4 | 49.08 | 48.88 | 52.89 | 55.90 | 56.97 | 0.16× | 0.11× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 96.7 | 10.30 | 9.65 | 14.74 | 18.62 | 22.72 | 0.75× | 0.54× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 86.3 | 11.55 | 10.89 | 16.62 | 18.34 | 23.63 | 0.67× | 0.48× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 120.6 | 8.25 | 8.01 | 10.94 | 14.48 | 17.38 | - | 0.67× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 180.6 | 5.50 | 5.34 | 6.64 | 7.76 | 13.69 | 1.50× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 159.5 | 6.23 | 5.80 | 9.61 | 11.65 | 12.34 | 1.32× | 0.88× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 74.6 | 13.38 | 8.32 | 49.60 | 51.31 | 57.57 | 0.62× | 0.41× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 92.2 | 10.82 | 9.98 | 15.82 | 18.23 | 34.02 | 0.76× | 0.51× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 82.0 | 12.16 | 11.14 | 19.05 | 23.21 | 38.70 | 0.68× | 0.45× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 143.7 | 6.92 | 6.42 | 10.04 | 12.96 | 15.24 | - | 0.74× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 194.3 | 5.11 | 4.76 | 6.07 | 7.32 | 46.24 | 1.35× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 162.6 | 6.11 | 5.53 | 9.48 | 11.34 | 12.25 | 1.13× | 0.84× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 118.0 | 8.45 | 7.99 | 11.69 | 13.80 | 16.30 | 0.82× | 0.61× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 92.8 | 10.75 | 9.82 | 15.22 | 29.32 | 35.30 | 0.65× | 0.48× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 87.4 | 11.41 | 9.88 | 15.05 | 22.64 | 108.24 | 0.61× | 0.45× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 158.6 | 6.26 | 6.11 | 8.81 | 9.88 | 10.35 | - | 1.07× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 148.2 | 6.69 | 6.11 | 9.76 | 11.56 | 39.19 | 0.93× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 92.2 | 10.80 | 10.22 | 14.48 | 16.85 | 21.55 | 0.58× | 0.62× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 44.6 | 22.41 | 9.53 | 49.85 | 54.22 | 70.13 | 0.28× | 0.30× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 43.6 | 22.89 | 12.84 | 44.92 | 149.54 | 268.93 | 0.28× | 0.29× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 77.8 | 12.81 | 12.12 | 17.89 | 20.36 | 22.25 | 0.49× | 0.53× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 173.1 | 5.74 | 5.37 | 8.76 | 12.43 | 14.61 | - | 0.82× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 209.9 | 4.72 | 4.45 | 6.80 | 8.15 | 8.72 | 1.21× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 97.4 | 10.23 | 9.67 | 14.06 | 16.11 | 16.19 | 0.56× | 0.46× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 20.6 | 48.39 | 48.10 | 51.43 | 53.91 | 55.52 | 0.12× | 0.10× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 105.3 | 9.47 | 8.78 | 13.10 | 20.29 | 31.26 | 0.61× | 0.50× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 87.3 | 11.43 | 11.00 | 16.80 | 18.38 | 19.14 | 0.50× | 0.42× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 115.4 | 8.63 | 8.19 | 12.14 | 13.38 | 14.66 | - | 0.77× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 149.7 | 6.65 | 6.41 | 8.21 | 8.92 | 13.85 | 1.30× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 133.2 | 7.47 | 6.82 | 10.76 | 15.51 | 19.29 | 1.15× | 0.89× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 98.6 | 10.12 | 9.16 | 14.19 | 19.77 | 49.27 | 0.85× | 0.66× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 84.6 | 11.80 | 10.93 | 18.30 | 27.67 | 30.41 | 0.73× | 0.57× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 85.3 | 11.69 | 10.58 | 19.74 | 23.69 | 25.29 | 0.74× | 0.57× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 131.7 | 7.55 | 6.85 | 11.42 | 14.34 | 19.69 | - | 0.75× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 176.2 | 5.64 | 5.54 | 6.76 | 8.28 | 8.79 | 1.34× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 161.3 | 6.16 | 5.63 | 8.71 | 10.71 | 15.02 | 1.22× | 0.92× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 111.9 | 8.91 | 8.07 | 11.92 | 15.48 | 62.70 | 0.85× | 0.64× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 97.2 | 10.27 | 9.48 | 15.17 | 22.70 | 37.21 | 0.74× | 0.55× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 91.1 | 10.94 | 10.18 | 16.19 | 18.15 | 21.04 | 0.69× | 0.52× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 95.6 | 10.42 | 9.98 | 14.75 | 18.72 | 23.56 | - | 0.77× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 123.4 | 8.06 | 7.89 | 9.27 | 10.09 | 11.38 | 1.29× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 121.0 | 8.23 | 8.04 | 11.15 | 12.91 | 14.70 | 1.27× | 0.98× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 81.9 | 12.18 | 11.34 | 16.81 | 20.95 | 77.53 | 0.86× | 0.66× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 72.0 | 13.86 | 13.14 | 18.61 | 25.65 | 34.28 | 0.75× | 0.58× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 85.2 | 11.71 | 10.92 | 16.55 | 18.26 | 19.98 | 0.89× | 0.69× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 109.7 | 9.08 | 8.37 | 12.59 | 15.70 | 20.70 | - | 0.81× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 135.6 | 7.34 | 6.94 | 8.36 | 21.34 | 27.87 | 1.24× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 123.0 | 8.09 | 7.11 | 10.55 | 14.89 | 76.15 | 1.12× | 0.91× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 89.0 | 11.21 | 10.51 | 16.10 | 19.09 | 21.73 | 0.81× | 0.66× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 81.2 | 12.28 | 11.02 | 17.24 | 24.34 | 77.81 | 0.74× | 0.60× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 88.9 | 11.22 | 10.53 | 15.94 | 18.70 | 22.39 | 0.81× | 0.66× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 80.7 | 12.37 | 11.59 | 19.38 | 26.67 | 34.29 | - | 0.77× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 105.1 | 9.49 | 8.92 | 13.00 | 17.71 | 27.17 | 1.30× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 97.0 | 10.29 | 9.36 | 18.14 | 22.92 | 28.71 | 1.20× | 0.92× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 61.3 | 16.29 | 14.62 | 25.64 | 37.30 | 92.09 | 0.76× | 0.58× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 51.6 | 19.33 | 17.58 | 29.91 | 43.38 | 48.84 | 0.64× | 0.49× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 70.7 | 14.12 | 12.32 | 21.44 | 72.63 | 120.72 | 0.88× | 0.67× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 100.5 | 9.93 | 9.10 | 15.52 | 18.40 | 19.87 | - | 0.79× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 127.2 | 7.84 | 7.48 | 9.50 | 14.32 | 17.61 | 1.27× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 114.1 | 8.74 | 8.39 | 12.36 | 14.21 | 16.86 | 1.13× | 0.90× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 60.5 | 16.49 | 14.39 | 25.01 | 69.83 | 94.47 | 0.60× | 0.48× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 53.1 | 18.80 | 16.00 | 32.93 | 44.40 | 73.97 | 0.53× | 0.42× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 69.4 | 14.37 | 13.69 | 19.40 | 31.69 | 33.23 | 0.69× | 0.55× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_coord` | 45.8 | 21.80 | 21.19 | 27.73 | 35.52 | 37.56 | - | 0.62× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_matched_coord` | 73.6 | 13.55 | 12.93 | 16.75 | 18.70 | 49.99 | 1.61× | - |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `redis_coord` | 36.0 | 27.74 | 26.79 | 34.77 | 41.16 | 77.89 | 0.79× | 0.49× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `qdrant_coord` | 33.3 | 30.02 | 28.46 | 38.43 | 69.57 | 86.16 | 0.73× | 0.45× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `milvus_coord` | 17.1 | 58.50 | 43.20 | 142.13 | 235.28 | 293.00 | 0.37× | 0.23× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `vespa_coord` | 27.7 | 36.06 | 33.46 | 50.04 | 78.14 | 131.41 | 0.60× | 0.38× |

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
