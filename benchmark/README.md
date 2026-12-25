# Dual-mode KNN benchmarks

We tested Elasticsearch 9.2.1 with native vector search and with Redis, Qdrant, Milvus, and Vespa. Each run used the same 250,000 vectors, 200 query vectors and seven workloads (six 3-shard dual-mode workloads plus a dedicated 10-shard heavy-hybrid coordinator workload). The two native configurations let you compare offloading with keeping six Elasticsearch CPUs or giving all twelve server CPUs to Elasticsearch.

**Run started** 2026-12-25 15:50 UTC · **Host** 16 vCPUs (AMD Ryzen 9 7945HX), 47 GiB RAM · **ID lookup** native `_id` via `TermsEnum.seekExact` (no segment lookup cache). Each configuration has one completed run on a shared host. CPU pinning separates the benchmark components, but other host activity can affect timings.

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

- **Coordinator throughput at concurrency 16 and 32.** Redis led five of seven coordinator workloads at both concurrency 16 and 32. At concurrency 32, Redis reached 966.0 QPS on Pure KNN, 1,154.4 QPS on High-K, 775.2 QPS on Hybrid, 507.1 QPS on Hybrid Full, and 437.2 QPS on Live Traffic. Vespa also outperformed Native ES 12c across those same five workloads (655.4 vs. 539.2 QPS on Pure KNN, 769.0 vs. 604.1 QPS on High-K, 651.0 vs. 501.2 QPS on Hybrid, 482.2 vs. 383.1 QPS on Hybrid Full, and 418.9 vs. 382.0 QPS on Live Traffic), while Qdrant beat Native ES 12c on High-K (656.5 QPS), Hybrid (607.8 QPS), and Hybrid Full (441.3 QPS).
- **Scenario 7 — Heavy Hybrid 10-Shard (`k=1000`, 10% filter, `rescore=1000`, `size=20`).** When Elasticsearch fans out BM25 + 3 aggregations + `rescore(window=1000)` across 10 shards, Native ES 12c led at 200.6 QPS (p99 247.92 ms) at concurrency 32 because all 12 CPUs serve ES shard execution. Among external backends (6 ES CPUs + 6 vector CPUs), **Qdrant** led at **163.4 QPS** (1.54× ES 6c, p99 375.08 ms), closely followed by **Redis** at **162.8 QPS** (1.53× ES 6c, p99 327.42 ms) and **Vespa** at **117.7 QPS** (1.11× ES 6c), while Milvus slowed to 37.1 QPS (p99 1,090.73 ms) under `k=1000` filtered HNSW concurrency.
- **Shard mode at concurrency 32 (3-shard workloads).** Redis led four of six shard-mode workloads (710.2 QPS Pure KNN, 807.2 QPS High-K, 593.2 QPS Hybrid, and 431.1 QPS Live Traffic) and led five of six at concurrency 16, while Native ES 12c led Filtered 1% (1,152.7 QPS) and Hybrid Full (453.3 QPS) at concurrency 32.
- **Selective 1% filter.** Native ES 12c led the 1% multi-predicate filter across all three concurrency levels in both modes (1,161.5 QPS coordinator and 1,152.7 QPS shard at concurrency 32). Qdrant led the external backends at 770.7 QPS coordinator (1.34× ES 6c), followed by Milvus at 581.9 QPS (1.01× ES 6c) and Vespa at 570.6 QPS (0.99× ES 6c).
- **Live search at concurrency 32.** In coordinator mode, Redis led throughput (437.2 QPS, 1.73× ES 6c / 1.14× ES 12c, p99 159.45 ms), ahead of Vespa (418.9 QPS, 1.66× ES 6c / 1.10× ES 12c, p99 168.85 ms) and Native ES 12c (382.0 QPS, lowest coordinator p99 at 136.77 ms). In shard mode, Redis led throughput at 431.1 QPS (1.81× ES 6c / 1.03× ES 12c, p99 135.87 ms), ahead of Native ES 12c (420.5 QPS, lowest shard p99 at 121.47 ms).

### Heavy Hybrid 10-Shard (`k=1000`, 10% filter, `rescore=1000`, `size=20`) at concurrency 32

| Configuration | Coordinator QPS | p50 (ms) | p99 (ms) | vs ES (6c) | vs ES (12c) |
| --- | ---: | ---: | ---: | ---: | ---: |
| ES 6c | 106.4 | 295.90 | 392.65 | - | 0.53× |
| ES 12c | 200.6 | 153.43 | 247.92 | 1.89× | - |
| Redis | 162.8 | 182.52 | 327.42 | 1.53× | 0.81× |
| Qdrant | 163.4 | 185.92 | 375.08 | 1.54× | 0.81× |
| Milvus | 37.1 | 883.31 | 1090.73 | 0.35× | 0.18× |
| Vespa | 117.7 | 257.73 | 445.36 | 1.11× | 0.59× |

### Live traffic at concurrency 32

The writer targets **60 upserts/s**. The harness reports one achieved write rate per configuration over the entire live phase, including warmup, both modes and all concurrency levels. The QPS and p99 figures below cover only concurrency 32.

| Configuration | Writes/s | Coordinator QPS | Coordinator p99 (ms) | Shard QPS | Shard p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| ES 6c | 59.97 | 252.1 | 170.34 | 238.4 | 392.88 |
| ES 12c | 56.11 | 382.0 | 136.77 | 420.5 | 121.47 |
| Redis | 59.54 | 437.2 | 159.45 | 431.1 | 135.87 |
| Qdrant | 55.63 | 308.1 | 203.70 | 225.1 | 254.43 |
| Milvus | 57.30 | 227.4 | 261.95 | 184.0 | 384.16 |
| Vespa | 56.22 | 418.9 | 168.85 | 315.9 | 172.89 |

---

## Indexing time and footprint

| Tier | Index or feed time | ES index size | Backend memory across three nodes |
|---|---:|---:|---|
| Native ES 6c | 79.74 s | 762.7 MiB | — |
| Native ES 12c | 62.65 s | 763.2 MiB | — |
| ES with `external_knn` (mean) | 8.91 s | 18.0 MiB | — |
| Redis | 22.14 s | — | 1,947.5 MiB used / 1,906.9 MiB RSS |
| Qdrant | 145.02 s | — | 451.6 MiB allocated / 612.2 MiB resident |
| Milvus | 85.09 s | — | 89.9 MiB Go allocations / 1,915.0 MiB RSS |
| Vespa | 131.04 s feed + 75.05 s deploy | — | 178.5 MiB used / 732.3 MiB Proton allocation |

The Elasticsearch index without vectors used **97.6% less disk** than native ES 6c. ES bulk indexing was **9.0×** as fast as native ES 6c and **7.0×** as fast as ES 12c. The `external_knn` row averages the four ES runs and excludes the separate backend feed time and storage.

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

All 12 engine and mode combinations passed the 1% filter check, and all 6 coordinator configurations passed the Scenario 7 10-shard (`size=20`, `category=cat_0`) filter sanity check. The benchmark completed 116,964 measured searches with no degradation headers, failed shards, timeouts or live-write errors.

The following tables compare QPS with each native ES baseline **in the same scenario, mode and concurrency**. Ratios use the values in the JSON report before rounding for display.

---

## Full Results — Concurrency 32 (High-Load Production)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 392.4 | 80.81 | 79.22 | 110.42 | 132.87 | 155.36 | - | 0.73× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 539.2 | 58.78 | 58.46 | 77.15 | 87.59 | 104.29 | 1.37× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 966.0 | 32.60 | 31.36 | 50.35 | 59.25 | 64.64 | 2.46× | 1.79× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 492.0 | 61.42 | 55.25 | 111.91 | 137.75 | 153.96 | 1.25× | 0.91× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 448.5 | 70.54 | 64.06 | 159.67 | 190.15 | 205.79 | 1.14× | 0.83× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 655.4 | 47.88 | 44.55 | 82.52 | 110.90 | 146.54 | 1.67× | 1.22× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 391.4 | 81.16 | 81.27 | 105.40 | 127.93 | 165.22 | - | 0.70× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 556.7 | 56.27 | 55.04 | 74.59 | 83.72 | 94.12 | 1.42× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 710.2 | 44.39 | 34.44 | 137.04 | 142.69 | 153.15 | 1.81× | 1.28× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 397.8 | 77.91 | 76.35 | 102.67 | 119.92 | 153.50 | 1.02× | 0.71× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 355.1 | 89.05 | 82.01 | 145.82 | 170.63 | 184.55 | 0.91× | 0.64× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 306.5 | 103.03 | 94.91 | 179.77 | 210.88 | 247.80 | 0.78× | 0.55× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 409.5 | 77.39 | 76.74 | 103.43 | 128.28 | 164.30 | - | 0.68× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 604.1 | 52.51 | 51.43 | 70.52 | 84.56 | 100.08 | 1.48× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 1154.4 | 27.21 | 26.25 | 40.06 | 48.16 | 53.37 | 2.82× | 1.91× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 656.5 | 47.88 | 46.22 | 68.34 | 82.34 | 88.17 | 1.60× | 1.09× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 475.2 | 66.50 | 64.64 | 102.37 | 119.67 | 128.74 | 1.16× | 0.79× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 769.0 | 40.73 | 39.16 | 60.00 | 72.97 | 82.44 | 1.88× | 1.27× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 442.9 | 71.54 | 67.07 | 123.54 | 139.31 | 156.91 | - | 0.69× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 638.8 | 49.39 | 48.34 | 70.66 | 80.91 | 97.82 | 1.44× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 807.2 | 38.91 | 38.44 | 51.25 | 58.54 | 67.16 | 1.82× | 1.26× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 402.0 | 79.09 | 70.81 | 125.09 | 144.05 | 156.60 | 0.91× | 0.63× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 343.1 | 92.20 | 91.51 | 127.73 | 162.81 | 177.79 | 0.77× | 0.54× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 352.3 | 89.77 | 85.28 | 135.37 | 156.54 | 169.90 | 0.80× | 0.55× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 573.9 | 55.29 | 54.43 | 81.62 | 95.69 | 108.75 | - | 0.49× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 1161.5 | 27.20 | 26.72 | 39.45 | 45.41 | 51.88 | 2.02× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 385.2 | 80.83 | 78.81 | 112.02 | 125.39 | 140.63 | 0.67× | 0.33× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 770.7 | 38.63 | 36.86 | 56.41 | 62.98 | 82.99 | 1.34× | 0.66× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 581.9 | 54.37 | 50.97 | 90.13 | 97.09 | 107.87 | 1.01× | 0.50× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 570.6 | 55.19 | 48.54 | 105.39 | 123.02 | 308.59 | 0.99× | 0.49× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 792.0 | 40.01 | 36.45 | 66.16 | 85.19 | 100.27 | - | 0.69× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 1152.7 | 27.39 | 24.77 | 49.27 | 59.17 | 69.85 | 1.46× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 341.8 | 92.96 | 90.98 | 140.67 | 170.15 | 194.83 | 0.43× | 0.30× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 443.0 | 69.20 | 66.33 | 98.08 | 127.06 | 141.58 | 0.56× | 0.38× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 306.9 | 103.20 | 97.24 | 161.62 | 198.40 | 247.62 | 0.39× | 0.27× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 318.1 | 99.57 | 92.33 | 148.32 | 175.28 | 207.78 | 0.40× | 0.28× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 370.4 | 85.54 | 84.11 | 107.41 | 122.98 | 146.17 | - | 0.74× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 501.2 | 63.12 | 62.58 | 81.28 | 95.45 | 100.30 | 1.35× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 775.2 | 40.65 | 35.39 | 120.86 | 137.62 | 145.53 | 2.09× | 1.55× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 607.8 | 51.92 | 49.24 | 80.91 | 98.39 | 110.58 | 1.64× | 1.21× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 472.5 | 66.89 | 66.60 | 103.86 | 121.79 | 135.77 | 1.28× | 0.94× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 651.0 | 48.18 | 44.44 | 85.41 | 120.91 | 134.01 | 1.76× | 1.30× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 375.4 | 84.68 | 82.31 | 114.73 | 129.87 | 156.48 | - | 0.68× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 555.1 | 57.11 | 55.22 | 81.81 | 89.18 | 125.56 | 1.48× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 593.2 | 53.53 | 53.37 | 71.86 | 78.08 | 93.37 | 1.58× | 1.07× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 394.6 | 80.10 | 75.11 | 122.61 | 144.80 | 163.83 | 1.05× | 0.71× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 358.7 | 88.20 | 84.98 | 124.89 | 154.16 | 179.31 | 0.96× | 0.65× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 307.0 | 103.18 | 97.68 | 150.53 | 169.21 | 239.24 | 0.82× | 0.55× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 270.8 | 117.48 | 112.08 | 162.99 | 191.40 | 241.80 | - | 0.71× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 383.1 | 82.47 | 80.26 | 117.25 | 133.59 | 144.05 | 1.41× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 507.1 | 62.22 | 59.15 | 109.23 | 126.75 | 136.69 | 1.87× | 1.32× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 441.3 | 72.05 | 69.92 | 118.94 | 129.85 | 166.31 | 1.63× | 1.15× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 388.8 | 81.08 | 79.46 | 130.77 | 145.21 | 153.56 | 1.44× | 1.01× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 482.2 | 65.56 | 68.34 | 89.70 | 99.25 | 111.48 | 1.78× | 1.26× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 282.5 | 112.31 | 108.84 | 153.71 | 177.52 | 195.75 | - | 0.62× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 453.3 | 70.09 | 67.65 | 96.39 | 112.55 | 129.61 | 1.60× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 434.1 | 72.84 | 66.11 | 134.81 | 145.33 | 172.16 | 1.54× | 0.96× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 340.0 | 92.82 | 90.29 | 123.31 | 152.40 | 170.06 | 1.20× | 0.75× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 299.8 | 105.72 | 97.27 | 169.96 | 196.50 | 220.16 | 1.06× | 0.66× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 300.9 | 105.30 | 102.13 | 148.27 | 167.79 | 184.71 | 1.07× | 0.66× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 252.1 | 126.47 | 125.18 | 156.19 | 170.34 | 185.57 | - | 0.66× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 382.0 | 83.40 | 81.24 | 109.45 | 136.77 | 179.21 | 1.52× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 437.2 | 73.07 | 63.50 | 135.29 | 159.45 | 189.09 | 1.73× | 1.14× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 308.1 | 103.55 | 98.13 | 170.07 | 203.70 | 243.22 | 1.22× | 0.81× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 227.4 | 140.31 | 137.32 | 234.34 | 261.95 | 320.66 | 0.90× | 0.60× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 418.9 | 76.14 | 73.12 | 125.66 | 168.85 | 232.85 | 1.66× | 1.10× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 238.4 | 133.78 | 122.84 | 191.56 | 392.88 | 470.67 | - | 0.57× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 420.5 | 75.90 | 73.63 | 103.93 | 121.47 | 203.02 | 1.76× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 431.1 | 74.05 | 70.72 | 111.72 | 135.87 | 173.04 | 1.81× | 1.03× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 225.1 | 141.76 | 132.85 | 226.17 | 254.43 | 352.19 | 0.94× | 0.54× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 184.0 | 173.32 | 152.56 | 303.00 | 384.16 | 470.08 | 0.77× | 0.44× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 315.9 | 100.88 | 97.69 | 141.79 | 172.89 | 208.17 | 1.33× | 0.75× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_coord` | 106.4 | 298.36 | 295.90 | 360.91 | 392.65 | 441.42 | - | 0.53× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_matched_coord` | 200.6 | 158.69 | 153.43 | 230.59 | 247.92 | 314.24 | 1.89× | - |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `redis_coord` | 162.8 | 192.79 | 182.52 | 288.18 | 327.42 | 372.77 | 1.53× | 0.81× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `qdrant_coord` | 163.4 | 191.36 | 185.92 | 293.84 | 375.08 | 416.58 | 1.54× | 0.81× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `milvus_coord` | 37.1 | 847.45 | 883.31 | 1083.58 | 1090.73 | 1110.22 | 0.35× | 0.18× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `vespa_coord` | 117.7 | 264.01 | 257.73 | 403.29 | 445.36 | 535.17 | 1.11× | 0.59× |

---

## Full Results — Concurrency 16 (Moderate Production Load)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 309.9 | 51.33 | 49.53 | 71.06 | 84.44 | 108.82 | - | 0.71× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 438.2 | 36.28 | 35.80 | 49.64 | 55.28 | 71.38 | 1.41× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 685.5 | 23.02 | 21.91 | 35.04 | 40.98 | 45.25 | 2.21× | 1.56× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 483.4 | 32.01 | 30.92 | 44.30 | 52.10 | 59.84 | 1.56× | 1.10× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 399.7 | 39.68 | 36.99 | 70.93 | 85.89 | 104.58 | 1.29× | 0.91× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 547.2 | 29.01 | 28.12 | 42.11 | 47.88 | 57.15 | 1.77× | 1.25× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 393.8 | 40.38 | 37.29 | 70.62 | 83.33 | 106.79 | - | 0.80× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 491.0 | 32.35 | 31.51 | 46.45 | 53.13 | 72.39 | 1.25× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 712.9 | 22.20 | 21.41 | 33.10 | 38.21 | 40.58 | 1.81× | 1.45× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 333.0 | 46.49 | 42.60 | 66.06 | 115.95 | 128.88 | 0.85× | 0.68× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 354.2 | 44.77 | 42.62 | 66.88 | 77.93 | 99.03 | 0.90× | 0.72× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 312.1 | 50.91 | 49.00 | 70.65 | 88.58 | 99.52 | 0.79× | 0.64× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 376.4 | 42.19 | 40.65 | 62.48 | 76.40 | 99.86 | - | 0.69× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 544.6 | 29.12 | 27.57 | 45.97 | 59.09 | 70.11 | 1.45× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 873.6 | 18.17 | 17.26 | 27.11 | 35.36 | 41.52 | 2.32× | 1.60× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 515.5 | 29.66 | 29.13 | 40.72 | 46.45 | 64.52 | 1.37× | 0.95× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 394.2 | 40.20 | 34.42 | 77.46 | 90.85 | 102.37 | 1.05× | 0.72× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 498.0 | 31.84 | 30.75 | 47.23 | 59.96 | 68.68 | 1.32× | 0.91× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 399.2 | 39.78 | 36.69 | 64.39 | 83.92 | 94.10 | - | 0.68× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 587.6 | 27.05 | 26.78 | 36.33 | 42.83 | 52.71 | 1.47× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 748.1 | 21.15 | 20.45 | 29.07 | 33.59 | 37.31 | 1.87× | 1.27× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 455.8 | 34.89 | 33.95 | 50.71 | 59.97 | 72.17 | 1.14× | 0.78× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 334.7 | 47.30 | 43.77 | 70.83 | 84.63 | 100.73 | 0.84× | 0.57× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 332.1 | 47.84 | 44.60 | 72.37 | 84.26 | 99.48 | 0.83× | 0.57× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 516.6 | 30.73 | 29.91 | 47.09 | 52.27 | 71.54 | - | 0.73× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 712.4 | 22.23 | 19.77 | 46.42 | 58.78 | 66.35 | 1.38× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 389.9 | 40.49 | 38.88 | 55.45 | 63.72 | 71.96 | 0.75× | 0.55× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 568.0 | 27.16 | 26.41 | 39.12 | 50.52 | 60.62 | 1.10× | 0.80× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 249.7 | 63.70 | 49.93 | 131.26 | 248.10 | 261.61 | 0.48× | 0.35× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 489.8 | 32.35 | 30.05 | 48.45 | 89.94 | 108.83 | 0.95× | 0.69× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 580.4 | 27.41 | 27.06 | 40.17 | 47.54 | 51.34 | - | 0.61× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 946.1 | 16.77 | 16.21 | 25.61 | 29.95 | 37.81 | 1.63× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 294.1 | 54.07 | 49.45 | 88.33 | 106.56 | 131.73 | 0.51× | 0.31× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 398.1 | 39.05 | 36.85 | 59.02 | 66.83 | 72.76 | 0.69× | 0.42× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 296.4 | 53.53 | 49.27 | 85.72 | 96.09 | 108.03 | 0.51× | 0.31× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 302.0 | 52.72 | 48.07 | 81.62 | 96.43 | 119.48 | 0.52× | 0.32× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 304.7 | 52.31 | 49.74 | 75.94 | 92.71 | 102.00 | - | 0.70× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 438.2 | 36.33 | 35.09 | 53.10 | 64.42 | 72.49 | 1.44× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 728.5 | 21.69 | 21.04 | 32.18 | 40.05 | 56.27 | 2.39× | 1.66× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 467.1 | 34.04 | 32.49 | 52.47 | 66.25 | 81.92 | 1.53× | 1.07× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 369.7 | 42.93 | 38.23 | 76.43 | 105.56 | 133.43 | 1.21× | 0.84× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 497.6 | 31.93 | 31.31 | 45.95 | 54.56 | 58.69 | 1.63× | 1.14× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 329.7 | 48.21 | 45.84 | 73.76 | 89.60 | 105.97 | - | 0.66× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 501.6 | 31.71 | 30.80 | 45.54 | 52.61 | 58.49 | 1.52× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 687.2 | 23.09 | 22.50 | 31.94 | 36.90 | 47.52 | 2.08× | 1.37× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 418.2 | 38.02 | 36.26 | 54.05 | 61.97 | 68.33 | 1.27× | 0.83× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 283.3 | 56.26 | 48.52 | 108.76 | 141.05 | 152.62 | 0.86× | 0.56× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 332.0 | 47.84 | 43.31 | 77.57 | 119.98 | 160.79 | 1.01× | 0.66× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 275.0 | 57.87 | 56.94 | 74.05 | 83.01 | 103.69 | - | 0.69× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 396.2 | 40.12 | 38.44 | 57.86 | 68.23 | 82.15 | 1.44× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 501.2 | 31.72 | 30.53 | 46.99 | 54.61 | 65.23 | 1.82× | 1.26× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 405.6 | 39.25 | 38.75 | 55.01 | 64.93 | 76.54 | 1.47× | 1.02× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 298.7 | 53.16 | 50.80 | 97.09 | 108.81 | 115.87 | 1.09× | 0.75× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 416.8 | 38.01 | 36.17 | 53.54 | 94.00 | 112.41 | 1.52× | 1.05× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 300.9 | 52.48 | 51.51 | 68.11 | 78.09 | 98.96 | - | 0.74× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 404.6 | 39.27 | 37.85 | 56.97 | 67.28 | 77.40 | 1.34× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 458.5 | 34.62 | 33.70 | 47.05 | 58.32 | 66.89 | 1.52× | 1.13× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 288.9 | 55.11 | 48.64 | 100.40 | 162.55 | 190.91 | 0.96× | 0.71× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 300.0 | 52.89 | 50.42 | 76.88 | 87.32 | 95.79 | 1.00× | 0.74× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 283.1 | 56.06 | 52.25 | 96.24 | 112.69 | 131.71 | 0.94× | 0.70× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 233.8 | 68.23 | 66.99 | 90.56 | 106.31 | 120.45 | - | 0.75× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 310.9 | 51.37 | 45.99 | 71.08 | 236.48 | 430.00 | 1.33× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 403.9 | 39.51 | 36.08 | 68.99 | 98.44 | 233.60 | 1.73× | 1.30× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 252.2 | 63.10 | 58.68 | 109.98 | 130.74 | 164.82 | 1.08× | 0.81× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 207.0 | 77.09 | 75.80 | 129.62 | 172.53 | 203.81 | 0.89× | 0.67× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 329.5 | 48.49 | 43.67 | 89.00 | 146.47 | 168.14 | 1.41× | 1.06× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 188.9 | 84.52 | 63.87 | 224.86 | 505.75 | 660.53 | - | 0.56× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 337.2 | 47.36 | 42.18 | 68.63 | 234.75 | 338.05 | 1.79× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 389.1 | 40.95 | 37.47 | 79.90 | 104.27 | 130.44 | 2.06× | 1.15× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 192.9 | 82.76 | 75.39 | 133.55 | 222.41 | 285.28 | 1.02× | 0.57× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 188.5 | 84.66 | 78.76 | 135.46 | 182.03 | 241.13 | 1.00× | 0.56× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 255.9 | 62.35 | 58.23 | 103.31 | 129.44 | 158.95 | 1.35× | 0.76× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_coord` | 99.2 | 160.49 | 156.69 | 194.62 | 266.63 | 291.34 | - | 0.52× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_matched_coord` | 191.4 | 83.17 | 79.80 | 110.10 | 174.69 | 186.82 | 1.93× | - |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `redis_coord` | 146.6 | 106.81 | 100.48 | 182.20 | 205.90 | 227.61 | 1.48× | 0.77× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `qdrant_coord` | 149.6 | 105.33 | 96.57 | 178.66 | 221.56 | 257.49 | 1.51× | 0.78× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `milvus_coord` | 32.5 | 486.36 | 464.52 | 740.49 | 933.91 | 944.72 | 0.33× | 0.17× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `vespa_coord` | 112.4 | 141.29 | 141.10 | 215.90 | 241.71 | 256.64 | 1.13× | 0.59× |

---

## Full Results — Concurrency 1 (Single-Query Latency)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 106.2 | 9.38 | 9.15 | 13.19 | 15.15 | 18.04 | - | 0.75× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 141.8 | 6.99 | 6.57 | 9.23 | 10.27 | 30.37 | 1.34× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 127.5 | 7.78 | 6.53 | 11.62 | 16.25 | 108.54 | 1.20× | 0.90× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 42.7 | 23.39 | 10.87 | 51.11 | 52.50 | 55.67 | 0.40× | 0.30× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 85.1 | 11.71 | 10.93 | 16.56 | 22.24 | 38.77 | 0.80× | 0.60× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 83.2 | 11.98 | 11.51 | 16.48 | 19.01 | 24.81 | 0.78× | 0.59× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 123.2 | 8.07 | 7.51 | 11.46 | 14.88 | 32.62 | - | 0.73× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 167.8 | 5.91 | 5.67 | 7.72 | 9.47 | 20.71 | 1.36× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 166.7 | 5.94 | 5.72 | 8.44 | 10.62 | 11.94 | 1.35× | 0.99× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 20.3 | 49.23 | 48.81 | 52.65 | 55.21 | 56.16 | 0.16× | 0.12× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 92.5 | 10.77 | 10.12 | 15.17 | 18.18 | 23.47 | 0.75× | 0.55× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 83.7 | 11.91 | 11.40 | 16.70 | 19.02 | 19.72 | 0.68× | 0.50× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 135.5 | 7.34 | 7.14 | 10.04 | 11.82 | 12.10 | - | 0.84× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 161.3 | 6.15 | 5.80 | 7.69 | 11.63 | 16.78 | 1.19× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 171.4 | 5.81 | 5.47 | 8.05 | 8.79 | 11.65 | 1.27× | 1.06× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 97.5 | 10.23 | 8.34 | 14.44 | 49.05 | 50.38 | 0.72× | 0.60× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 90.0 | 11.08 | 10.30 | 16.42 | 19.31 | 29.88 | 0.66× | 0.56× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 88.0 | 11.32 | 10.73 | 15.71 | 19.18 | 20.79 | 0.65× | 0.55× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 151.1 | 6.58 | 6.02 | 9.19 | 11.49 | 15.98 | - | 0.80× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 188.9 | 5.25 | 5.08 | 6.62 | 7.81 | 8.40 | 1.25× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 163.1 | 6.11 | 5.43 | 9.82 | 11.56 | 12.32 | 1.08× | 0.86× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 113.3 | 8.79 | 7.97 | 11.67 | 15.26 | 50.69 | 0.75× | 0.60× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 97.1 | 10.27 | 9.44 | 15.56 | 20.08 | 20.82 | 0.64× | 0.51× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 88.3 | 11.29 | 9.83 | 16.06 | 21.55 | 90.01 | 0.58× | 0.47× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 170.5 | 5.83 | 5.39 | 9.40 | 10.51 | 11.27 | - | 1.02× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 166.4 | 5.97 | 5.41 | 8.80 | 10.61 | 41.59 | 0.98× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 95.2 | 10.47 | 10.03 | 14.54 | 16.40 | 20.46 | 0.56× | 0.57× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 45.7 | 21.86 | 9.60 | 48.36 | 50.45 | 54.53 | 0.27× | 0.27× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 103.1 | 9.67 | 8.76 | 12.93 | 15.13 | 89.98 | 0.60× | 0.62× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 73.6 | 13.56 | 12.93 | 18.27 | 20.58 | 25.39 | 0.43× | 0.44× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 183.6 | 5.41 | 5.15 | 8.11 | 8.82 | 12.04 | - | 0.85× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 215.8 | 4.60 | 4.27 | 6.95 | 9.39 | 9.74 | 1.18× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 90.4 | 11.04 | 10.34 | 15.62 | 17.98 | 19.89 | 0.49× | 0.42× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 20.7 | 48.34 | 48.38 | 51.41 | 53.78 | 55.41 | 0.11× | 0.10× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 48.4 | 20.62 | 12.00 | 34.90 | 191.61 | 414.46 | 0.26× | 0.22× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 88.8 | 11.23 | 10.51 | 16.01 | 17.75 | 22.59 | 0.48× | 0.41× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 109.3 | 9.11 | 8.60 | 12.39 | 15.49 | 41.26 | - | 0.75× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 146.5 | 6.79 | 6.46 | 8.73 | 11.89 | 21.52 | 1.34× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 129.9 | 7.68 | 6.41 | 12.14 | 16.74 | 85.47 | 1.19× | 0.89× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 98.8 | 10.08 | 9.06 | 14.59 | 16.88 | 63.20 | 0.90× | 0.67× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 82.2 | 12.13 | 10.38 | 20.79 | 28.91 | 45.73 | 0.75× | 0.56× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 92.8 | 10.75 | 10.03 | 15.04 | 16.99 | 19.30 | 0.85× | 0.63× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 126.3 | 7.88 | 7.37 | 11.08 | 12.82 | 13.49 | - | 0.72× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 175.7 | 5.66 | 5.55 | 6.54 | 7.81 | 9.28 | 1.39× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 164.1 | 6.08 | 5.43 | 9.61 | 11.12 | 12.65 | 1.30× | 0.93× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 108.6 | 9.16 | 8.04 | 12.13 | 16.82 | 78.69 | 0.86× | 0.62× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 103.4 | 9.64 | 8.63 | 13.61 | 26.57 | 40.82 | 0.82× | 0.59× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 98.0 | 10.17 | 9.41 | 14.61 | 17.90 | 18.76 | 0.78× | 0.56× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 98.4 | 10.13 | 9.55 | 13.73 | 17.67 | 34.77 | - | 0.79× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 124.4 | 8.00 | 7.84 | 9.04 | 10.26 | 23.18 | 1.26× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 104.2 | 9.57 | 8.84 | 13.57 | 15.76 | 84.40 | 1.06× | 0.84× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 83.3 | 11.96 | 11.41 | 14.97 | 17.62 | 70.80 | 0.85× | 0.67× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 82.4 | 12.11 | 11.49 | 16.75 | 21.15 | 32.52 | 0.84× | 0.66× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 77.7 | 12.84 | 12.64 | 16.83 | 19.46 | 25.20 | 0.79× | 0.62× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 117.4 | 8.48 | 7.67 | 12.92 | 14.48 | 17.30 | - | 0.82× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 142.5 | 6.98 | 6.76 | 7.94 | 9.49 | 21.69 | 1.21× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 117.4 | 8.49 | 7.40 | 12.10 | 15.31 | 104.28 | 1.00× | 0.82× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 91.8 | 10.85 | 10.18 | 15.74 | 18.98 | 49.96 | 0.78× | 0.64× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 85.5 | 11.66 | 10.41 | 17.92 | 23.04 | 73.42 | 0.73× | 0.60× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 86.1 | 11.57 | 11.17 | 15.07 | 19.28 | 21.04 | 0.73× | 0.60× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 68.7 | 14.54 | 13.47 | 22.30 | 28.45 | 28.67 | - | 0.69× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 99.8 | 9.99 | 9.59 | 14.05 | 18.00 | 19.80 | 1.45× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 104.2 | 9.55 | 8.47 | 14.90 | 24.58 | 58.97 | 1.52× | 1.04× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 63.2 | 15.77 | 14.52 | 23.91 | 31.70 | 79.15 | 0.92× | 0.63× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 50.1 | 19.91 | 17.61 | 33.20 | 66.22 | 78.82 | 0.73× | 0.50× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 72.9 | 13.70 | 12.67 | 20.53 | 27.19 | 39.12 | 1.06× | 0.73× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 94.3 | 10.58 | 9.93 | 15.49 | 19.75 | 20.37 | - | 0.74× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 126.7 | 7.87 | 7.59 | 10.39 | 11.78 | 12.58 | 1.34× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 113.2 | 8.80 | 7.92 | 13.38 | 18.63 | 62.54 | 1.20× | 0.89× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 64.0 | 15.58 | 14.26 | 23.84 | 30.93 | 66.81 | 0.68× | 0.50× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 54.4 | 18.35 | 17.08 | 28.02 | 34.23 | 35.77 | 0.58× | 0.43× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 83.8 | 11.90 | 11.12 | 18.80 | 22.77 | 23.00 | 0.89× | 0.66× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_coord` | 45.2 | 22.06 | 21.65 | 26.74 | 28.36 | 36.62 | - | 0.63× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_matched_coord` | 71.4 | 13.96 | 13.38 | 18.45 | 20.85 | 46.35 | 1.58× | - |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `redis_coord` | 37.7 | 26.49 | 25.82 | 32.20 | 40.26 | 43.49 | 0.83× | 0.53× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `qdrant_coord` | 32.6 | 30.65 | 30.10 | 37.48 | 42.85 | 72.67 | 0.72× | 0.46× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `milvus_coord` | 24.8 | 40.26 | 37.53 | 54.80 | 78.44 | 86.09 | 0.55× | 0.35× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `vespa_coord` | 28.1 | 35.51 | 34.14 | 46.05 | 53.38 | 116.79 | 0.62× | 0.39× |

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
