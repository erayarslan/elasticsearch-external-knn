# Dual-mode KNN benchmarks

We tested Elasticsearch 9.2.1 with native vector search and with Redis, Qdrant, Milvus, and Vespa. Each run used the same 250,000 vectors, 200 query vectors and seven workloads (six 3-shard dual-mode workloads plus a dedicated 10-shard heavy-hybrid coordinator workload). The two native configurations let you compare offloading with keeping six Elasticsearch CPUs or giving all twelve server CPUs to Elasticsearch.

**Run started** 2026-12-21 08:37 UTC · **Host** 16 vCPUs (AMD Ryzen 9 7945HX), 47 GiB RAM · **ID lookup** native `_id` via `TermsEnum.seekExact` (no segment lookup cache). Each configuration has one completed run on a shared host. CPU pinning separates the benchmark components, but other host activity can affect timings.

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

- **Coordinator throughput at concurrency 16 and 32.** Redis led five of seven coordinator workloads at both concurrency 16 and 32. At concurrency 32, Redis reached 1,043.2 QPS on Pure KNN, 1,047.1 QPS on High-K, 1,061.1 QPS on Hybrid, 559.1 QPS on Hybrid Full, and 502.8 QPS on Live Traffic. Vespa and Qdrant also outperformed Native ES 12c on Pure KNN (707.1 and 585.8 vs. 579.5 QPS), High-K (732.3 and 692.5 vs. 651.9 QPS), Hybrid (711.5 and 614.2 vs. 506.1 QPS), and Hybrid Full (554.3 and 441.7 vs. 423.1 QPS).
- **Scenario 7 — Heavy Hybrid 10-Shard (`k=1000`, 10% filter, `rescore=1000`, `size=20`).** When Elasticsearch fans out BM25 + 3 aggregations + `rescore(window=1000)` across 10 shards, Native ES 12c led at 208.7 QPS (p99 244.27 ms) at concurrency 32 because all 12 CPUs serve ES shard execution. Among external backends (6 ES CPUs + 6 vector CPUs), **Qdrant** led at **178.4 QPS** (1.56× ES 6c, p99 299.03 ms), followed by **Redis** at **166.3 QPS** (1.46× ES 6c) and **Vespa** at **136.7 QPS** (1.20× ES 6c), while Milvus slowed to 36.7 QPS (p99 1,686.45 ms) under `k=1000` filtered HNSW concurrency.
- **Shard mode at concurrency 32 (3-shard workloads).** Redis led three of six shard-mode workloads (966.3 QPS Pure KNN, 774.5 QPS High-K, 706.1 QPS Hybrid) and led five of six at concurrency 16, while Native ES 12c led Filtered 1% (1,146.8 QPS), Hybrid Full (482.1 QPS), and Live Traffic (435.9 QPS, p99 116.59 ms) at concurrency 32.
- **Selective 1% filter.** Native ES 12c led the 1% multi-predicate filter across all three concurrency levels in both modes (1,166.8 QPS coordinator and 1,146.8 QPS shard at concurrency 32). Qdrant led the external backends at 921.4 QPS coordinator (1.45× ES 6c), followed by Vespa at 731.3 QPS (1.15× ES 6c) and Milvus at 673.1 QPS (1.06× ES 6c).
- **Live search at concurrency 32.** In coordinator mode, Redis had the highest throughput (502.8 QPS, 2.03× ES 6c / 1.29× ES 12c) and lowest p99 (126.83 ms), ahead of Native ES 12c (389.5 QPS, p99 139.81 ms) and Vespa (371.0 QPS, p99 162.59 ms). In shard mode, Native ES 12c led at 435.9 QPS (p99 116.59 ms), followed by Redis at 409.1 QPS (p99 132.57 ms).

### Heavy Hybrid 10-Shard (`k=1000`, 10% filter, `rescore=1000`, `size=20`) at concurrency 32

| Configuration | Coordinator QPS | p50 (ms) | p99 (ms) | vs ES (6c) | vs ES (12c) |
| --- | ---: | ---: | ---: | ---: | ---: |
| ES 6c | 114.2 | 276.70 | 372.45 | - | 0.55× |
| ES 12c | 208.7 | 149.65 | 244.27 | 1.83× | - |
| Redis | 166.3 | 177.59 | 350.64 | 1.46× | 0.80× |
| Qdrant | 178.4 | 169.46 | 299.03 | 1.56× | 0.85× |
| Milvus | 36.7 | 815.00 | 1686.45 | 0.32× | 0.18× |
| Vespa | 136.7 | 220.31 | 405.16 | 1.20× | 0.66× |

### Live traffic at concurrency 32

The writer targets **60 upserts/s**. The harness reports one achieved write rate per configuration over the entire live phase, including warmup, both modes and all concurrency levels. The QPS and p99 figures below cover only concurrency 32.

| Configuration | Writes/s | Coordinator QPS | Coordinator p99 (ms) | Shard QPS | Shard p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| ES 6c | 55.19 | 248.2 | 215.47 | 278.9 | 189.06 |
| ES 12c | 58.63 | 389.5 | 139.81 | 435.9 | 116.59 |
| Redis | 56.01 | 502.8 | 126.83 | 409.1 | 132.57 |
| Qdrant | 54.14 | 337.8 | 184.83 | 229.9 | 231.83 |
| Milvus | 56.44 | 258.2 | 292.76 | 203.6 | 279.63 |
| Vespa | 58.37 | 371.0 | 162.59 | 340.4 | 155.44 |

---

## Indexing time and footprint

| Tier | Index or feed time | ES index size | Backend memory across three nodes |
|---|---:|---:|---|
| Native ES 6c | 79.83 s | 762.8 MiB | — |
| Native ES 12c | 62.54 s | 763.3 MiB | — |
| ES with `external_knn` (mean) | 8.62 s | 18.0 MiB | — |
| Redis | 22.02 s | — | 1,947.4 MiB used / 1,902.5 MiB RSS |
| Qdrant | 123.37 s | — | 407.2 MiB allocated / 881.7 MiB resident |
| Milvus | 82.28 s | — | 96.5 MiB Go allocations / 1,882.8 MiB RSS |
| Vespa | 124.54 s feed + 76.03 s deploy | — | 187.0 MiB used / 777.8 MiB Proton allocation |

The Elasticsearch index without vectors used **97.6% less disk** than native ES 6c. ES bulk indexing was **9.3×** as fast as native ES 6c and **7.3×** as fast as ES 12c. The `external_knn` row averages the four ES runs and excludes the separate backend feed time and storage.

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

All 12 engine and mode combinations passed the 1% filter check, and all 6 coordinator configurations passed the Scenario 7 10-shard (`size=20`, `category=cat_0`) filter sanity check. The benchmark completed 118,160 measured searches with no degradation headers, failed shards, timeouts or live-write errors.

The following tables compare QPS with each native ES baseline **in the same scenario, mode and concurrency**. Ratios use the values in the JSON report before rounding for display.

---

## Full Results — Concurrency 32 (High-Load Production)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 374.7 | 84.58 | 81.86 | 117.08 | 137.23 | 151.61 | - | 0.65× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 579.5 | 54.73 | 53.38 | 73.42 | 92.64 | 103.96 | 1.55× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 1043.2 | 29.67 | 28.39 | 44.67 | 54.61 | 75.31 | 2.78× | 1.80× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 585.8 | 52.42 | 48.36 | 92.28 | 108.67 | 129.53 | 1.56× | 1.01× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 474.1 | 65.78 | 60.88 | 107.50 | 129.99 | 135.36 | 1.27× | 0.82× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 707.1 | 44.32 | 42.45 | 66.82 | 73.50 | 80.05 | 1.89× | 1.22× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 395.8 | 80.22 | 76.31 | 115.30 | 127.85 | 134.67 | - | 0.66× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 597.3 | 52.95 | 51.42 | 71.06 | 85.66 | 95.09 | 1.51× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 966.3 | 32.62 | 32.25 | 42.64 | 50.85 | 59.71 | 2.44× | 1.62× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 405.2 | 76.17 | 71.73 | 114.64 | 124.67 | 156.66 | 1.02× | 0.68× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 340.2 | 92.78 | 88.28 | 149.20 | 170.86 | 191.26 | 0.86× | 0.57× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 332.3 | 95.17 | 89.18 | 144.77 | 167.31 | 210.76 | 0.84× | 0.56× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 440.4 | 72.01 | 71.46 | 96.83 | 116.53 | 132.68 | - | 0.68× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 651.9 | 48.65 | 48.34 | 63.31 | 76.68 | 89.64 | 1.48× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 1047.1 | 30.11 | 28.85 | 47.72 | 55.15 | 57.90 | 2.38× | 1.61× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 692.5 | 45.54 | 44.06 | 65.59 | 79.42 | 88.39 | 1.57× | 1.06× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 523.0 | 60.33 | 56.70 | 94.43 | 109.75 | 119.97 | 1.19× | 0.80× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 732.3 | 42.87 | 39.61 | 70.23 | 85.78 | 95.19 | 1.66× | 1.12× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 442.0 | 71.65 | 68.60 | 107.68 | 124.01 | 146.79 | - | 0.67× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 661.0 | 47.97 | 46.76 | 63.06 | 78.28 | 108.42 | 1.50× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 774.5 | 40.80 | 40.05 | 57.95 | 65.74 | 72.11 | 1.75× | 1.17× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 426.4 | 74.19 | 68.31 | 126.70 | 149.93 | 181.45 | 0.96× | 0.65× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 366.3 | 86.85 | 84.81 | 125.28 | 150.83 | 167.37 | 0.83× | 0.55× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 381.4 | 83.09 | 80.30 | 119.87 | 136.80 | 151.77 | 0.86× | 0.58× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 635.7 | 49.76 | 47.06 | 82.44 | 95.22 | 115.04 | - | 0.54× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 1166.8 | 27.01 | 26.30 | 38.07 | 45.90 | 54.50 | 1.84× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 392.3 | 79.36 | 79.23 | 99.12 | 110.46 | 113.47 | 0.62× | 0.34× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 921.4 | 32.67 | 31.74 | 46.12 | 55.99 | 69.77 | 1.45× | 0.79× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 673.1 | 46.78 | 44.70 | 68.71 | 77.98 | 81.08 | 1.06× | 0.58× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 731.3 | 42.99 | 41.75 | 62.17 | 71.56 | 86.71 | 1.15× | 0.63× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 681.4 | 46.22 | 45.19 | 68.70 | 79.48 | 92.55 | - | 0.59× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 1146.8 | 27.59 | 25.50 | 45.19 | 54.41 | 60.18 | 1.68× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 274.9 | 115.61 | 100.07 | 198.57 | 235.05 | 258.79 | 0.40× | 0.24× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 616.8 | 49.53 | 46.91 | 69.73 | 81.34 | 95.82 | 0.91× | 0.54× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 217.8 | 133.90 | 130.91 | 224.39 | 289.85 | 308.90 | 0.32× | 0.19× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 326.2 | 97.35 | 90.14 | 147.26 | 173.98 | 213.10 | 0.48× | 0.28× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 365.0 | 86.98 | 86.67 | 108.22 | 123.04 | 138.04 | - | 0.72× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 506.1 | 62.75 | 61.23 | 81.00 | 90.62 | 97.33 | 1.39× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 1061.1 | 29.71 | 29.33 | 42.90 | 48.69 | 55.12 | 2.91× | 2.10× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 614.2 | 49.34 | 48.34 | 70.13 | 92.73 | 105.58 | 1.68× | 1.21× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 456.0 | 69.39 | 63.62 | 121.12 | 130.08 | 137.32 | 1.25× | 0.90× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 711.5 | 44.20 | 39.82 | 88.68 | 109.28 | 116.28 | 1.95× | 1.41× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 383.9 | 82.25 | 80.94 | 104.22 | 122.62 | 142.56 | - | 0.68× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 567.1 | 55.96 | 54.54 | 75.99 | 92.02 | 105.95 | 1.48× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 706.1 | 44.68 | 40.38 | 109.86 | 115.97 | 123.22 | 1.84× | 1.25× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 390.9 | 79.13 | 76.76 | 109.45 | 135.93 | 153.37 | 1.02× | 0.69× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 349.2 | 90.91 | 83.12 | 141.82 | 173.48 | 194.56 | 0.91× | 0.62× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 361.7 | 87.72 | 85.08 | 124.54 | 138.44 | 155.94 | 0.94× | 0.64× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 273.2 | 116.23 | 111.60 | 156.99 | 172.16 | 182.59 | - | 0.65× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 423.1 | 74.84 | 72.93 | 102.78 | 120.20 | 125.83 | 1.55× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 559.1 | 56.42 | 53.49 | 88.60 | 120.77 | 148.25 | 2.05× | 1.32× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 441.7 | 71.67 | 65.41 | 130.08 | 162.57 | 173.33 | 1.62× | 1.04× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 381.8 | 83.32 | 79.07 | 132.66 | 147.11 | 151.96 | 1.40× | 0.90× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 554.3 | 57.05 | 57.95 | 76.22 | 84.39 | 89.05 | 2.03× | 1.31× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 317.8 | 99.83 | 97.15 | 134.04 | 161.41 | 188.16 | - | 0.66× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 482.1 | 65.48 | 63.26 | 88.24 | 105.17 | 139.13 | 1.52× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 451.1 | 70.24 | 62.72 | 126.78 | 141.30 | 148.37 | 1.42× | 0.94× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 353.7 | 89.17 | 88.46 | 115.06 | 140.12 | 174.47 | 1.11× | 0.73× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 301.3 | 105.05 | 100.05 | 150.46 | 178.50 | 222.17 | 0.95× | 0.63× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 315.4 | 99.87 | 94.47 | 147.68 | 183.61 | 213.44 | 0.99× | 0.65× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 248.2 | 128.66 | 122.31 | 185.89 | 215.47 | 305.67 | - | 0.64× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 389.5 | 81.67 | 79.50 | 109.55 | 139.81 | 156.35 | 1.57× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 502.8 | 63.57 | 58.64 | 107.19 | 126.83 | 183.64 | 2.03× | 1.29× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 337.8 | 94.43 | 86.25 | 162.72 | 184.83 | 234.59 | 1.36× | 0.87× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 258.2 | 123.60 | 117.46 | 223.40 | 292.76 | 345.07 | 1.04× | 0.66× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 371.0 | 86.05 | 83.28 | 137.93 | 162.59 | 217.17 | 1.49× | 0.95× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 278.9 | 114.47 | 110.41 | 161.10 | 189.06 | 231.88 | - | 0.64× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 435.9 | 73.23 | 70.91 | 100.82 | 116.59 | 205.59 | 1.56× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 409.1 | 77.97 | 75.49 | 115.49 | 132.57 | 172.12 | 1.47× | 0.94× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 229.9 | 138.79 | 133.64 | 196.50 | 231.83 | 274.49 | 0.82× | 0.53× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 203.6 | 156.68 | 148.13 | 230.40 | 279.63 | 365.10 | 0.73× | 0.47× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 340.4 | 93.68 | 91.46 | 128.90 | 155.44 | 193.32 | 1.22× | 0.78× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_coord` | 114.2 | 278.32 | 276.70 | 338.50 | 372.45 | 410.58 | - | 0.55× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_matched_coord` | 208.7 | 152.01 | 149.65 | 206.11 | 244.27 | 281.88 | 1.83× | - |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `redis_coord` | 166.3 | 188.00 | 177.59 | 290.68 | 350.64 | 383.24 | 1.46× | 0.80× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `qdrant_coord` | 178.4 | 177.41 | 169.46 | 260.50 | 299.03 | 357.15 | 1.56× | 0.85× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `milvus_coord` | 36.7 | 850.70 | 815.00 | 1456.31 | 1686.45 | 1713.33 | 0.32× | 0.18× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `vespa_coord` | 136.7 | 230.60 | 220.31 | 362.56 | 405.16 | 481.06 | 1.20× | 0.66× |

---

## Full Results — Concurrency 16 (Moderate Production Load)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 343.7 | 46.31 | 45.52 | 66.95 | 79.80 | 93.79 | - | 0.71× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 486.7 | 32.66 | 31.81 | 46.95 | 55.78 | 77.13 | 1.42× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 690.1 | 22.95 | 19.52 | 36.49 | 104.73 | 114.08 | 2.01× | 1.42× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 495.3 | 31.15 | 30.39 | 45.62 | 51.94 | 61.76 | 1.44× | 1.02× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 409.1 | 38.85 | 35.53 | 63.51 | 88.98 | 100.87 | 1.19× | 0.84× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 602.3 | 26.21 | 25.51 | 35.83 | 41.69 | 46.20 | 1.75× | 1.24× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 404.5 | 39.35 | 37.20 | 58.58 | 83.33 | 97.23 | - | 0.75× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 541.9 | 29.25 | 28.57 | 39.47 | 47.34 | 57.04 | 1.34× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 568.5 | 27.95 | 22.64 | 72.77 | 105.41 | 112.72 | 1.41× | 1.05× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 380.0 | 40.83 | 37.26 | 67.94 | 90.26 | 120.42 | 0.94× | 0.70× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 343.2 | 46.36 | 43.33 | 69.66 | 91.93 | 110.39 | 0.85× | 0.63× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 340.6 | 46.63 | 44.57 | 67.93 | 81.24 | 100.71 | 0.84× | 0.63× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 376.9 | 42.20 | 40.73 | 62.30 | 72.43 | 89.35 | - | 0.65× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 577.6 | 27.54 | 26.65 | 39.44 | 56.30 | 67.75 | 1.53× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 648.3 | 24.42 | 23.82 | 36.10 | 44.88 | 48.14 | 1.72× | 1.12× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 566.0 | 27.96 | 27.41 | 40.34 | 49.22 | 64.45 | 1.50× | 0.98× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 365.3 | 42.94 | 40.91 | 67.54 | 76.56 | 100.90 | 0.97× | 0.63× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 554.4 | 28.57 | 25.38 | 41.57 | 105.83 | 121.89 | 1.47× | 0.96× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 441.4 | 36.01 | 34.42 | 53.08 | 67.15 | 84.88 | - | 0.70× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 628.1 | 25.29 | 24.39 | 37.63 | 46.33 | 57.39 | 1.42× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 654.3 | 24.19 | 23.64 | 35.41 | 40.38 | 44.85 | 1.48× | 1.04× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 454.7 | 34.96 | 33.32 | 50.12 | 57.21 | 61.28 | 1.03× | 0.72× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 349.4 | 45.41 | 40.95 | 72.94 | 86.71 | 96.37 | 0.79× | 0.56× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 361.2 | 43.86 | 42.58 | 62.39 | 73.94 | 83.52 | 0.82× | 0.58× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 607.4 | 26.13 | 24.69 | 40.50 | 52.43 | 57.18 | - | 0.77× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 793.8 | 20.00 | 18.66 | 30.78 | 54.84 | 69.01 | 1.31× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 368.8 | 42.83 | 39.32 | 64.78 | 88.45 | 99.08 | 0.61× | 0.46× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 726.8 | 20.82 | 19.80 | 29.48 | 38.67 | 48.96 | 1.20× | 0.92× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 435.7 | 36.46 | 32.37 | 65.48 | 89.98 | 97.36 | 0.72× | 0.55× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 559.9 | 28.38 | 26.15 | 42.26 | 93.06 | 104.88 | 0.92× | 0.71× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 626.0 | 25.39 | 24.84 | 38.60 | 44.35 | 49.61 | - | 0.64× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 981.8 | 16.18 | 15.04 | 26.91 | 45.83 | 59.97 | 1.57× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 321.5 | 49.27 | 45.67 | 81.68 | 96.97 | 111.31 | 0.51× | 0.33× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 536.0 | 28.65 | 26.42 | 44.51 | 61.00 | 66.96 | 0.86× | 0.55× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 309.9 | 51.31 | 47.13 | 85.00 | 113.65 | 139.85 | 0.50× | 0.32× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 314.0 | 50.64 | 46.54 | 83.02 | 99.58 | 137.62 | 0.50× | 0.32× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 352.3 | 45.08 | 43.75 | 62.76 | 82.79 | 88.09 | - | 0.74× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 473.9 | 33.57 | 33.14 | 46.34 | 54.71 | 63.01 | 1.35× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 836.8 | 18.94 | 18.14 | 28.38 | 32.68 | 56.09 | 2.38× | 1.77× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 474.7 | 32.68 | 29.54 | 55.74 | 95.67 | 112.25 | 1.35× | 1.00× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 371.4 | 42.77 | 39.24 | 71.25 | 139.92 | 152.58 | 1.05× | 0.78× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 562.3 | 28.18 | 27.14 | 43.36 | 49.69 | 64.42 | 1.60× | 1.19× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 366.2 | 43.44 | 41.67 | 67.11 | 76.98 | 86.73 | - | 0.68× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 537.8 | 29.53 | 28.48 | 42.77 | 55.12 | 62.55 | 1.47× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 712.4 | 22.17 | 21.79 | 30.63 | 34.30 | 42.97 | 1.95× | 1.32× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 420.5 | 36.61 | 35.80 | 49.79 | 60.72 | 67.38 | 1.15× | 0.78× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 287.3 | 55.39 | 47.25 | 118.99 | 153.66 | 178.46 | 0.78× | 0.53× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 347.6 | 45.77 | 42.83 | 72.73 | 90.49 | 102.44 | 0.95× | 0.65× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 287.5 | 55.23 | 54.37 | 72.07 | 81.41 | 89.09 | - | 0.73× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 392.5 | 40.53 | 39.02 | 57.32 | 65.07 | 75.86 | 1.37× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 448.7 | 35.40 | 34.32 | 54.99 | 64.96 | 82.03 | 1.56× | 1.14× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 421.9 | 37.50 | 37.35 | 51.27 | 62.64 | 75.69 | 1.47× | 1.07× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 292.9 | 54.28 | 46.49 | 106.07 | 132.09 | 141.31 | 1.02× | 0.75× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 433.4 | 36.71 | 33.09 | 81.07 | 93.53 | 100.49 | 1.51× | 1.10× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 303.2 | 52.42 | 50.78 | 71.18 | 86.89 | 102.44 | - | 0.71× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 425.5 | 36.84 | 35.09 | 57.08 | 68.91 | 87.52 | 1.40× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 458.0 | 34.70 | 33.71 | 46.39 | 52.89 | 58.91 | 1.51× | 1.08× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 317.2 | 50.18 | 47.05 | 72.25 | 106.55 | 136.47 | 1.05× | 0.75× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 285.3 | 55.76 | 51.86 | 83.49 | 94.55 | 141.16 | 0.94× | 0.67× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 303.2 | 52.45 | 49.61 | 75.73 | 114.01 | 153.91 | 1.00× | 0.71× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 240.2 | 66.49 | 63.23 | 95.64 | 107.60 | 137.78 | - | 0.72× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 331.3 | 48.17 | 44.63 | 65.09 | 120.35 | 318.36 | 1.38× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 385.1 | 41.45 | 37.80 | 76.90 | 116.10 | 183.79 | 1.60× | 1.16× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 258.7 | 61.65 | 58.04 | 107.17 | 130.94 | 169.45 | 1.08× | 0.78× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 220.5 | 72.35 | 70.96 | 111.77 | 160.23 | 181.66 | 0.92× | 0.67× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 361.2 | 44.19 | 39.73 | 86.00 | 112.43 | 162.15 | 1.50× | 1.09× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 151.3 | 105.46 | 66.22 | 451.76 | 610.14 | 738.81 | - | 0.45× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 338.3 | 47.20 | 41.68 | 73.74 | 199.41 | 416.85 | 2.24× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 410.9 | 38.85 | 34.82 | 82.69 | 104.43 | 128.99 | 2.72× | 1.21× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 187.6 | 85.08 | 77.37 | 144.69 | 175.62 | 242.62 | 1.24× | 0.55× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 192.9 | 82.80 | 73.20 | 144.97 | 214.03 | 274.77 | 1.27× | 0.57× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 290.0 | 55.01 | 50.41 | 100.98 | 121.09 | 149.68 | 1.92× | 0.86× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_coord` | 104.3 | 152.82 | 148.73 | 198.83 | 220.82 | 243.48 | - | 0.58× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_matched_coord` | 178.7 | 89.04 | 85.86 | 123.75 | 138.63 | 146.98 | 1.71× | - |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `redis_coord` | 145.3 | 108.47 | 96.90 | 171.02 | 197.69 | 263.10 | 1.39× | 0.81× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `qdrant_coord` | 155.4 | 102.07 | 93.77 | 165.92 | 228.34 | 245.45 | 1.49× | 0.87× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `milvus_coord` | 68.5 | 231.48 | 234.74 | 309.21 | 327.08 | 360.25 | 0.66× | 0.38× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `vespa_coord` | 118.0 | 134.73 | 139.81 | 200.94 | 222.44 | 228.55 | 1.13× | 0.66× |

---

## Full Results — Concurrency 1 (Single-Query Latency)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 113.5 | 8.77 | 8.96 | 11.04 | 11.59 | 13.52 | - | 0.70× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 161.0 | 6.16 | 5.80 | 7.64 | 9.55 | 33.40 | 1.42× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 146.0 | 6.78 | 6.69 | 8.54 | 10.34 | 14.47 | 1.29× | 0.91× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 42.4 | 23.56 | 10.69 | 50.80 | 52.56 | 53.19 | 0.37× | 0.26× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 98.3 | 10.13 | 9.22 | 14.98 | 27.82 | 29.76 | 0.87× | 0.61× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 90.5 | 11.00 | 10.43 | 14.22 | 19.01 | 20.55 | 0.80× | 0.56× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 134.9 | 7.37 | 6.77 | 10.12 | 15.04 | 38.96 | - | 0.69× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 196.8 | 5.04 | 4.92 | 5.95 | 7.76 | 11.68 | 1.46× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 168.6 | 5.88 | 5.56 | 8.01 | 10.18 | 12.23 | 1.25× | 0.86× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 20.5 | 48.70 | 48.39 | 51.48 | 54.01 | 56.27 | 0.15× | 0.10× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 104.8 | 9.51 | 8.87 | 13.05 | 15.60 | 20.31 | 0.78× | 0.53× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 94.5 | 10.54 | 9.98 | 15.14 | 17.66 | 19.11 | 0.70× | 0.48× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 130.7 | 7.61 | 7.32 | 10.69 | 12.25 | 13.41 | - | 0.72× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 182.2 | 5.45 | 5.25 | 6.99 | 8.66 | 13.52 | 1.39× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 179.3 | 5.54 | 5.31 | 7.19 | 9.47 | 11.98 | 1.37× | 0.98× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 123.1 | 8.10 | 7.57 | 10.75 | 13.34 | 48.40 | 0.94× | 0.68× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 96.0 | 10.39 | 9.89 | 14.01 | 17.23 | 19.50 | 0.73× | 0.53× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 92.3 | 10.80 | 10.25 | 15.01 | 17.28 | 18.33 | 0.71× | 0.51× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 157.2 | 6.33 | 6.02 | 8.79 | 10.25 | 14.68 | - | 0.77× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 205.1 | 4.84 | 4.53 | 5.50 | 10.84 | 35.19 | 1.30× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 163.3 | 6.09 | 5.28 | 10.67 | 14.98 | 16.41 | 1.04× | 0.80× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 135.5 | 7.36 | 6.98 | 9.77 | 13.27 | 15.04 | 0.86× | 0.66× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 108.3 | 9.21 | 8.47 | 13.46 | 18.78 | 32.39 | 0.69× | 0.53× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 94.9 | 10.50 | 9.72 | 14.12 | 16.90 | 71.10 | 0.60× | 0.46× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 171.1 | 5.81 | 5.70 | 7.86 | 9.98 | 10.75 | - | 0.83× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 205.0 | 4.85 | 4.68 | 6.08 | 6.80 | 7.14 | 1.20× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 86.4 | 11.54 | 10.75 | 14.65 | 16.59 | 75.64 | 0.51× | 0.42× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 45.8 | 21.82 | 8.05 | 48.74 | 51.59 | 73.43 | 0.27× | 0.22× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 108.0 | 9.24 | 8.85 | 13.24 | 15.65 | 16.25 | 0.63× | 0.53× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 85.9 | 11.61 | 11.21 | 15.67 | 17.59 | 19.27 | 0.50× | 0.42× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 191.1 | 5.20 | 5.02 | 7.52 | 8.87 | 10.40 | - | 0.77× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 249.1 | 3.98 | 3.79 | 5.04 | 6.91 | 8.50 | 1.30× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 99.8 | 9.98 | 9.59 | 13.41 | 15.25 | 15.53 | 0.52× | 0.40× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 21.4 | 46.70 | 46.72 | 49.45 | 51.89 | 52.84 | 0.11× | 0.09× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 100.8 | 9.90 | 9.23 | 13.24 | 17.16 | 27.91 | 0.53× | 0.40× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 91.2 | 10.93 | 10.33 | 14.90 | 18.05 | 19.00 | 0.48× | 0.37× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 118.5 | 8.40 | 8.19 | 11.06 | 13.81 | 17.70 | - | 0.83× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 143.3 | 6.94 | 6.80 | 8.42 | 10.55 | 12.17 | 1.21× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 138.2 | 7.20 | 6.77 | 11.48 | 13.22 | 14.03 | 1.17× | 0.96× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 106.1 | 9.40 | 8.30 | 13.44 | 16.36 | 73.58 | 0.90× | 0.74× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 84.4 | 11.82 | 9.40 | 26.29 | 32.19 | 89.06 | 0.71× | 0.59× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 101.7 | 9.81 | 9.34 | 13.15 | 15.49 | 16.82 | 0.86× | 0.71× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 138.9 | 7.17 | 6.78 | 10.39 | 12.76 | 13.99 | - | 0.78× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 177.1 | 5.61 | 5.42 | 6.29 | 7.92 | 26.03 | 1.27× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 178.4 | 5.58 | 5.09 | 7.92 | 9.91 | 10.54 | 1.28× | 1.01× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 125.3 | 7.96 | 7.32 | 10.27 | 12.66 | 66.00 | 0.90× | 0.71× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 109.2 | 9.13 | 8.57 | 12.62 | 15.78 | 27.35 | 0.79× | 0.62× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 109.0 | 9.15 | 8.37 | 13.40 | 16.92 | 17.17 | 0.78× | 0.62× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 99.5 | 10.01 | 9.45 | 14.15 | 16.84 | 34.31 | - | 0.83× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 120.6 | 8.26 | 8.02 | 9.29 | 10.59 | 25.51 | 1.21× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 130.9 | 7.62 | 6.99 | 10.46 | 15.46 | 65.47 | 1.32× | 1.09× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 86.8 | 11.50 | 10.71 | 14.74 | 18.55 | 97.09 | 0.87× | 0.72× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 86.1 | 11.59 | 11.05 | 16.05 | 19.92 | 30.93 | 0.87× | 0.71× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 91.3 | 10.93 | 10.62 | 14.15 | 16.37 | 17.79 | 0.92× | 0.76× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 118.5 | 8.40 | 7.69 | 12.03 | 12.75 | 13.42 | - | 0.84× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 140.9 | 7.06 | 6.91 | 8.06 | 8.67 | 24.64 | 1.19× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 138.4 | 7.21 | 6.26 | 10.70 | 13.31 | 76.52 | 1.17× | 0.98× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 104.0 | 9.59 | 9.09 | 13.41 | 15.41 | 19.07 | 0.88× | 0.74× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 89.5 | 11.15 | 9.83 | 15.61 | 35.88 | 60.97 | 0.76× | 0.64× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 94.5 | 10.55 | 10.12 | 13.99 | 15.03 | 15.45 | 0.80× | 0.67× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 81.8 | 12.20 | 11.51 | 19.09 | 24.29 | 24.75 | - | 0.83× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 98.3 | 10.13 | 9.72 | 13.97 | 20.04 | 24.23 | 1.20× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 110.0 | 9.07 | 8.43 | 14.66 | 19.35 | 23.82 | 1.34× | 1.12× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 69.0 | 14.45 | 12.63 | 26.52 | 38.21 | 79.63 | 0.84× | 0.70× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 55.9 | 17.84 | 16.55 | 27.17 | 39.48 | 55.45 | 0.68× | 0.57× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 83.6 | 11.94 | 10.96 | 17.52 | 22.23 | 67.89 | 1.02× | 0.85× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 100.4 | 9.94 | 9.60 | 14.16 | 15.74 | 17.48 | - | 0.79× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 127.6 | 7.81 | 7.37 | 10.04 | 12.54 | 18.68 | 1.27× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 123.0 | 8.11 | 7.35 | 12.01 | 14.94 | 15.57 | 1.23× | 0.96× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 71.5 | 13.94 | 12.68 | 20.24 | 62.30 | 63.22 | 0.71× | 0.56× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 58.0 | 17.19 | 15.24 | 28.06 | 48.89 | 66.76 | 0.58× | 0.45× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 87.5 | 11.40 | 10.95 | 16.36 | 19.81 | 22.01 | 0.87× | 0.69× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_coord` | 46.9 | 21.30 | 20.70 | 26.36 | 33.08 | 62.06 | - | 0.66× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `es_matched_coord` | 70.7 | 14.11 | 13.41 | 17.35 | 29.15 | 44.56 | 1.51× | - |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `redis_coord` | 38.9 | 25.68 | 24.99 | 32.27 | 35.92 | 86.15 | 0.83× | 0.55× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `qdrant_coord` | 34.6 | 28.89 | 27.88 | 36.46 | 43.44 | 69.14 | 0.74× | 0.49× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `milvus_coord` | 27.0 | 37.03 | 35.04 | 51.10 | 69.33 | 91.20 | 0.58× | 0.38× |
| 7. Heavy Hybrid 10s (k=1000, 10% filter, rescore=1000, size=20) | `vespa_coord` | 29.9 | 33.40 | 31.62 | 45.20 | 54.32 | 119.31 | 0.64× | 0.42× |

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
