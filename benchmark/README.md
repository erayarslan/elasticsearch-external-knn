# Dual-mode KNN benchmarks

We tested Elasticsearch 9.2.1 with native vector search and with Redis, Qdrant, Milvus, and Vespa. Each run used the same 250,000 vectors, 200 query vectors and six workloads. The two native configurations let you compare offloading with keeping six Elasticsearch CPUs or giving all twelve server CPUs to Elasticsearch.

**Run date** 2026-12-20 UTC · **Plugin revision** [`0e6382f`](https://github.com/erayarslan/elasticsearch-external-knn/commit/0e6382f129ba65621f1e941684ac5aeddc44a12f) · **Host** 16 vCPUs (AMD Ryzen 9 7945HX), 47 GiB RAM. Each configuration has one completed run on a shared host. CPU pinning separates the benchmark components, but other host activity can affect timings.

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

Vespa stopped during the initial feed when host disk usage exceeded its 95% limit. We reran only Vespa, using a temporary 5 GiB disk-backed ext4 filesystem on the same host, with a separate directory mounted at `/opt/vespa/var` for each node. The disk limit and WAL settings were unchanged. The different storage path can affect feed and live-write timings.

### Execution modes

- **Coordinator (`_coord`)** merges external results into a global top `k`. Native ES uses top-level `knn` for all six scenarios and adds a `query` for hybrid search.
- **Shard (`_shard`)** asks each of three aligned shards for up to `k` local hits. ES reduces up to `3 × k` candidates to ten results. Native ES uses `query.knn` in scenarios 1–3 and `query.bool.should[].knn` in scenarios 4–6.

The previous published native coordinator measurements used `query.knn` for scenarios 1–3. The query shape changed, so those three measurements are not directly comparable across runs. See [Global vs. per-shard top k](../docs/ARCHITECTURE.md#global-top-k-coordinator-vs-per-shard-local-top-k-shard).

---

## Key Production Takeaways

- **Unfiltered searches.** Redis had the highest throughput for pure KNN, High-K, both hybrid workloads and live traffic at all three concurrency levels in both modes. At concurrency 32, coordinator throughput reached 906.9 QPS for pure KNN and 822.2 QPS for hybrid search.
- **Selective filters.** At concurrency 32, Qdrant led coordinator mode with 744.5 QPS and a 64.69 ms p99. Native ES 12c led shard mode with 799.1 QPS. At concurrency 1, native ES 6c had the lowest median filtered latency in both modes (6.42 ms coordinator, 5.78 ms shard).
- **Live search.** At concurrency 32, Redis shard mode had the highest throughput (353.8 QPS) and the lowest p99 (145.09 ms). In coordinator mode, Vespa reached 277.5 QPS with a 203.16 ms p99, close to the 203.48 ms p99 for native ES 12c at 227.3 QPS.
- **Native baselines.** At concurrency 32, ES 12c had higher throughput than ES 6c on filtered and live search in both modes. Pure KNN showed the reverse in this run, with 245.0 versus 293.2 QPS in coordinator mode.

### Live traffic at concurrency 32

The writer targets **60 upserts/s**. The harness reports one achieved write rate per configuration over the entire live phase, including warmup, both modes and all concurrency levels. The QPS and p99 figures below cover only concurrency 32.

| Configuration | Writes/s | Coordinator QPS | Coordinator p99 (ms) | Shard QPS | Shard p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| ES 6c | 60.20 | 174.6 | 248.88 | 186.4 | 274.87 |
| ES 12c | 59.97 | 227.3 | 203.48 | 207.0 | 244.74 |
| Redis | 59.99 | 344.8 | 175.13 | 353.8 | 145.09 |
| Qdrant | 57.75 | 225.2 | 336.39 | 142.7 | 422.41 |
| Milvus | 58.65 | 159.5 | 353.14 | 129.9 | 463.95 |
| Vespa | 58.87 | 277.5 | 203.16 | 209.6 | 240.80 |

---

## Indexing time and footprint

| Tier | Index or feed time | ES index size | Backend memory across three nodes |
|---|---:|---:|---|
| Native ES 6c | 85.24 s | 765.4 MiB | — |
| Native ES 12c | 84.85 s | 765.9 MiB | — |
| ES with `external_knn` (mean) | 10.71 s | 20.2 MiB | — |
| Redis | 27.75 s | — | 1,951.1 MiB used / 1,906.4 MiB RSS |
| Qdrant | 144.18 s | — | 416.2 MiB allocated / 599.1 MiB resident |
| Milvus | 98.95 s | — | 95.5 MiB Go allocations / 1,889.6 MiB RSS |
| Vespa | 148.96 s feed + 73.46 s deploy | — | 495.8 MiB used / 1,450.7 MiB Proton allocation |

The Elasticsearch index without vectors used **97.4% less disk** than native ES 6c. ES bulk indexing was **8.0×** as fast as native ES 6c and **7.9×** as fast as ES 12c. The `external_knn` row averages the four ES runs and excludes the separate backend feed time and storage.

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

All 12 engine and mode combinations passed the 1% filter check. The benchmark completed 101,274 measured searches with no degradation headers, failed shards, timeouts or live-write errors.

The following tables compare QPS with each native ES baseline **in the same scenario, mode and concurrency**. Ratios use the values in the JSON report before rounding for display.

---

## Full Results — Concurrency 32 (High-Load Production)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 293.2 | 107.75 | 107.06 | 146.59 | 167.52 | 178.31 | - | 1.20× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 245.0 | 129.26 | 127.78 | 168.26 | 188.72 | 198.46 | 0.84× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 906.9 | 34.41 | 32.59 | 55.84 | 65.34 | 77.40 | 3.09× | 3.70× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 419.2 | 73.34 | 69.51 | 123.70 | 143.80 | 159.23 | 1.43× | 1.71× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 362.9 | 87.36 | 77.85 | 163.25 | 192.38 | 217.39 | 1.24× | 1.48× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 517.6 | 60.06 | 56.84 | 99.36 | 108.01 | 127.68 | 1.77× | 2.11× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 321.7 | 98.19 | 97.30 | 121.40 | 134.88 | 177.06 | - | 1.15× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 279.3 | 113.70 | 112.00 | 153.01 | 183.02 | 205.88 | 0.87× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 879.2 | 35.64 | 33.93 | 50.45 | 54.62 | 75.29 | 2.73× | 3.15× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 300.1 | 103.71 | 95.72 | 158.82 | 182.51 | 213.70 | 0.93× | 1.07× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 276.6 | 114.23 | 108.32 | 166.05 | 196.32 | 205.20 | 0.86× | 0.99× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 278.2 | 113.95 | 111.75 | 161.43 | 196.16 | 224.52 | 0.86× | 1.00× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 307.7 | 102.89 | 99.66 | 144.59 | 161.52 | 212.11 | - | 1.10× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 279.8 | 113.37 | 110.92 | 154.66 | 175.60 | 195.80 | 0.91× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 966.3 | 32.58 | 31.39 | 52.23 | 64.08 | 69.42 | 3.14× | 3.45× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 575.3 | 54.73 | 52.84 | 76.98 | 86.33 | 96.86 | 1.87× | 2.06× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 422.8 | 73.63 | 69.31 | 112.27 | 168.21 | 190.50 | 1.37× | 1.51× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 543.4 | 57.74 | 55.81 | 91.77 | 107.62 | 113.36 | 1.77× | 1.94× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 318.4 | 99.41 | 98.56 | 134.11 | 160.17 | 189.09 | - | 1.19× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 267.5 | 118.33 | 115.06 | 161.01 | 186.95 | 205.79 | 0.84× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 721.8 | 43.74 | 43.88 | 60.30 | 65.32 | 69.98 | 2.27× | 2.70× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 390.3 | 81.04 | 78.99 | 117.03 | 133.65 | 153.00 | 1.23× | 1.46× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 305.4 | 103.82 | 99.97 | 151.21 | 172.67 | 189.76 | 0.96× | 1.14× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 292.8 | 108.05 | 104.72 | 154.72 | 187.35 | 208.71 | 0.92× | 1.09× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 468.3 | 67.43 | 61.79 | 111.33 | 128.19 | 138.02 | - | 0.72× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 652.0 | 48.35 | 46.46 | 75.82 | 90.86 | 97.12 | 1.39× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 331.4 | 93.45 | 95.08 | 114.16 | 129.38 | 134.82 | 0.71× | 0.51× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 744.5 | 40.00 | 38.50 | 56.22 | 64.69 | 73.47 | 1.59× | 1.14× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 474.7 | 66.66 | 65.75 | 99.62 | 129.77 | 146.94 | 1.01× | 0.73× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 475.8 | 66.11 | 60.18 | 117.28 | 143.44 | 162.96 | 1.02× | 0.73× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 655.5 | 48.21 | 46.14 | 80.92 | 92.24 | 105.38 | - | 0.82× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 799.1 | 39.25 | 37.45 | 59.16 | 69.27 | 99.03 | 1.22× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 313.6 | 101.72 | 92.01 | 155.14 | 183.57 | 224.94 | 0.48× | 0.39× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 451.0 | 68.40 | 66.47 | 101.00 | 121.05 | 134.39 | 0.69× | 0.56× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 290.8 | 109.59 | 99.84 | 173.27 | 209.74 | 251.27 | 0.44× | 0.36× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 230.7 | 136.76 | 127.44 | 197.13 | 257.81 | 294.79 | 0.35× | 0.29× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 265.0 | 120.18 | 116.88 | 167.07 | 187.28 | 207.75 | - | 0.93× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 284.9 | 110.64 | 109.20 | 151.71 | 168.41 | 184.51 | 1.07× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 822.2 | 38.46 | 36.83 | 58.07 | 70.81 | 86.21 | 3.10× | 2.89× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 476.8 | 66.42 | 64.69 | 98.26 | 112.88 | 117.88 | 1.80× | 1.67× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 446.1 | 70.45 | 66.11 | 132.52 | 143.42 | 150.93 | 1.68× | 1.57× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 567.5 | 55.37 | 53.84 | 84.94 | 93.39 | 101.06 | 2.14× | 1.99× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 297.2 | 106.66 | 105.84 | 133.89 | 163.35 | 200.28 | - | 0.96× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 308.2 | 103.20 | 102.66 | 142.68 | 168.34 | 204.18 | 1.04× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 727.9 | 43.46 | 43.13 | 54.99 | 62.46 | 86.80 | 2.45× | 2.36× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 346.8 | 90.92 | 89.12 | 121.35 | 146.37 | 179.72 | 1.17× | 1.12× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 343.5 | 91.68 | 86.29 | 138.65 | 180.49 | 203.82 | 1.16× | 1.11× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 284.4 | 111.99 | 108.20 | 165.22 | 191.22 | 225.47 | 0.96× | 0.92× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 206.6 | 153.40 | 146.61 | 207.77 | 234.59 | 253.07 | - | 0.82× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 252.5 | 125.30 | 124.62 | 158.98 | 183.95 | 223.85 | 1.22× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 582.4 | 54.23 | 54.43 | 73.32 | 80.06 | 89.89 | 2.82× | 2.31× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 395.4 | 80.18 | 79.65 | 118.29 | 128.59 | 140.98 | 1.91× | 1.57× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 347.4 | 90.55 | 87.97 | 145.57 | 161.15 | 168.02 | 1.68× | 1.38× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 432.2 | 73.30 | 73.03 | 111.85 | 148.65 | 165.32 | 2.09× | 1.71× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 224.8 | 140.73 | 134.91 | 197.24 | 241.67 | 273.10 | - | 0.74× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 305.0 | 103.84 | 104.30 | 139.99 | 165.87 | 194.92 | 1.36× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 493.3 | 63.60 | 60.20 | 113.83 | 128.42 | 151.02 | 2.19× | 1.62× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 333.0 | 94.99 | 88.98 | 143.57 | 163.26 | 204.70 | 1.48× | 1.09× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 127.0 | 250.62 | 225.76 | 429.64 | 565.12 | 595.88 | 0.56× | 0.42× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 248.5 | 126.61 | 119.39 | 200.60 | 219.25 | 262.43 | 1.11× | 0.81× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 174.6 | 182.40 | 179.53 | 226.29 | 248.88 | 283.55 | - | 0.77× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 227.3 | 139.90 | 139.31 | 178.52 | 203.48 | 262.42 | 1.30× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 344.8 | 92.41 | 83.34 | 159.92 | 175.13 | 217.41 | 1.97× | 1.52× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 225.2 | 141.52 | 135.05 | 238.54 | 336.39 | 369.29 | 1.29× | 0.99× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 159.5 | 200.23 | 201.46 | 313.56 | 353.14 | 360.79 | 0.91× | 0.70× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 277.5 | 114.75 | 109.55 | 182.45 | 203.16 | 225.69 | 1.59× | 1.22× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 186.4 | 170.24 | 167.41 | 225.65 | 274.87 | 299.83 | - | 0.90× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 207.0 | 153.88 | 148.35 | 218.88 | 244.74 | 345.92 | 1.11× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 353.8 | 90.27 | 88.35 | 123.26 | 145.09 | 191.75 | 1.90× | 1.71× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 142.7 | 222.01 | 211.43 | 332.40 | 422.41 | 582.72 | 0.77× | 0.69× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 129.9 | 245.31 | 233.17 | 376.83 | 463.95 | 495.87 | 0.70× | 0.63× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 209.6 | 152.11 | 149.20 | 211.15 | 240.80 | 317.47 | 1.12× | 1.01× |

---

## Full Results — Concurrency 16 (Moderate Production Load)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 234.2 | 67.95 | 66.81 | 102.39 | 127.48 | 153.90 | - | 0.88× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 267.3 | 59.24 | 55.97 | 92.65 | 113.54 | 129.72 | 1.14× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 797.1 | 19.85 | 18.55 | 32.08 | 36.43 | 51.83 | 3.40× | 2.98× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 346.0 | 44.88 | 42.26 | 66.70 | 101.35 | 126.97 | 1.48× | 1.29× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 291.3 | 54.61 | 50.23 | 102.82 | 128.19 | 144.22 | 1.24× | 1.09× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 404.1 | 39.22 | 35.86 | 62.83 | 91.47 | 175.44 | 1.73× | 1.51× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 284.1 | 56.06 | 55.80 | 84.73 | 94.73 | 114.60 | - | 1.32× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 214.9 | 74.14 | 73.74 | 106.94 | 119.50 | 141.40 | 0.76× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 573.9 | 27.56 | 21.66 | 84.59 | 134.56 | 145.24 | 2.02× | 2.67× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 270.2 | 57.94 | 56.74 | 82.55 | 97.80 | 101.67 | 0.95× | 1.26× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 272.6 | 58.46 | 55.75 | 89.04 | 102.56 | 125.26 | 0.96× | 1.27× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 233.3 | 67.89 | 65.91 | 99.61 | 127.08 | 139.40 | 0.82× | 1.09× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 304.9 | 52.00 | 50.76 | 73.36 | 80.71 | 90.42 | - | 1.22× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 250.0 | 63.66 | 62.31 | 93.24 | 106.58 | 119.41 | 0.82× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 820.9 | 19.23 | 18.92 | 29.66 | 33.92 | 37.57 | 2.69× | 3.28× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 528.6 | 29.96 | 29.38 | 40.86 | 48.88 | 55.04 | 1.73× | 2.11× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 352.0 | 44.95 | 41.51 | 80.40 | 95.63 | 112.86 | 1.15× | 1.41× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 453.3 | 34.85 | 32.39 | 56.84 | 68.04 | 75.45 | 1.49× | 1.81× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 290.6 | 54.57 | 50.43 | 86.74 | 119.26 | 139.07 | - | 1.10× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 263.6 | 60.21 | 59.42 | 88.93 | 108.39 | 125.83 | 0.91× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 802.1 | 19.76 | 18.95 | 28.87 | 34.81 | 39.76 | 2.76× | 3.04× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 363.5 | 43.70 | 42.44 | 63.20 | 69.74 | 78.25 | 1.25× | 1.38× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 279.4 | 57.10 | 52.23 | 96.60 | 128.88 | 156.38 | 0.96× | 1.06× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 233.1 | 68.24 | 59.77 | 148.12 | 176.34 | 197.65 | 0.80× | 0.88× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 485.4 | 32.72 | 30.19 | 55.55 | 63.72 | 71.36 | - | 0.94× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 515.9 | 30.65 | 28.29 | 54.65 | 69.94 | 77.89 | 1.06× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 349.3 | 45.25 | 44.91 | 58.25 | 67.34 | 82.43 | 0.72× | 0.68× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 520.0 | 29.87 | 24.62 | 88.94 | 99.67 | 115.49 | 1.07× | 1.01× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 394.9 | 40.28 | 35.83 | 68.51 | 80.11 | 89.14 | 0.81× | 0.77× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 428.3 | 37.12 | 34.42 | 60.09 | 74.93 | 93.75 | 0.88× | 0.83× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 538.6 | 29.53 | 26.67 | 52.00 | 62.83 | 81.46 | - | 0.94× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 571.5 | 27.81 | 24.76 | 53.19 | 76.43 | 92.93 | 1.06× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 275.7 | 57.77 | 52.12 | 96.36 | 160.18 | 177.75 | 0.51× | 0.48× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 434.1 | 35.70 | 34.67 | 53.02 | 59.96 | 64.58 | 0.81× | 0.76× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 253.6 | 62.80 | 56.56 | 110.37 | 134.37 | 153.86 | 0.47× | 0.44× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 242.0 | 65.76 | 64.47 | 97.36 | 112.89 | 121.66 | 0.45× | 0.42× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 235.6 | 67.58 | 65.18 | 99.06 | 115.04 | 144.28 | - | 0.99× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 238.5 | 66.61 | 65.65 | 91.67 | 109.29 | 140.60 | 1.01× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 602.7 | 26.37 | 22.61 | 42.09 | 115.75 | 124.94 | 2.56× | 2.53× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 409.3 | 37.51 | 35.80 | 56.08 | 108.60 | 118.91 | 1.74× | 1.72× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 363.8 | 43.53 | 40.58 | 68.95 | 109.13 | 130.21 | 1.54× | 1.53× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 435.1 | 36.38 | 34.81 | 58.22 | 66.73 | 83.34 | 1.85× | 1.82× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 270.0 | 58.69 | 57.54 | 84.16 | 94.93 | 119.10 | - | 1.02× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 265.3 | 60.04 | 59.03 | 86.35 | 95.18 | 108.45 | 0.98× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 663.2 | 23.88 | 22.74 | 33.97 | 42.53 | 52.07 | 2.46× | 2.50× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 312.9 | 50.66 | 46.30 | 106.11 | 125.01 | 138.92 | 1.16× | 1.18× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 337.9 | 47.15 | 42.94 | 72.06 | 108.00 | 117.41 | 1.25× | 1.27× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 287.9 | 55.20 | 53.01 | 83.65 | 93.54 | 109.05 | 1.07× | 1.09× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 197.4 | 80.66 | 80.46 | 111.35 | 120.00 | 132.75 | - | 0.82× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 240.6 | 66.20 | 66.03 | 88.83 | 100.20 | 115.74 | 1.22× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 465.6 | 34.11 | 30.53 | 58.15 | 93.16 | 109.19 | 2.36× | 1.93× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 301.8 | 52.61 | 48.77 | 103.04 | 120.13 | 133.22 | 1.53× | 1.25× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 277.4 | 57.28 | 54.04 | 97.84 | 113.72 | 121.19 | 1.41× | 1.15× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 360.7 | 43.85 | 41.55 | 68.08 | 76.94 | 89.27 | 1.83× | 1.50× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 222.9 | 71.33 | 70.26 | 97.83 | 115.35 | 127.21 | - | 0.87× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 257.4 | 61.73 | 60.33 | 87.20 | 97.86 | 101.59 | 1.15× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 459.7 | 34.63 | 31.78 | 47.79 | 108.94 | 128.47 | 2.06× | 1.79× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 276.1 | 57.70 | 55.08 | 83.50 | 97.09 | 109.56 | 1.24× | 1.07× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 229.2 | 69.36 | 61.63 | 123.50 | 155.34 | 239.09 | 1.03× | 0.89× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 238.8 | 66.64 | 64.31 | 103.30 | 126.40 | 172.28 | 1.07× | 0.93× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 160.0 | 99.66 | 96.45 | 143.06 | 162.59 | 201.64 | - | 0.75× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 212.3 | 75.16 | 75.03 | 105.45 | 118.50 | 138.30 | 1.33× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 399.1 | 40.01 | 36.61 | 79.22 | 105.93 | 132.22 | 2.49× | 1.88× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 240.6 | 66.31 | 60.99 | 116.31 | 171.33 | 227.99 | 1.50× | 1.13× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 223.2 | 71.42 | 69.02 | 125.68 | 148.37 | 191.53 | 1.40× | 1.05× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 261.7 | 61.02 | 55.78 | 112.86 | 149.64 | 170.44 | 1.64× | 1.23× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 177.2 | 90.13 | 88.22 | 129.95 | 168.97 | 194.60 | - | 0.79× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 223.4 | 71.37 | 68.61 | 108.33 | 134.69 | 214.33 | 1.26× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 351.5 | 45.33 | 39.11 | 97.75 | 120.73 | 137.68 | 1.98× | 1.57× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 202.9 | 78.62 | 72.24 | 133.04 | 155.33 | 182.86 | 1.14× | 0.91× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 147.7 | 108.00 | 98.39 | 193.01 | 234.71 | 271.84 | 0.83× | 0.66× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 198.1 | 80.48 | 75.35 | 133.15 | 158.50 | 177.27 | 1.12× | 0.89× |

---

## Full Results — Concurrency 1 (Single-Query Latency)

| Scenario | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | vs ES (6c) | vs ES (12c) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Pure KNN (k=10, ef=100) | `es_coord` | 90.7 | 10.98 | 9.93 | 20.00 | 27.49 | 28.81 | - | 0.89× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_coord` | 102.3 | 9.70 | 8.30 | 19.05 | 25.91 | 32.83 | 1.13× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_coord` | 132.6 | 7.46 | 5.82 | 10.94 | 16.66 | 134.43 | 1.46× | 1.30× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_coord` | 39.3 | 25.41 | 13.61 | 54.41 | 57.88 | 62.67 | 0.43× | 0.38× |
| 1. Pure KNN (k=10, ef=100) | `milvus_coord` | 35.9 | 27.78 | 14.48 | 58.88 | 140.32 | 392.55 | 0.40× | 0.35× |
| 1. Pure KNN (k=10, ef=100) | `vespa_coord` | 76.5 | 13.02 | 11.80 | 21.03 | 29.25 | 33.38 | 0.84× | 0.75× |
| 1. Pure KNN (k=10, ef=100) | `es_shard` | 97.6 | 10.20 | 9.32 | 18.06 | 26.44 | 50.12 | - | 0.86× |
| 1. Pure KNN (k=10, ef=100) | `es_matched_shard` | 113.4 | 8.75 | 7.62 | 15.49 | 22.15 | 22.91 | 1.16× | - |
| 1. Pure KNN (k=10, ef=100) | `redis_shard` | 167.7 | 5.88 | 5.35 | 9.15 | 13.13 | 14.99 | 1.72× | 1.48× |
| 1. Pure KNN (k=10, ef=100) | `qdrant_shard` | 19.2 | 52.03 | 50.90 | 58.37 | 60.22 | 61.23 | 0.20× | 0.17× |
| 1. Pure KNN (k=10, ef=100) | `milvus_shard` | 82.1 | 12.12 | 10.82 | 22.47 | 27.09 | 29.28 | 0.84× | 0.72× |
| 1. Pure KNN (k=10, ef=100) | `vespa_shard` | 73.6 | 13.53 | 12.16 | 24.79 | 30.61 | 34.07 | 0.75× | 0.65× |
| 2. High-K KNN (k=100, ef=100) | `es_coord` | 107.4 | 9.26 | 8.43 | 15.39 | 23.08 | 27.16 | - | 0.98× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_coord` | 109.2 | 9.10 | 8.10 | 15.69 | 21.14 | 27.89 | 1.02× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_coord` | 156.1 | 6.36 | 5.69 | 10.34 | 14.65 | 16.07 | 1.45× | 1.43× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_coord` | 98.5 | 10.12 | 8.90 | 18.62 | 21.99 | 54.03 | 0.92× | 0.90× |
| 2. High-K KNN (k=100, ef=100) | `milvus_coord` | 87.2 | 11.43 | 9.94 | 19.48 | 31.06 | 42.93 | 0.81× | 0.80× |
| 2. High-K KNN (k=100, ef=100) | `vespa_coord` | 78.0 | 12.79 | 11.29 | 22.54 | 26.69 | 83.43 | 0.73× | 0.71× |
| 2. High-K KNN (k=100, ef=100) | `es_shard` | 126.7 | 7.85 | 6.87 | 13.99 | 18.21 | 29.98 | - | 1.06× |
| 2. High-K KNN (k=100, ef=100) | `es_matched_shard` | 119.9 | 8.29 | 7.29 | 13.36 | 17.44 | 18.25 | 0.95× | - |
| 2. High-K KNN (k=100, ef=100) | `redis_shard` | 171.6 | 5.79 | 5.08 | 9.63 | 11.30 | 12.76 | 1.35× | 1.43× |
| 2. High-K KNN (k=100, ef=100) | `qdrant_shard` | 106.3 | 9.37 | 8.39 | 15.57 | 20.21 | 48.44 | 0.84× | 0.89× |
| 2. High-K KNN (k=100, ef=100) | `milvus_shard` | 86.9 | 11.47 | 9.57 | 20.89 | 28.48 | 85.08 | 0.69× | 0.73× |
| 2. High-K KNN (k=100, ef=100) | `vespa_shard` | 81.6 | 12.22 | 10.71 | 23.42 | 31.02 | 39.55 | 0.64× | 0.68× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_coord` | 133.3 | 7.46 | 6.42 | 14.65 | 21.90 | 24.79 | - | 1.25× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_coord` | 106.9 | 9.31 | 8.29 | 16.64 | 23.64 | 29.05 | 0.80× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_coord` | 87.7 | 11.37 | 10.99 | 16.15 | 19.62 | 21.23 | 0.66× | 0.82× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_coord` | 44.6 | 22.40 | 9.89 | 51.05 | 53.76 | 60.74 | 0.33× | 0.42× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_coord` | 89.7 | 11.12 | 9.79 | 19.87 | 24.16 | 28.17 | 0.67× | 0.84× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_coord` | 66.2 | 15.06 | 13.70 | 29.54 | 35.58 | 41.66 | 0.50× | 0.62× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_shard` | 153.9 | 6.46 | 5.78 | 12.03 | 18.14 | 19.87 | - | 1.05× |
| 3. Filtered 1% (cat+stock+price, k=10) | `es_matched_shard` | 147.3 | 6.75 | 6.00 | 11.23 | 15.73 | 20.68 | 0.96× | - |
| 3. Filtered 1% (cat+stock+price, k=10) | `redis_shard` | 91.7 | 10.89 | 10.49 | 15.31 | 19.15 | 21.23 | 0.60× | 0.62× |
| 3. Filtered 1% (cat+stock+price, k=10) | `qdrant_shard` | 20.4 | 49.08 | 48.35 | 54.38 | 59.42 | 77.43 | 0.13× | 0.14× |
| 3. Filtered 1% (cat+stock+price, k=10) | `milvus_shard` | 94.5 | 10.55 | 9.07 | 20.01 | 34.01 | 37.62 | 0.61× | 0.64× |
| 3. Filtered 1% (cat+stock+price, k=10) | `vespa_shard` | 75.3 | 13.24 | 11.95 | 21.91 | 30.46 | 41.12 | 0.49× | 0.51× |
| 4. Hybrid (BM25+KNN, k=100) | `es_coord` | 80.0 | 12.46 | 11.29 | 20.94 | 29.68 | 38.01 | - | 0.89× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_coord` | 89.5 | 11.12 | 9.57 | 19.22 | 29.53 | 44.63 | 1.12× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_coord` | 114.9 | 8.67 | 7.29 | 14.18 | 18.74 | 91.75 | 1.44× | 1.28× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_coord` | 88.5 | 11.26 | 10.06 | 17.19 | 22.24 | 50.90 | 1.11× | 0.99× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_coord` | 81.3 | 12.27 | 10.26 | 21.19 | 28.68 | 43.22 | 1.02× | 0.91× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_coord` | 76.5 | 13.03 | 11.32 | 20.91 | 27.10 | 83.22 | 0.96× | 0.85× |
| 4. Hybrid (BM25+KNN, k=100) | `es_shard` | 101.0 | 9.85 | 8.86 | 16.46 | 21.57 | 27.00 | - | 0.91× |
| 4. Hybrid (BM25+KNN, k=100) | `es_matched_shard` | 111.1 | 8.96 | 7.92 | 16.66 | 20.94 | 37.60 | 1.10× | - |
| 4. Hybrid (BM25+KNN, k=100) | `redis_shard` | 132.1 | 7.55 | 6.58 | 14.03 | 18.06 | 23.27 | 1.31× | 1.19× |
| 4. Hybrid (BM25+KNN, k=100) | `qdrant_shard` | 107.2 | 9.30 | 8.82 | 12.98 | 14.36 | 22.04 | 1.06× | 0.96× |
| 4. Hybrid (BM25+KNN, k=100) | `milvus_shard` | 105.7 | 9.44 | 8.75 | 13.45 | 18.24 | 36.11 | 1.05× | 0.95× |
| 4. Hybrid (BM25+KNN, k=100) | `vespa_shard` | 80.8 | 12.34 | 10.77 | 20.05 | 31.86 | 103.51 | 0.80× | 0.73× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_coord` | 79.6 | 12.51 | 11.37 | 21.70 | 27.06 | 29.35 | - | 1.07× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_coord` | 74.5 | 13.38 | 11.48 | 23.42 | 28.92 | 44.27 | 0.94× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_coord` | 122.6 | 8.13 | 7.53 | 11.26 | 13.47 | 60.04 | 1.54× | 1.65× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_coord` | 79.7 | 12.51 | 11.57 | 18.60 | 22.34 | 22.55 | 1.00× | 1.07× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_coord` | 85.4 | 11.67 | 11.31 | 16.44 | 18.86 | 20.04 | 1.07× | 1.15× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_coord` | 60.5 | 16.50 | 13.91 | 29.78 | 37.07 | 123.45 | 0.76× | 0.81× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_shard` | 96.6 | 10.30 | 8.97 | 18.06 | 25.84 | 30.50 | - | 1.00× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `es_matched_shard` | 96.5 | 10.31 | 9.19 | 17.63 | 23.71 | 28.46 | 1.00× | - |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `redis_shard` | 137.8 | 7.23 | 6.71 | 9.90 | 12.98 | 14.71 | 1.43× | 1.43× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `qdrant_shard` | 89.5 | 11.14 | 9.93 | 19.28 | 21.92 | 25.66 | 0.93× | 0.93× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `milvus_shard` | 86.7 | 11.49 | 10.34 | 15.96 | 29.22 | 40.42 | 0.90× | 0.90× |
| 5. Hybrid Full (BM25+KNN+Aggs+Rescore, k=100) | `vespa_shard` | 72.7 | 13.72 | 12.48 | 23.16 | 36.25 | 37.68 | 0.75× | 0.75× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_coord` | 59.0 | 16.90 | 14.99 | 30.61 | 36.74 | 38.47 | - | 0.90× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_coord` | 65.5 | 15.21 | 13.46 | 27.31 | 31.98 | 40.27 | 1.11× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_coord` | 117.4 | 8.50 | 7.82 | 13.57 | 16.84 | 23.37 | 1.99× | 1.79× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_coord` | 71.6 | 13.93 | 12.98 | 22.40 | 27.93 | 30.47 | 1.21× | 1.09× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_coord` | 53.3 | 18.70 | 16.00 | 37.09 | 78.16 | 81.62 | 0.90× | 0.81× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_coord` | 60.6 | 16.45 | 13.90 | 28.97 | 39.51 | 47.85 | 1.03× | 0.93× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_shard` | 69.9 | 14.26 | 12.46 | 26.35 | 33.05 | 46.72 | - | 0.82× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `es_matched_shard` | 85.5 | 11.64 | 9.99 | 20.36 | 26.76 | 30.35 | 1.22× | - |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `redis_shard` | 117.3 | 8.50 | 6.57 | 12.75 | 63.76 | 96.89 | 1.68× | 1.37× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `qdrant_shard` | 84.4 | 11.80 | 11.22 | 16.40 | 18.32 | 18.33 | 1.21× | 0.99× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `milvus_shard` | 57.6 | 17.31 | 14.99 | 31.19 | 75.86 | 87.66 | 0.82× | 0.67× |
| 6. Live Traffic (Hybrid Full + target 60 writes/s) | `vespa_shard` | 64.1 | 15.57 | 13.01 | 27.97 | 51.16 | 87.68 | 0.92× | 0.75× |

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
