# elasticsearch-external-knn

**Elasticsearch 9.2.1 Search Plugin** that offloads HNSW approximate nearest-neighbor (ANN) vector search to external vector backends through a **pluggable, zero-third-party-dependency driver architecture**.

## Highlights

- **Multi-Provider Registry:** Run Redis, Qdrant, Milvus, and Vespa side-by-side—even in the same `bool.should` query—with dynamic `PUT /_cluster/settings` hot-reload and live keystore updates.
- **Dual Execution Modes:** Choose **`coordinator`** (async global top-`k` with optional shard partitioning) or **`shard`** (1-hop per-shard local top-`k`, up to `N × k` candidates across `N` shards).
- **Shard-Local `external_rescore` (gRPC):** Offload per-shard cosine/custom rescoring (`window_size` per shard) to a remote Go/Java gRPC service with two-stage async `TransportInterceptor` handoff (0 ES `search` threads blocked on multi-shard searches) and zero-heap `long` `doc_values` ID extraction — see [docs/EXTERNAL_RESCORE.md](docs/EXTERNAL_RESCORE.md).
- **Zero Third-Party Dependencies:** Seven isolated Gradle modules assembled into one verified ZIP (`external-knn-9.2.1.zip`) with least-privilege `outbound_network` entitlement only.
- **Native Lucene ID lookup** supports indexed `long` (BKD `PointValues`), indexed `keyword` (`TermsEnum.seekExact`), and native `_id` (`TermsEnum.seekExact` with `Uid.encodeId`) directly with zero extra heap cache. Queries use fresh backend scores and support Block-Max WAND, `bool`, `aggs`, `rescore`, and `sort`.
- **Graceful degradation** lets other clauses return results during a backend outage. To fail the entire search on a shard outage, combine `"fallback_on_error": false` with [`?allow_partial_search_results=false`](docs/CONFIGURATION.md#requiring-a-complete-search).

---

## Supported Drivers

| Driver | `type` | Transport & Auth | Coordinator Topologies | Exact ES Score Parity | Guide |
|---|---|---|---|---|---|
| **Redis / RediSearch** | `redis` | Custom NIO `Selector` RESP2 TCP + ACL | Static scatter-gather, Sentinel auto-discovery, Cluster (`CLUSTER SLOTS` + Redis 8+ auto-detect) | Built-in (`cosine`, `l2`, `ip`, `dot_product`) | [docs/REDIS.md](docs/REDIS.md) |
| **Qdrant** | `qdrant` | JDK HTTP/2 (`POST /points/query`) + API key/TLS | Native Raft cluster (`scatter_gather: false`) or 2-hop standalone fanout (`scatter_gather: true`) | Built-in (`Cosine`, `Euclid`, `Dot`) | [docs/QDRANT.md](docs/QDRANT.md) |
| **Milvus** | `milvus` | JDK HTTP/2 (`POST /v2/vectordb/entities/search`) + Bearer/TLS | Native cluster / Zilliz (`scatter_gather: false`) or 2-hop standalone fanout (`scatter_gather: true`) | Built-in (`COSINE`, `L2`, `IP`) | [docs/MILVUS.md](docs/MILVUS.md) |
| **Self-Hosted Vespa** | `vespa` | JDK HTTP/2 (`POST /search/`) + Bearer/API key/TLS | Stateless container round-robin + failover (Phase-1 zero-fill, `hex` tensors) | `rank-profile` + `score_mode` | [docs/VESPA.md](docs/VESPA.md) |

---

## Execution Modes (`coordinator` vs. `shard`)

| Mode | KNN Scope | Vector Candidates (`N` ES Shards) | Native ES Equivalent | Hops |
|---|---|---|---|---|
| **`coordinator`** *(default)* | **Global top-`k`** | Up to `k` global candidates, checked on every shard by default | Top-level `"knn"` section | Async coordinator -> ES shards |
| **`shard`** *(1-hop)* | **Per-shard local top-`k`** | Up to **`N × k`** total (reduced to `size`) | Query-DSL `"knn"` inside `bool.should` | 1 targeted RPC per ES shard |

To reduce each shard's work to about `k / N` candidates, [enable partitioning](docs/QUERY_REFERENCE.md#optional-coordinator-partitioning) with `index.external_knn.routing_id_field` and `target_index`. Only enable it when every document uses the decimal ID field value as `_id` and default routing.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for request flow diagrams, the [Global vs. Per-Shard Local Top-`k`](docs/ARCHITECTURE.md#global-top-k-coordinator-vs-per-shard-local-top-k-shard) matrix, Murmur3 partitioning fallbacks, and the driver SPI.

---

## Quick Start

**Requirements:** Elasticsearch `9.2.1`, JDK `21+`, and an indexed `long`, `keyword`, or native `_id` document ID field (`ext_id` by default; no `dense_vector` field needed in ES).

```bash
# 1. Build and verify zero third-party dependencies
./gradlew bundlePlugin verifyPluginBundle

# 2. Install on every Elasticsearch node and restart
bin/elasticsearch-plugin install file:///path/to/build/distributions/external-knn-9.2.1.zip
```

**Configure a provider** in `elasticsearch.yml` (or dynamically via `PUT /_cluster/settings` — see [docs/CONFIGURATION.md](docs/CONFIGURATION.md)):

```yaml
external_knn.providers.qdrant_prod.type: qdrant
external_knn.providers.qdrant_prod.endpoints: ["https://qdrant-01:6333", "https://qdrant-02:6333", "https://qdrant-03:6333"]
external_knn.providers.qdrant_prod.timeout: 60ms
```

**Run a hybrid search** (see [docs/QUERY_REFERENCE.md](docs/QUERY_REFERENCE.md) for all parameters and multi-driver queries):

```json
GET /catalog/_search
{
  "size": 10,
  "query": {
    "bool": {
      "should": [
        { "match": { "title": "wireless headphones" } },
        {
          "external_knn": {
            "provider": "qdrant_prod",
            "index": "products",
            "field": "embedding",
            "vector": [0.1, 0.2, 0.3],
            "k": 100,
            "metric": "cosine"
          }
        }
      ]
    }
  }
}
```

---

## Benchmarks (Sequential Isolated 5-Engine Production Suite)

We ran six CPU-pinned configurations one at a time on **250,000 × 768d FLOAT32** vectors with three shards, `M=16` and `ef=100`. Native ES (6c and 12c), Redis, Qdrant, and Milvus achieved **100.00% Recall@10** on 50 unseen queries in both modes, while Vespa achieved **99.20% Recall@10**. The largest reported absolute score difference on overlapping hits was `1.04e-07`.

![Production Search Throughput Comparison — Coordinator vs. Shard Mode](benchmark/charts/throughput-comparison.svg)

<details>
<summary>Latency (p50 / p99) &amp; Offload Footprint Charts</summary>

![Production Latency Comparison (p50 & p99 ms) — Coordinator vs. Shard Mode](benchmark/charts/latency-comparison.svg)

![Production Mode Tradeoff & Elasticsearch Offload Savings](benchmark/charts/footprint-and-modes.svg)

</details>

**Coordinator throughput at concurrency 32** (queries per second, higher is better)

| Configuration | Pure KNN | High-K | Filtered 1% | Hybrid | Hybrid Full | Live | Heavy 10s (`k=1000`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ES 6c | 394.4 | 476.0 | 570.1 | 357.5 | 296.4 | 253.9 | 112.0 |
| ES 12c | 502.8 | 595.0 | 1037.8 | 485.6 | 401.1 | 391.9 | 211.5 |
| Redis | 1028.5 | 861.7 | 360.2 | 807.2 | 578.1 | 511.8 | 174.8 |
| Qdrant | 488.2 | 597.9 | 668.3 | 341.2 | 444.9 | 290.5 | 163.5 |
| Milvus | 403.3 | 221.5 | 536.9 | 459.4 | 326.8 | 277.9 | 40.8 |
| Vespa | 668.9 | 700.9 | 603.9 | 583.2 | 511.9 | 396.9 | 132.0 |

At concurrency 32, **Redis** led five of seven coordinator workloads (`Pure KNN`, `High-K`, `Hybrid`, `Hybrid Full`, and `Live Traffic`), while **Native 12-CPU Elasticsearch** led the 1% filter (`1,037.8` QPS coordinator / `1,146.5` QPS shard) and the 10-shard Heavy Hybrid workload (`211.5` QPS; **Redis** led external backends at `174.8` QPS, `1.56×` ES 6c, closely followed by **Qdrant** at `163.5` QPS and **Vespa** at `132.0` QPS).

Moving vectors out of Elasticsearch and resolving against native `_id` reduced the Elasticsearch index size from **762.7 MiB to 18.0 MiB** on average, a **97.6%** reduction (excluding external backend storage). The live workload targeted 60 upserts/s and achieved 52.60–58.01 upserts/s across configurations.

See the [full results and reproduction steps](benchmark/README.md) for both modes at concurrency 1, 16 and 32, latency percentiles, indexing times, backend memory and measured write rates.

---

## Documentation

| Document | Contents |
|---|---|
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | Request flow diagrams, global vs. per-shard local top-`k`, Murmur3 partitioning, module layout & driver SPI |
| [docs/CONFIGURATION.md](docs/CONFIGURATION.md) | Global/provider settings, multi-provider setup, dynamic reload, TLS/keystore entitlements, error semantics & ops |
| [docs/QUERY_REFERENCE.md](docs/QUERY_REFERENCE.md) | ES index mapping, common `external_knn` query parameters, multi-driver combined queries |
| [docs/REDIS.md](docs/REDIS.md) · [docs/QDRANT.md](docs/QDRANT.md) · [docs/MILVUS.md](docs/MILVUS.md) · [docs/VESPA.md](docs/VESPA.md) | Driver-specific topologies, settings, backend schemas, query examples, pre-filters & ES score parity |
| [docs/EXTERNAL_RESCORE.md](docs/EXTERNAL_RESCORE.md) | Shard-local `external_rescore` setup, `long` `doc_values` recipes, gRPC contract, Go example & ES rescore benchmark |
| [benchmark/README.md](benchmark/README.md) | Complete 5-engine dual-mode benchmark methodology, charts, tables & scripts |

---

## Development & License

```bash
./gradlew verifyPluginBundle                                                       # Build & verify zero-dependency ZIP
./gradlew :core:test :driver-redis:test :driver-qdrant:test :driver-milvus:test :driver-vespa:test :driver-rescore-grpc:test :plugin:test
./benchmark/run-benchmark.sh && python3 benchmark/generate-charts.py               # Run sequential KNN benchmark & charts
./benchmark/run-rescore-benchmark.sh                                               # Run ES native vs external_rescore (Go gRPC) benchmark
```

Licensed under the [Apache License, Version 2.0](LICENSE.txt).
