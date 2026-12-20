# elasticsearch-external-knn

**Elasticsearch 9.2.1 Search Plugin** that offloads HNSW approximate nearest-neighbor (ANN) vector search to external vector backends through a **pluggable, zero-third-party-dependency driver architecture**.

## Highlights

- **Multi-Provider Registry:** Run Redis, Qdrant, Milvus, and Vespa side-by-side—even in the same `bool.should` query—with dynamic `PUT /_cluster/settings` hot-reload and live keystore updates.
- **Dual Execution Modes:** Choose **`coordinator`** (async global top-`k` with optional shard partitioning) or **`shard`** (1-hop per-shard local top-`k`, up to `N × k` candidates across `N` shards).
- **Zero Third-Party Dependencies:** Six isolated Gradle modules assembled into one verified ZIP (`external-knn-9.2.1.zip`) with least-privilege `outbound_network` entitlement only.
- **Lucene ID lookup** uses the BKD tree and reuses [bounded ID lookup tables](docs/CONFIGURATION.md#segment-id-lookups) on frequently queried segments. Queries use fresh backend scores and support Block-Max WAND, `bool`, `aggs`, `rescore`, and `sort`.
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

**Requirements:** Elasticsearch `9.2.1`, JDK `21+`, and an indexed `long` document ID field (`ext_id` by default; no `dense_vector` field needed in ES).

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

CPU-pinned, **sequentially isolated** benchmark (`250,000 × 768d FLOAT32`, multi-segment ES, `M=16`, `ef=100`, HTTPS/HTTP2 TLS on Qdrant/Milvus/Vespa + plaintext TCP RESP2 on Redis, durable WAL/AOF, `1%` multi-predicate range filter, and `60 writes/s` live concurrent upserts — **`99.4–100.0%` Recall@10**, **`max |Δscore| ≤ 1.04e-7`**):

![Production Search Throughput Comparison — Coordinator vs. Shard Mode](benchmark/charts/throughput-comparison.svg)

<details>
<summary>Latency (p50 / p99) &amp; Offload Footprint Charts</summary>

![Production Latency Comparison (p50 & p99 ms) — Coordinator vs. Shard Mode](benchmark/charts/latency-comparison.svg)

![Production Mode Tradeoff & Elasticsearch Offload Savings](benchmark/charts/footprint-and-modes.svg)

</details>

- **ES Offload Relief:** `-97.4%` ES disk (`765.2 → 20.2 MiB`) and `8.2×` / `6.5×` faster ES bulk indexing (`76.2s` 6c / `60.6s` 12c → `9.3s`).
- **Qdrant (HTTPS/H2):** #1 external backend on tight `1%` multi-predicate range filters (`780` QPS — `2.0×` Redis) and lowest external RAM (`872 MiB` RSS — `54%` less than Redis/Milvus).
- **Vespa (HTTPS/H2):** Outperforms compute-matched 12-CPU ES in `coordinator` mode on Pure KNN (`694` vs `681` QPS), High-K (`689` vs `659`), Hybrid (`686` vs `616`), and Live Traffic (`371` vs `308` QPS, `p99 169 ms` vs `382 ms`).
- **Redis (AOF `everysec`):** Fastest on unfiltered KNN (`1,065` QPS), Hybrid (`865` QPS), and Live Traffic (`421` QPS, `p99 159 ms`), at `1.86 GiB` RAM and lower `1%` filtered QPS (`393` QPS).
- **Milvus (HTTPS TLS):** Beats Redis `1.48×` on `1%` filtered search (`581` QPS via `INVERTED` + `STL_SORT`), with higher live-write overhead from uncompacted growing segments (`188` QPS).

See [benchmark/README.md](benchmark/README.md) for full `c=32 / 16 / 1` tables, compute disclosure, and reproduction commands.

---

## Documentation

| Document | Contents |
|---|---|
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | Request flow diagrams, global vs. per-shard local top-`k`, Murmur3 partitioning, module layout & driver SPI |
| [docs/CONFIGURATION.md](docs/CONFIGURATION.md) | Global/provider settings, multi-provider setup, dynamic reload, TLS/keystore entitlements, error semantics & ops |
| [docs/QUERY_REFERENCE.md](docs/QUERY_REFERENCE.md) | ES index mapping, common `external_knn` query parameters, multi-driver combined queries |
| [docs/REDIS.md](docs/REDIS.md) · [docs/QDRANT.md](docs/QDRANT.md) · [docs/MILVUS.md](docs/MILVUS.md) · [docs/VESPA.md](docs/VESPA.md) | Driver-specific topologies, settings, backend schemas, query examples, pre-filters & ES score parity |
| [benchmark/README.md](benchmark/README.md) | Complete 5-engine dual-mode benchmark methodology, charts, tables & scripts |

---

## Development & License

```bash
./gradlew verifyPluginBundle                                                       # Build & verify zero-dependency ZIP
./gradlew :core:test :driver-redis:test :driver-qdrant:test :driver-milvus:test :driver-vespa:test :plugin:test
./benchmark/run-benchmark.sh && python3 benchmark/generate-charts.py               # Run sequential benchmark & charts
```

Licensed under the [Apache License, Version 2.0](LICENSE.txt).
