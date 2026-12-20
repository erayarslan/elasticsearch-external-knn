# Redis / RediSearch Driver Guide (`type: "redis"`)

> Back to [README](../README.md) · [Architecture](ARCHITECTURE.md) · [Configuration](CONFIGURATION.md) · [Query Reference](QUERY_REFERENCE.md) · Drivers: [Qdrant](QDRANT.md) · [Milvus](MILVUS.md) · [Vespa](VESPA.md) · [Benchmarks](../benchmark/README.md)

Zero-dependency non-blocking NIO `Selector` multiplexed/auto-pipelined RESP2 TCP driver supporting sharded standalone Redis, Redis Sentinel auto-discovery (`SENTINEL MASTERS` + healthy replicas), open-source Redis Cluster (`CLUSTER SLOTS` + Redis 8+ cluster search coordinator auto-detection), and standalone Redis.

---

## 1. Authentication & Security (Keystore)

Store optional Redis data-node and separate Sentinel ACL credentials directly in the Elasticsearch keystore on every node that executes Redis queries (hot-reloadable via `POST /_nodes/reload_secure_settings`):

```bash
# Data-node credentials (standalone, static multi-node, Sentinel data nodes, or Cluster)
bin/elasticsearch-keystore add external_knn.providers.redis_coord.username
bin/elasticsearch-keystore add external_knn.providers.redis_coord.password

# Optional separate Sentinel credentials (only if Sentinel uses different auth than data nodes)
bin/elasticsearch-keystore add external_knn.providers.redis_coord.sentinel.username
bin/elasticsearch-keystore add external_knn.providers.redis_coord.sentinel.password
```

- When `password` is set without `username`, the driver authenticates with legacy `AUTH <password>`; when both `username` and `password` are set, it sends Redis 6+ ACL `AUTH <username> <password>`. Setting `username` (or `sentinel.username`) without a `password` is rejected with `IllegalArgumentException`.
- `sentinel.username` / `sentinel.password` apply only to Sentinel discovery connections when Sentinels use separate credentials from Redis data nodes.
- The built-in Redis NIO client speaks RESP2 over TCP; run Redis on a trusted private network or behind a local TLS tunnel/proxy if transport encryption is required.

---

## 2. Topologies & Deployment Modes

### A. Sharded Standalone Redis Nodes (Recommended for Redis 8+)

Independent standalone Redis shards (`cluster-enabled no`) coordinated directly by the plugin's async NIO scatter-gather (**2 network hops total**, zero Redis cluster coordinator hop):

```yaml
external_knn.providers.redis_static.type: redis
external_knn.providers.redis_static.cluster.enabled: false
external_knn.providers.redis_static.nodes: ["redis-1:6379", "redis-2:6379", "redis-3:6379"]
external_knn.providers.redis_static.channels_per_node: 4
external_knn.providers.redis_static.max_in_flight_per_channel: 256
external_knn.providers.redis_static.timeout: 50ms
```

### B. Redis Sentinel (Auto-Discovered HA Shards or Explicit Masters)

When both `sentinel.master` and `sentinel.masters` are omitted, the driver discovers all monitored shards automatically via `SENTINEL MASTERS` (sorted deterministically in natural order, e.g. `shard-2` before `shard-10`) and healthy replicas via `SENTINEL REPLICAS`:

```yaml
# Full auto-discovery across all Sentinel-monitored shards
external_knn.providers.redis_ha.type: redis
external_knn.providers.redis_ha.sentinel.enabled: true
external_knn.providers.redis_ha.sentinel.nodes: ["sentinel-1:26379", "sentinel-2:26379", "sentinel-3:26379"]
external_knn.providers.redis_ha.cluster.read_from: replica_preferred
external_knn.providers.redis_ha.timeout: 50ms
```

Or specify explicit master name(s):

```yaml
external_knn.providers.redis_ha.sentinel.master: shard-0
# Or multiple shards:
# external_knn.providers.redis_ha.sentinel.masters: ["shard-0", "shard-1", "shard-2"]
```

### C. Open-Source Redis Cluster (`CLUSTER SLOTS` Auto-Discovery)

Discovers all shards (masters + replicas) via `CLUSTER SLOTS` (ordered deterministically by start hash slot) and probes `MODULE LIST`:
- Legacy RediSearch 2.x clusters execute parallel plugin-side scatter-gather across every shard.
- Redis 8+ clusters (`search` module `>= 80000`) with built-in cluster search are auto-detected and queried round-robin with failover to avoid `N^2` query amplification.
- Connections to Cluster replicas issue `READONLY` once upon connect.

```yaml
external_knn.providers.redis_cluster.type: redis
external_knn.providers.redis_cluster.cluster.enabled: true
external_knn.providers.redis_cluster.nodes: ["redis-seed-1:6379", "redis-seed-2:6379"]
external_knn.providers.redis_cluster.cluster.read_from: replica_preferred
external_knn.providers.redis_cluster.cluster.topology_refresh_interval: 30s
external_knn.providers.redis_cluster.cluster.allow_partial_results: true
```

### D. Standalone Redis

```yaml
external_knn.providers.redis_single.type: redis
external_knn.providers.redis_single.host: 127.0.0.1
external_knn.providers.redis_single.port: 6379
external_knn.providers.redis_single.timeout: 50ms
```

### E. Shard-Aligned Redis Topologies (`shard` Mode, 1-Hop)

In `execution_mode: "shard"`, align each document into Redis shard/index `s = ShardPartitioner.computeShardId(meta, docId)` (Elasticsearch's Murmur3 `_id` routing formula). Each ES shard executes **1 targeted Redis RPC** with zero cross-shard scatter-gather across all three layouts:
1. **1:1 node / Sentinel / Cluster shard routing:** `nodes[shard_id % N]` for static multi-node, natural-order Sentinel master slots (preserving non-shifting `null` placeholders for down masters), or `CLUSTER SLOTS` start-slot order.
2. **Per-shard RediSearch indexes:** `"index": "idx:products:shard_{shard_id}"`
3. **Shared RediSearch index with shard pre-filter:** `"filter": "@es_shard_id:[{shard_id} {shard_id}] @category:{audio}"` (for a `NUMERIC` `es_shard_id` field, or `"@es_shard:{{shard_id}}"` for a `TAG` field)

> **Local Top-`k` Semantics:** In `shard` mode, each of the `N` ES shards retrieves up to **`k` local hits** from its aligned Redis shard/index/slice (up to `N × k` total candidates across the index, matching Elasticsearch's query-DSL `knn` inside `bool.should`), whereas `coordinator` mode gathers a single **global top-`k`** (`<= k` total hits across the index, matching top-level Elasticsearch `knn`). See [Global vs. Per-Shard Local Top-`k`](ARCHITECTURE.md#global-top-k-coordinator-vs-per-shard-local-top-k-shard).

---

## 3. Complete Redis Settings Reference (`external_knn.providers.<name>.*`)

| Setting | Default | Scope | Description |
|---|---|---|---|
| `host` / `port` | `127.0.0.1` / `6379` | Dynamic | Single Redis endpoint when `nodes` is empty. |
| `nodes` | `[]` | Dynamic | List of `host:port` (or `[ipv6]:port`) endpoints (`<= 256`) for static scatter-gather, Cluster seeds, or shard-aligned routing (`nodes[shard_id % N]`). |
| `username` / `password` | *(keystore)* | Reloadable | Redis ACL credentials. |
| `max_connections` | `16` | Node | Upper bound on multiplexed TCP channels per endpoint (`1..1024`). Effective striped channel count per node is `min(channels_per_node, max_connections)`. |
| `channels_per_node` | `2` | Node | Desired striped multiplexed/auto-pipelined TCP channels per endpoint (`1..32`, clamped to `min(channels_per_node, max_connections)`). |
| `max_in_flight_per_channel` | `128` | Node | Max pipelined commands queued per channel before backpressure rejection (`1..4096`). |
| `cluster.enabled` | `false` | Dynamic | Enable `CLUSTER SLOTS` discovery + Redis 8+ coordinator detection. Mutually exclusive with `sentinel.enabled`. |
| `cluster.topology_refresh_interval` | `30s` | Dynamic | Topology cache TTL for Cluster and Sentinel modes (`100ms..24h`). |
| `cluster.allow_partial_results` | `true` | Dynamic | Gather partial shard results with degradation warnings when a subset of shards fail. |
| `cluster.read_from` | `master` | Dynamic | Per-shard read policy: `master`, `replica_preferred`, `any`, or `replica_only`. |
| `sentinel.enabled` | `false` | Dynamic | Enable Redis Sentinel discovery. Mutually exclusive with `cluster.enabled`. |
| `sentinel.master` / `sentinel.masters` | `""` / `[]` | Dynamic | Explicit Sentinel master name(s); omit both for `SENTINEL MASTERS` auto-discovery. |
| `sentinel.nodes` | `[]` | Dynamic | Sentinel `host:port` endpoints (falls back to `nodes` or `host:port` if empty). |
| `sentinel.username` / `sentinel.password` | *(keystore)* | Reloadable | Separate Sentinel ACL credentials. |

Common provider settings (`type`, `timeout`, `execution_mode`, `fallback_on_error`) are documented in [Configuration & Operations](CONFIGURATION.md#common-provider-settings).

---

## 4. Backend Schema / Index Setup (RediSearch)

Create a RediSearch HNSW index whose document keys (`doc:<ext_id>`) or numeric `ext_id` field match Elasticsearch's `ext_id`:

```redis
FT.CREATE idx:products ON HASH PREFIX 1 doc:
  SCHEMA
    ext_id NUMERIC
    es_shard_id NUMERIC
    category TAG
    in_stock TAG
    embedding VECTOR HNSW 6
      TYPE FLOAT32
      DIM 3
      DISTANCE_METRIC COSINE
```

When using `redis.key_id_prefix: "doc:"`, the plugin executes `RETURN 1 __vec_dist` and parses `ext_id` directly from the Redis key (`doc:42` → `42`), eliminating per-candidate hash field fetches.

---

## 5. Redis Query Examples

### Pure Vector Search (`coordinator` mode)

```json
GET /catalog/_search
{
  "size": 10,
  "query": {
    "external_knn": {
      "provider": "redis_coord",
      "index": "idx:products",
      "field": "embedding",
      "vector": [0.1, 0.2, 0.3],
      "id_field": "ext_id",
      "k": 100,
      "target_index": "catalog",
      "metric": "cosine",
      "redis": {
        "ef_runtime": 128,
        "key_id_prefix": "doc:"
      }
    }
  }
}
```

### Hybrid Search (`coordinator` mode) with Pre-Filter, Aggregations & `rescore`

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
            "provider": "redis_coord",
            "execution_mode": "coordinator",
            "index": "idx:products",
            "field": "embedding",
            "vector": [0.1, 0.2, 0.3],
            "id_field": "ext_id",
            "k": 100,
            "target_index": "catalog",
            "metric": "cosine",
            "filter": "@category:{audio} @in_stock:{true}",
            "boost": 2.0,
            "redis": {
              "ef_runtime": 128,
              "hybrid_policy": "batches",
              "key_id_prefix": "doc:"
            }
          }
        }
      ],
      "minimum_should_match": 1
    }
  },
  "aggs": {
    "by_category": { "terms": { "field": "category" } }
  },
  "rescore": {
    "window_size": 50,
    "query": {
      "rescore_query": { "match_phrase": { "title": "wireless headphones" } }
    }
  }
}
```

### 1-Hop Shard-Local Search (`shard` mode, Zero Cross-Shard Scatter-Gather)

```json
GET /catalog/_search
{
  "query": {
    "bool": {
      "should": [
        { "match": { "title": "wireless headphones" } },
        {
          "external_knn": {
            "provider": "redis_fast",
            "execution_mode": "shard",
            "index": "idx:products:shard_{shard_id}",
            "field": "embedding",
            "vector": [0.1, 0.2, 0.3],
            "k": 100,
            "metric": "cosine",
            "filter": "@category:{audio} @in_stock:{true}",
            "redis": {
              "ef_runtime": 128,
              "hybrid_policy": "batches",
              "key_id_prefix": "doc:"
            }
          }
        }
      ]
    }
  }
}
```

---

## 6. Typed `"redis"` Query Parameters & Filter Validation

| Parameter | Type | Default | Description |
|---|---|---|---|
| `redis.ef_runtime` | `int` | *(index default)* | Per-query HNSW `EF_RUNTIME` search width (`1..100000`, strict integer). |
| `redis.hybrid_policy` | `string` | *(auto)* | Optional RediSearch filtered-KNN override: `adhoc_bf` or `batches`. Omit to let RediSearch automatically select brute-force vs. batched HNSW based on filter selectivity. |
| `redis.key_id_prefix` | `string` | `null` | Strips prefix from Redis document keys to parse `ext_id` directly (`RETURN 1 __vec_dist`). |

RediSearch `filter` validation (max length `4096`, max parenthesis nesting depth `16`; `{...}` tag blocks and `[...]` numeric range blocks do not allow nested unescaped braces/brackets and trailing `\` is rejected) enforces balanced double-quoted phrases (`"..."`), parentheses, braces, and brackets—supporting apostrophes and DIALECT 2 `w'...'` tag wildcards while forbidding unescaped grouping breakouts (`(`/`)`/`]`/`}`), control characters, `$vec`, and `=>` injection attempts (HTTP 400). Index, vector field, and ID field identifiers must match `[a-zA-Z0-9_.:-]+` (`<= 256` chars; `*` is disallowed and `id_field` must not be the reserved `__vec_dist` alias).

---

## 7. Scoring Semantics & Elasticsearch KNN Score Equivalence

RediSearch returns raw vector distances (`__vec_dist`). The Redis driver converts distances via `metric` to match Elasticsearch / Lucene `VectorSimilarityFunction` scores identically (finite, `>= 0`):

| `metric` | Aliases | RediSearch Distance `d` | Lucene Similarity Score |
|---|---|---|---|
| `cosine` *(default)* | — | `1 - cos(q, v)` | `max(0, min(1, 1 - d / 2))` |
| `l2` | `l2_norm`, `euclidean` | `\|\|q - v\|\|^2` | `1 / (1 + max(0, d))` |
| `ip` | `max_inner_product` | `1 - (q · v)` | `dot >= 0 ? dot + 1 : 1 / (1 - dot)` (`VectorUtil.scaleMaxInnerProductScore`) |
| `dot_product` | — | `1 - (q · v)` (unit vectors) | `max(0, min(1, 1 - d / 2))` |

---

## 8. Driver-Specific Operational Notes

- **Provider replacement** uses a [separate selector pool](CONFIGURATION.md#operational-notes). Each active Redis provider uses one selector thread while callbacks and DNS run on the worker pool. Retiring selectors keep their slots until they exit. When all slots are occupied, new selector starts fail promptly and can be retried after retirement.
- **Backpressure:** `channels_per_node * max_in_flight_per_channel` bounds queued commands per Redis node before failing fast with `PipelineSaturatedException`.
- **Partial Shard Degradation:** With `cluster.allow_partial_results: true` (default), if a subset of Redis shards time out or fail during scatter-gather, responsive shard hits are gathered into top-`k` and coordinator degradation headers are emitted (`partial backend coverage`). Set `cluster.allow_partial_results: false` to treat partial shard failures as total clause failure.
- **Lowest-Overhead ID Extraction:** Pass `redis.key_id_prefix: "doc:"` so RediSearch returns only `__vec_dist` (`RETURN 1 __vec_dist`) instead of fetching hash fields for every candidate.
