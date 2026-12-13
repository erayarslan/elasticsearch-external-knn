# elasticsearch-external-knn

**Elasticsearch 9.2.1 Search Plugin** that offloads HNSW approximate nearest-neighbor (ANN) vector search to external vector backends through a **pluggable, zero-third-party-dependency driver architecture**.

Built-in drivers:
- **Redis / RediSearch (`type: "redis"`)** — custom non-blocking NIO `Selector` multiplexed/auto-pipelined RESP2 TCP client supporting sharded standalone Redis, Redis Sentinel auto-discovery (`SENTINEL MASTERS` + healthy replicas), Redis Cluster (`CLUSTER SLOTS` + Redis 8+ cluster search coordinator auto-detection), and standalone Redis.
- **Self-Hosted Vespa (`type: "vespa"`)** — non-blocking HTTP/2 multiplexed client built on JDK 21's `java.net.http.HttpClient` + streaming Elasticsearch `XContentParser` supporting HTTP/TLS (including in-memory PEM CA bundles in the ES keystore), Bearer / API-key authentication, JSON array or big-endian IEEE-754 hex query tensors, `id_from_document_id`, and `root.coverage` partial degradation reporting.

---

## Key Features

- **Named Multi-Provider Registry (`external_knn.providers.<name>.*`):** Run multiple Redis and Vespa backends simultaneously in one Elasticsearch cluster—even inside the **same `bool.should` search request**—and dynamically add, update, switch `default_provider`, or remove providers via `PUT /_cluster/settings` with zero downtime.
- **Dual Execution Modes (`coordinator` and `shard`):**
  - **`coordinator` (default):** Executes once asynchronously on the coordinator node during `doRewrite(QueryRewriteContext)` (zero external I/O on data nodes), Murmur3-partitions hits via `ShardPartitioner`, and transfers compact per-shard `writeVLong` delta-encoded `external_score` slices to data shards.
  - **`shard` (1-hop shard-local):** Skips coordinator backend I/O and executes lazily inside `ExternalShardKnnQuery#rewrite(IndexSearcher)` on each ES data shard (guaranteeing **exactly 1 backend RPC per shard**, zero duplicate calls during `FetchPhase`, and `context.disableCache()` so `IndicesRequestCache` is never poisoned). Supports deterministic `nodes[shard_id % N]` / `endpoints[shard_id % N]` routing, `{shard_id}` index/schema templates, and `{shard_id}` pre-filter templates.
- **Zero Third-Party Runtime Dependencies:** Compiled as 4 isolated Gradle modules (`:core`, `:driver-redis`, `:driver-vespa`, `:plugin`) assembled into one verified Elasticsearch plugin ZIP (`external-knn-9.2.1.zip`) with least-privilege `entitlement-policy.yaml` (`outbound_network` only).
- **Fast Native Lucene Intersection & Scoring:** `ExternalSliceQuery` intersects sorted non-negative `long` IDs directly against Lucene's BKD tree (`PointValues.intersect`), supports Block-Max WAND (`advanceShallow` / `getMaxScore`), and always marks `Weight#isCacheable = false` so per-query external hits never pollute `IndicesQueryCache`.
- **Full Elasticsearch Search Composability:** Works inside `bool` (`should`, `must`, `filter`), `dis_max`, `function_score`, `aggs`, `rescore`, `post_filter`, pagination, and `sort`, with per-request/per-shard clause deduplication (`MAX_CLAUSES_PER_REQUEST = 32`).
- **Graceful Degradation & Strict Client Validation:** Client query/config errors (unknown provider, mismatched `"redis"`/`"vespa"` block, explicit `metric` on Vespa, malformed filter) fail fast with **HTTP 400** even when `fallback_on_error: true`. Backend outages/timeouts degrade gracefully to `match_none` (attaching RFC 7234 `Warning`, `X-External-Knn-Degraded: true`, and `X-External-Knn-Degraded-Reason` headers in `coordinator` mode; logging warnings on executing data nodes in `shard` mode) or fail with a sanitized **HTTP 500** (`fallback_on_error: false`) without leaking internal endpoints or secrets.

---

## Architecture & Elasticsearch Request Flow

### Multi-Module Driver Layout

```text
elasticsearch-external-knn/
├── core/            # ES query/Lucene engine + Driver SPI (zero Redis or Vespa imports)
│   ├── spi/         #   KnnDriverFactory, KnnDriver, DriverCapabilities, DriverQueryOptions, DriverRegistry
│   ├── model/       #   KnnSearchRequest, ShardContext, KnnHitList, ExecutionMode, DistanceMetric, ScoreNormalization
│   ├── engine/      #   ExternalKnnService (named provider registry, dynamic settings, keystore reload, RFC 7234 headers)
│   ├── util/        #   HitGatherer (primitive top-k min-heap gatherer)
│   └── es/          #   ExternalKnnQueryBuilder, ExternalScoreQueryBuilder (VLong delta transport),
│                    #   ExternalSliceQuery (Lucene BKD PointValues + Block-Max WAND),
│                    #   ExternalShardKnnQuery (lazy Lucene rewrite hook), ShardPartitioner (Murmur3)
├── driver-redis/    # Depends ONLY on :core — AsyncRedisKnnClient, RedisEventLoop, Resp2Codec, Sentinel/Cluster
├── driver-vespa/    # Depends ONLY on :core — AsyncVespaClient (HTTP/2 + TLS), VespaCodec (YQL + streaming JSON)
└── plugin/          # Thin assembly: ExternalKnnPlugin + entitlement-policy.yaml + bundlePlugin + verifyPluginBundle
```

### Coordinator Mode Flow (`execution_mode: "coordinator"`, Default)

```text
Client ──▶ ES Coordinator (doRewrite Pass 1: registerAsyncAction)
               │
               ├──▶ Redis Driver: NIO Selector scatter-gather (or Redis 8+ Cluster round-robin) ──▶ HitGatherer top-k
               └──▶ Vespa Driver: HTTP/2 POST /search/ (Vespa container handles content scatter-gather)
               │
               ▼ (Pass 2: ShardPartitioner Murmur3 bucket + sort/dedup)
           ExternalScoreQueryBuilder (per-shard writeVLong delta slices)
               │
               ├──▶ ES Shard 0 ──▶ ExternalSliceQuery (BKD PointValues.intersect) ──▶ BM25 + KNN + Aggs + Rescore
               ├──▶ ES Shard 1 ──▶ ExternalSliceQuery (BKD PointValues.intersect) ──▶ BM25 + KNN + Aggs + Rescore
               └──▶ ES Shard N ──▶ ExternalSliceQuery (BKD PointValues.intersect) ──▶ BM25 + KNN + Aggs + Rescore
```

### Shard Mode Flow (`execution_mode: "shard"`, 1-Hop Shard-Local)

```text
Client ──▶ ES Coordinator (doRewrite stamps explicit provider + SHARD; zero backend I/O)
               │
               ├──▶ ES Shard 0 ──▶ ExternalShardKnnQuery#rewrite ──▶ 1 targeted Redis/Vespa RPC for shard 0 ──▶ ExternalSliceQuery
               ├──▶ ES Shard 1 ──▶ ExternalShardKnnQuery#rewrite ──▶ 1 targeted Redis/Vespa RPC for shard 1 ──▶ ExternalSliceQuery
               └──▶ ES Shard N ──▶ ExternalShardKnnQuery#rewrite ──▶ 1 targeted Redis/Vespa RPC for shard N ──▶ ExternalSliceQuery
```

### How Murmur3 Shard Partitioning & Safety Fallbacks Work

In `coordinator` mode, when `target_index` is provided and resolves in `ClusterState` to a concrete `IndexMode.STANDARD` index (or single-target alias without routing overrides):
1. `ShardPartitioner` computes each hit's exact ES shard via `IndexRouting.fromIndexMetadata(meta).getShard(Long.toString(extId), null)`, matching Elasticsearch's Murmur3 `_id` routing formula.
2. Each shard slice is sorted ascending by non-negative `long` ID (deduplicating repeated IDs by keeping the highest score) and delta-encoded on the transport wire via `writeVLong`.
3. On each data shard, `ExternalScoreQueryBuilder` verifies `indexUuid`, shard count, and absence of active resharding before slicing `[shardOffsets[shardId], shardOffsets[shardId + 1])`.
4. If `target_index` is omitted, points to a multi-index alias, data stream, join-field index, custom-routing/routing-partitioned index, or fails the `indexUuid`/resharding check on a shard, the plugin safely falls back to scanning the full globally sorted hit list on every shard.

---

## Requirements, Build & Installation

- **Elasticsearch:** `9.2.1`
- **JDK:** Java 21+ (tested on JDK 21 and 25)
- **Elasticsearch Mapping:** An indexed `long` field holding external document IDs (default: `ext_id`); no `dense_vector` field is needed in Elasticsearch.

### Build from Source

```bash
./gradlew bundlePlugin verifyPluginBundle
```

This produces `build/distributions/external-knn-9.2.1.zip` and verifies that it contains only `plugin-descriptor.properties`, `entitlement-policy.yaml`, `LICENSE.txt`, `NOTICE.txt`, and the four internal module JARs (`external-knn-*.jar`) with zero third-party dependencies.

### Install on Every Elasticsearch Node

```bash
bin/elasticsearch-plugin install file:///path/to/build/distributions/external-knn-9.2.1.zip
```

Restart Elasticsearch after installation.

### Security Entitlements & Network/Keystore Placement

`entitlement-policy.yaml` grants only:

```yaml
ALL-UNNAMED:
  - outbound_network # required for async TCP (Redis) and HTTP/2 (Vespa) connections
```

All credentials (`username`, `password`, `sentinel.*`, `api_key`) and custom TLS CA bundles (`tls.ca_cert`) live in the Elasticsearch keystore—no filesystem read or thread-management entitlements are required.

- In **`coordinator` mode**, coordinator nodes require network egress and keystore credentials for external backends.
- In **`shard` mode**, data nodes hosting target shards also require network egress and matching keystore credentials.

---

## Core & Multi-Provider Configuration

### Global Settings (`elasticsearch.yml` or `PUT /_cluster/settings`)

| Setting | Default | Dynamic | Description |
|---|---|---|---|
| `external_knn.default_provider` | `""` | Yes | Default provider when a query omits `provider`. When blank and exactly one provider is configured, that sole provider is auto-selected. |
| `external_knn.execution_mode` | `coordinator` | Yes | Global default execution placement mode: `coordinator` or `shard`. |
| `external_knn.fallback_on_error` | `true` | Yes | Degrade to `match_none` on backend outages (`true`) or fail with sanitized HTTP 500 (`false`). |
| `external_knn.max_worker_threads` | `64` | No | Max threads in the shared `external_knn` scaling executor pool (`4..1025`). Each active Redis provider pins 1 selector thread; at least 3 worker threads are always reserved for callbacks, DNS, and HTTP/2. |

### Common Provider Settings (`external_knn.providers.<name>.*`)

Provider `<name>` must match `[a-zA-Z0-9_-]{1,64}`. Up to **32** simultaneous providers are supported per node.

| Setting | Default | Dynamic | Description |
|---|---|---|---|
| `type` | *(required)* | Yes | Backend driver type: `redis` or `vespa`. |
| `timeout` | `50ms` | Yes | End-to-end per-request backend timeout (`1ms..60s`). |
| `execution_mode` | `""` | Yes | Optional per-provider override (`coordinator` or `shard`); inherits global when blank. |
| `fallback_on_error` | `""` | Yes | Optional per-provider override (`true` or `false`); inherits global when blank. |

### Running Redis & Vespa Side-by-Side (`elasticsearch.yml`)

```yaml
external_knn.default_provider: vespa_prod

# Provider 1: Redis coordinator scatter-gather via Sentinel auto-discovery
external_knn.providers.redis_coord.type: redis
external_knn.providers.redis_coord.sentinel.enabled: true
external_knn.providers.redis_coord.sentinel.nodes: ["sentinel-01:26379", "sentinel-02:26379", "sentinel-03:26379"]
external_knn.providers.redis_coord.cluster.read_from: replica_preferred
external_knn.providers.redis_coord.timeout: 50ms
external_knn.providers.redis_coord.execution_mode: coordinator

# Provider 2: Redis standalone shards aligned 1:1 with ES shards (shard-local 1-hop)
external_knn.providers.redis_fast.type: redis
external_knn.providers.redis_fast.nodes: ["redis-01:6379", "redis-02:6379", "redis-03:6379"]
external_knn.providers.redis_fast.timeout: 50ms
external_knn.providers.redis_fast.execution_mode: shard

# Provider 3: Self-hosted Vespa cluster over HTTPS + Bearer token (coordinator mode)
external_knn.providers.vespa_prod.type: vespa
external_knn.providers.vespa_prod.endpoints: ["https://vespa-c1:8443", "https://vespa-c2:8443"]
external_knn.providers.vespa_prod.http_version: http2
external_knn.providers.vespa_prod.timeout: 80ms
external_knn.providers.vespa_prod.ranking_profile: semantic_hnsw
external_knn.providers.vespa_prod.query_tensor: q_embedding
external_knn.providers.vespa_prod.execution_mode: coordinator
```

### Dynamic Provider Management (`PUT /_cluster/settings`)

Providers can be hot-added, updated in-place, switched as `default_provider`, or hot-removed dynamically without restarting Elasticsearch:

```json
PUT /_cluster/settings
{
  "persistent": {
    "external_knn.providers.vespa_canary.type": "vespa",
    "external_knn.providers.vespa_canary.endpoints": ["https://vespa-canary:8443"],
    "external_knn.providers.vespa_canary.timeout": "100ms",
    "external_knn.default_provider": "vespa_canary"
  }
}
```

To hot-remove a dynamically created provider, set its dynamic settings to `null` (pre-staged keystore secrets or node-only static tuning settings do not block removal or node restarts):

```json
PUT /_cluster/settings
{
  "persistent": {
    "external_knn.providers.vespa_canary.type": null,
    "external_knn.providers.vespa_canary.endpoints": null,
    "external_knn.providers.vespa_canary.timeout": null,
    "external_knn.default_provider": "vespa_prod"
  }
}
```

### Live Credential & Certificate Reload (`ReloadablePlugin`)

After updating any provider secret in the Elasticsearch keystore (`username`, `password`, `sentinel.username`, `sentinel.password`, `api_key`, `tls.ca_cert`), reload live across all nodes without restart:

```bash
curl -X POST http://localhost:9200/_nodes/reload_secure_settings
```

Reload is **two-phase**: all active providers validate the incoming secrets/certificates before any live driver is updated. Malformed credentials or invalid PEM bundles fail the reload cleanly without poisoning active connections.

---

## Redis Driver Guide (`type: "redis"`)

### 1. Authentication & Security (Keystore)

Store optional Redis data-node and separate Sentinel ACL credentials directly in the Elasticsearch keystore on every node that executes Redis queries (hot-reloadable via `POST /_nodes/reload_secure_settings`):

```bash
# Data-node credentials (standalone, static multi-node, Sentinel data nodes, or Cluster)
bin/elasticsearch-keystore add external_knn.providers.redis_coord.username
bin/elasticsearch-keystore add external_knn.providers.redis_coord.password

# Optional separate Sentinel credentials (only if Sentinel uses different auth than data nodes)
bin/elasticsearch-keystore add external_knn.providers.redis_coord.sentinel.username
bin/elasticsearch-keystore add external_knn.providers.redis_coord.sentinel.password
```

- When `password` is set without `username`, the driver authenticates with legacy `AUTH <password>`; when both `username` and `password` are set, it sends Redis 6+ ACL `AUTH <username> <password>`.
- `sentinel.username` / `sentinel.password` apply only to Sentinel discovery connections when Sentinels use separate credentials from Redis data nodes.
- The built-in Redis NIO client speaks RESP2 over TCP; run Redis on a trusted private network or behind a local TLS tunnel/proxy if transport encryption is required.

### 2. Topologies & Deployment Modes

#### A. Sharded Standalone Redis Nodes (Recommended for Redis 8+)

Independent standalone Redis shards (`cluster-enabled no`) coordinated directly by the plugin's async NIO scatter-gather (zero Redis cluster coordinator hop):

```yaml
external_knn.providers.redis_static.type: redis
external_knn.providers.redis_static.cluster.enabled: false
external_knn.providers.redis_static.nodes: ["redis-1:6379", "redis-2:6379", "redis-3:6379"]
external_knn.providers.redis_static.channels_per_node: 4
external_knn.providers.redis_static.max_in_flight_per_channel: 256
external_knn.providers.redis_static.timeout: 50ms
```

#### B. Redis Sentinel (Auto-Discovered HA Shards or Explicit Masters)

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

#### C. Open-Source Redis Cluster (`CLUSTER SLOTS` Auto-Discovery)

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

#### D. Standalone Redis

```yaml
external_knn.providers.redis_single.type: redis
external_knn.providers.redis_single.host: 127.0.0.1
external_knn.providers.redis_single.port: 6379
external_knn.providers.redis_single.timeout: 50ms
```

#### E. Shard-Aligned Redis Topologies (`shard` Mode, 1-Hop)

In `execution_mode: "shard"`, align each document into Redis shard/index `s = ShardPartitioner.computeShardId(meta, docId)` (Elasticsearch's Murmur3 `_id` routing formula). Each ES shard executes **1 targeted Redis RPC** with zero cross-shard scatter-gather across all three layouts:
1. **1:1 node / Sentinel / Cluster shard routing:** `nodes[shard_id % N]` for static multi-node, natural-order Sentinel master slots (preserving non-shifting `null` placeholders for down masters), or `CLUSTER SLOTS` start-slot order.
2. **Per-shard RediSearch indexes:** `"index": "idx:products:shard_{shard_id}"`
3. **Shared RediSearch index with shard pre-filter:** `"filter": "@es_shard_id:[{shard_id} {shard_id}] @category:{audio}"` (for a `NUMERIC` `es_shard_id` field, or `"@es_shard:{{shard_id}}"` for a `TAG` field)

### 3. Complete Redis Settings Reference (`external_knn.providers.<name>.*`)

| Setting | Default | Scope | Description |
|---|---|---|---|
| `host` / `port` | `127.0.0.1` / `6379` | Dynamic | Single Redis endpoint when `nodes` is empty. |
| `nodes` | `[]` | Dynamic | List of `host:port` (or `[ipv6]:port`) endpoints for static scatter-gather, Cluster seeds, or shard-aligned routing (`nodes[shard_id % N]`). |
| `username` / `password` | *(keystore)* | Reloadable | Redis ACL credentials. |
| `max_connections` | `16` | Node | Max pooled connections per endpoint (`1..1024`). |
| `channels_per_node` | `2` | Node | Striped multiplexed/auto-pipelined TCP channels per endpoint (`1..32`). |
| `max_in_flight_per_channel` | `128` | Node | Max pipelined commands queued per channel before backpressure rejection (`1..4096`). |
| `cluster.enabled` | `false` | Dynamic | Enable `CLUSTER SLOTS` discovery + Redis 8+ coordinator detection. Mutually exclusive with `sentinel.enabled`. |
| `cluster.topology_refresh_interval` | `30s` | Dynamic | Topology cache TTL for Cluster and Sentinel modes (`100ms..24h`). |
| `cluster.allow_partial_results` | `true` | Dynamic | Gather partial shard results with degradation warnings when a subset of shards fail. |
| `cluster.read_from` | `master` | Dynamic | Per-shard read policy: `master`, `replica_preferred`, `any`, or `replica_only`. |
| `sentinel.enabled` | `false` | Dynamic | Enable Redis Sentinel discovery. Mutually exclusive with `cluster.enabled`. |
| `sentinel.master` / `sentinel.masters` | `""` / `[]` | Dynamic | Explicit Sentinel master name(s); omit both for `SENTINEL MASTERS` auto-discovery. |
| `sentinel.nodes` | `[]` | Dynamic | Sentinel `host:port` endpoints (falls back to `nodes` or `host:port` if empty). |
| `sentinel.username` / `sentinel.password` | *(keystore)* | Reloadable | Separate Sentinel ACL credentials. |

### 4. Backend Schema / Index Setup (RediSearch)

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
      DIM 384
      DISTANCE_METRIC COSINE
```

When using `redis.key_id_prefix: "doc:"`, the plugin executes `RETURN 1 __vec_dist` and parses `ext_id` directly from the Redis key (`doc:42` → `42`), eliminating per-candidate hash field fetches.

### 5. Redis Query Examples

#### Pure Vector Search (`coordinator` mode)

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

#### Hybrid Search (`coordinator` mode) with Pre-Filter, Aggregations & `rescore`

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

#### 1-Hop Shard-Local Search (`shard` mode, Zero Cross-Shard Scatter-Gather)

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

### 6. Typed `"redis"` Query Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `redis.ef_runtime` | `int` | *(index default)* | Per-query HNSW `EF_RUNTIME` search width (`1..100000`). |
| `redis.hybrid_policy` | `string` | *(auto)* | RediSearch filtered-KNN execution strategy: `adhoc_bf` or `batches`. |
| `redis.key_id_prefix` | `string` | `null` | Strips prefix from Redis document keys to parse `ext_id` directly (`RETURN 1 __vec_dist`). |

RediSearch `filter` validation enforces balanced quotes/parentheses/braces/brackets, max depth `16`, and rejects control characters, `$vec`, and `=>` breakout attempts (HTTP 400).

### 7. Scoring Semantics & Elasticsearch KNN Score Equivalence

RediSearch returns raw vector distances (`__vec_dist`). The Redis driver converts distances via `metric` to match Elasticsearch / Lucene `VectorSimilarityFunction` scores identically (finite, `>= 0`):

| `metric` | Aliases | RediSearch Distance `d` | Lucene Similarity Score |
|---|---|---|---|
| `cosine` *(default)* | — | `1 - cos(q, v)` | `max(0, min(1, 1 - d / 2))` |
| `l2` | `l2_norm`, `euclidean` | `\|\|q - v\|\|^2` | `1 / (1 + max(0, d))` |
| `ip` | `max_inner_product` | `1 - (q · v)` | `dot >= 0 ? dot + 1 : 1 / (1 - dot)` (`VectorUtil.scaleMaxInnerProductScore`) |
| `dot_product` | — | `1 - (q · v)` (unit vectors) | `max(0, min(1, 1 - d / 2))` |

---

## Vespa Driver Guide (`type: "vespa"`)

### 1. Authentication & TLS Security (Keystore)

Store optional Bearer tokens / API keys and custom self-hosted PEM CA certificates directly in the Elasticsearch keystore (zero filesystem read entitlements, hot-reloadable via `POST /_nodes/reload_secure_settings`):

```bash
# Bearer token or raw API key
bin/elasticsearch-keystore add external_knn.providers.vespa_prod.api_key

# Optional PEM-encoded X.509 CA certificate (or bundle) for self-hosted HTTPS Vespa
bin/elasticsearch-keystore add-file external_knn.providers.vespa_prod.tls.ca_cert /path/to/vespa-ca.pem
```

- By default, `api_key` is sent as `Authorization: Bearer <key>`.
- For custom API-key headers (such as `X-Api-Key`), set `auth_header: "X-Api-Key"` and `auth_scheme: ""`.
- JDK restricted HTTP headers (`Host`, `Connection`, `Content-Length`, `Expect`, `Upgrade`, `Content-Type`, `Accept`, `Transfer-Encoding`, `Date`) are rejected at validation time.
- Configuring `api_key` with any plaintext `http://` endpoint emits an operator `WARN` log; prefer `https://` in production.

### 2. Topologies & Deployment Modes

#### A. Multi-Container Stateless Vespa Cluster (Recommended for `coordinator` Mode)

Vespa's stateless Container tier natively handles scatter-gather across content nodes, so the ES coordinator sends **1 HTTP/2 `POST /search/`** round-robined across configured container endpoints with automatic single-hop failover on transient network errors, `HttpConnectTimeoutException`, or HTTP `502`/`503`/`504`:

```yaml
external_knn.providers.vespa_prod.type: vespa
external_knn.providers.vespa_prod.endpoints: ["https://vespa-c1:8443", "https://vespa-c2:8443"]
external_knn.providers.vespa_prod.http_version: http2
external_knn.providers.vespa_prod.timeout: 80ms
external_knn.providers.vespa_prod.connect_timeout: 2s
external_knn.providers.vespa_prod.max_concurrent_requests: 256
external_knn.providers.vespa_prod.ranking_profile: semantic_hnsw
external_knn.providers.vespa_prod.query_tensor: q_embedding
external_knn.providers.vespa_prod.summary: id_only
external_knn.providers.vespa_prod.allow_partial_coverage: true
```

#### B. Single Self-Hosted Vespa Endpoint

```yaml
external_knn.providers.vespa_local.type: vespa
external_knn.providers.vespa_local.endpoints: ["http://127.0.0.1:8080"]
external_knn.providers.vespa_local.timeout: 80ms
```

#### C. Shard-Aligned Vespa Topologies (`shard` Mode, 1-Hop)

In `execution_mode: "shard"`, each ES shard `s` executes 1 targeted Vespa RPC (`endpoints[s % N]`, zero cross-shard failover spillover) supporting all three layouts:
1. **Shard-aligned Vespa clusters/containers:** `endpoints: ["https://vespa-s0:8443", "https://vespa-s1:8443", "https://vespa-s2:8443"]`
2. **Per-shard Vespa schemas:** `"index": "products_shard_{shard_id}"`
3. **Shared Vespa cluster with shard attribute pre-filter:** `"filter": "es_shard_id = {shard_id} and in_stock = true"` (each ES shard retrieves a full local `k` candidates instead of sharing a single global `k`)

### 3. Complete Vespa Settings Reference (`external_knn.providers.<name>.*`)

| Setting | Default | Scope | Description |
|---|---|---|---|
| `endpoints` | `["http://127.0.0.1:8080"]` | Dynamic | Vespa stateless container HTTP/HTTPS base URLs (normalized & deduplicated). Round-robin + failover in `coordinator` mode; `endpoints[shard_id % N]` in `shard` mode. |
| `http_version` | `http2` | Dynamic | HTTP protocol version: `http2` (ALPN-multiplexed over `https://`; automatically uses keep-alive HTTP/1.1 on plaintext `http://` POSTs to avoid JDK `Upgrade: h2c` fallback overhead) or `http1_1`. |
| `connect_timeout` | `2s` | Dynamic | TCP/TLS connect timeout (`100ms..60s`). |
| `max_concurrent_requests` | `256` | Dynamic | Bounded in-flight concurrency backpressure limit (`1..4096`). |
| `ranking_profile` | `""` | Dynamic | Optional default Vespa `ranking.profile`. |
| `query_tensor` | `q` | Dynamic | Default query tensor name used in `nearestNeighbor(<field>,<query_tensor>)` and `input.query(<query_tensor>)`. |
| `summary` | `""` | Dynamic | Optional default `presentation.summary` (e.g. minimal `id_only` summary). |
| `allow_partial_coverage` | `true` | Dynamic | Accept partial Vespa coverage (`coverage < 100`, `full: false`, `resultsFull < results`, or `degraded.*`) with degradation headers (`true`) or fail (`false`). |
| `score_mode` | `clamp_zero` | Dynamic | Relevance-to-Lucene score normalization: `clamp_zero`, `sigmoid`, or `positive_shift`. |
| `vector_encoding` | `array` | Dynamic | Query tensor wire encoding: `array` (`[0.1, 0.2, ...]`, all Vespa tensor cell types) or `hex` (big-endian IEEE-754 32-bit float hex string, 8 chars/dim, for `tensor<float>`). |
| `target_hits_mode` | `target_hits` | Dynamic | YQL annotation: `target_hits` (all Vespa 8.x versions) or `total_target_hits` (Vespa 8.211+). |
| `auth_header` / `auth_scheme` | `Authorization` / `Bearer` | Dynamic | Auth HTTP header name and optional prefix (use `""` for raw API-key headers). |
| `api_key` | *(keystore)* | Reloadable | Bearer token or API key. |
| `tls.ca_cert` | *(keystore)* | Reloadable | Optional PEM-encoded X.509 CA certificate(s) loaded into an in-memory `SSLContext`. |

### 4. Backend Schema / Index Setup (Vespa `.sd` & Query Profile)

Define a Vespa schema with an HNSW `tensor<float>` attribute, an explicit `inputs` block in your `rank-profile`, and a minimal `document-summary` so Vespa returns only the document ID without fetching full summaries:

```text
schema products {
    document products {
        field ext_id type long {
            indexing: summary | attribute
        }
        field es_shard_id type int {
            indexing: attribute
            attribute: fast-search
        }
        field category type string {
            indexing: attribute
            attribute: fast-search
        }
        field in_stock type bool {
            indexing: attribute
            attribute: fast-search
        }
        field embedding type tensor<float>(x[384]) {
            indexing: attribute | index
            attribute {
                distance-metric: angular
            }
            index {
                hnsw {
                    max-links-per-node: 16
                    neighbors-to-explore-at-insert: 200
                }
            }
        }
    }

    document-summary id_only {
        summary ext_id {}
        summary documentid {}
    }

    rank-profile semantic_hnsw {
        inputs {
            query(q_embedding) tensor<float>(x[384])
        }
        first-phase {
            # Default Vespa closeness; for exact ES cosine score parity use:
            # (1.0 + cos(distance(field, embedding))) / 2.0
            expression: closeness(field, embedding)
        }
        # Optional: return ext_id in Phase-1 ranking so vespa.id_from_match_features=true
        # skips Vespa's Phase-2 docsum fill RPC completely (exact integer IDs <= 2^53).
        match-features {
            attribute(ext_id)
        }
    }
}
```

> **Important (`maxHits`):** Vespa's default query profile caps `hits` at **`400`**. If you send `k > 400` (or omit `k`, which defaults to `1000`), either pass an explicit `k <= 400` or raise `maxHits` in `search/query-profiles/default.xml`:
> ```xml
> <query-profile id="default">
>   <field name="maxHits">10000</field>
> </query-profile>
> ```

### 5. Vespa Query Examples

#### Pure Vector Search (`coordinator` mode)

```json
GET /catalog/_search
{
  "size": 10,
  "query": {
    "external_knn": {
      "provider": "vespa_prod",
      "index": "products",
      "field": "embedding",
      "vector": [0.1, 0.2, 0.3],
      "id_field": "ext_id",
      "k": 100,
      "target_index": "catalog",
      "vespa": {
        "ranking_profile": "semantic_hnsw",
        "query_tensor": "q_embedding",
        "explore_additional_hits": 200,
        "summary": "id_only",
        "id_from_document_id": true,
        "target_hits_mode": "total_target_hits",
        "vector_encoding": "hex"
      }
    }
  }
}
```

#### Hybrid Search (`coordinator` mode) with YQL Pre-Filter, Aggregations & `rescore`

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
            "provider": "vespa_prod",
            "execution_mode": "coordinator",
            "index": "products",
            "field": "embedding",
            "vector": [0.1, 0.2, 0.3],
            "id_field": "ext_id",
            "k": 100,
            "target_index": "catalog",
            "filter": "in_stock = true and category contains 'audio'",
            "boost": 2.0,
            "vespa": {
              "ranking_profile": "semantic_hnsw",
              "query_tensor": "q_embedding",
              "explore_additional_hits": 200,
              "summary": "id_only",
              "id_from_document_id": true,
              "target_hits_mode": "total_target_hits"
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

#### 1-Hop Shard-Local Search (`shard` mode)

```json
GET /catalog/_search
{
  "query": {
    "bool": {
      "should": [
        { "match": { "title": "wireless headphones" } },
        {
          "external_knn": {
            "provider": "vespa_prod",
            "execution_mode": "shard",
            "index": "products",
            "field": "embedding",
            "vector": [0.1, 0.2, 0.3],
            "k": 100,
            "filter": "es_shard_id = {shard_id} and in_stock = true",
            "vespa": {
              "ranking_profile": "semantic_hnsw",
              "query_tensor": "q_embedding",
              "summary": "id_only",
              "id_from_document_id": true
            }
          }
        }
      ]
    }
  }
}
```

### 6. Typed `"vespa"` Query Parameters

| Parameter | Type | Default | Description |
|---|---|---|---|
| `vespa.ranking_profile` | `string` | *(provider default)* | Overrides Vespa `ranking.profile`. |
| `vespa.query_tensor` | `string` | `"q"` *(or provider default)* | Query tensor name declared in Vespa `rank-profile` `inputs`. |
| `vespa.explore_additional_hits` | `int` | `null` | Sets YQL `hnsw.exploreAdditionalHits` (`0..100000`). |
| `vespa.approximate` | `boolean` | `null` | Sets YQL `approximate` (`true` = HNSW, `false` = exact scan). |
| `vespa.summary` | `string` | *(provider default)* | Sets Vespa `presentation.summary`. |
| `vespa.id_from_document_id` | `boolean` | `false` | Extracts trailing numeric ID after `::` from `fields.documentid` (or hit `id` URI, e.g. `id:ns:products::42` → `42`) using `select documentid`. Mutually exclusive with `id_from_match_features`. |
| `vespa.id_from_match_features` | `boolean` | `false` | **Lowest Vespa latency (zero Phase-2 docsum fill RPC):** sends `select matchfeatures` and omits provider default `presentation.summary`, extracting `fields.matchfeatures["attribute(<id_field>)"]` (or `<id_field>`) directly from Phase-1 ranking. Requires `match-features { attribute(ext_id) }` in the Vespa `rank-profile`; supports exact integer IDs up to $2^{53}$ (use `id_from_document_id` or summary field for 64-bit IDs $> 2^{53}$). |
| `vespa.target_hits_mode` | `string` | *(provider default)* | `target_hits` (`targetHits:k`) or `total_target_hits` (`totalTargetHits:k`). |
| `vespa.score_mode` | `string` | *(provider default)* | Per-query override of `clamp_zero`, `sigmoid`, or `positive_shift`. |
| `vespa.vector_encoding` | `string` | *(provider default)* | Per-query override of `array` or `hex` (`float32` big-endian IEEE-754). |
| `vespa.soft_timeout` | `boolean` | *(provider `allow_partial_coverage`)* | Sets `ranking.softtimeout.enable`. Setting `true` also permits soft-timeout partial coverage on the response. |

Vespa YQL `filter` validation enforces balanced quotes/parentheses/braces/brackets, max depth `16`, and rejects control characters, `;` statement terminators, unquoted `|` grouping pipes, and embedded `nearestNeighbor` / `userInput` operators (HTTP 400).

### 7. Scoring Semantics, Normalization & Elasticsearch Score Equivalence

Unlike Redis (which returns raw distances), Vespa computes **`hit.relevance`** inside your schema's `rank-profile` (for example `closeness(field, embedding)` or a custom multi-phase ranking expression). Passing `metric` on a Vespa query is rejected with HTTP 400 so queries never silently ignore a mismatched metric.

Because Lucene requires finite non-negative scores (`>= 0.0f`), Vespa relevance scores are normalized via `score_mode`:

| `score_mode` | Formula | Best For |
|---|---|---|
| `clamp_zero` *(default)* | `r > 0 ? r : 0` | `closeness(field, embedding)`, ES-parity `rank-profile` expressions, and other naturally non-negative rank profiles (zero distortion). |
| `sigmoid` | `1 / (1 + exp(-r))` | Neural rerankers / unbounded logits mapped smoothly into `(0, 1)`. |
| `positive_shift` | `r >= 0 ? r + 1 : 1 / (1 - r)` (`VectorUtil.scaleMaxInnerProductScore`) | Raw inner-product / dot-product rank profiles (`distance-metric: dotproduct`) that can produce negative scores while preserving strict monotonic order. |

#### Achieving Exact Elasticsearch / Lucene KNN Score Parity in Vespa

Vespa's default `closeness(field, embedding)` computes `1 / (1 + distance)` for `angular`, `prenormalized-angular`, and `euclidean` (note also that Vespa's `euclidean` distance is unsquared `||q - v||`), which preserves ranking order but produces different numerical scores than Elasticsearch's native `VectorSimilarityFunction`. To match Elasticsearch native KNN scores identically with zero plugin overhead, compute the exact ES score in your Vespa `rank-profile`:

| Elasticsearch `similarity` | Vespa `distance-metric` | Vespa `rank-profile` `first-phase` expression | Vespa driver `score_mode` |
|---|---|---|---|
| `cosine` | `angular` | `(1.0 + cos(distance(field, embedding))) / 2.0` | `clamp_zero` *(default)* |
| `cosine` / `dot_product` *(unit vectors)* | `prenormalized-angular` | `max(0.0, 1.0 - distance(field, embedding) / 2.0)` | `clamp_zero` *(default)* |
| `l2_norm` | `euclidean` | `1.0 / (1.0 + pow(distance(field, embedding), 2))` | `clamp_zero` *(default)* |
| `max_inner_product` | `dotproduct` | `closeness(field, embedding)` | `positive_shift` |

---

## Common Elasticsearch Setup & Multi-Backend Queries

### Elasticsearch Index Mapping

Both Redis and Vespa drivers intersect against an indexed `long` field (`ext_id` by default)—no `dense_vector` field is stored in Elasticsearch:

```json
PUT /catalog
{
  "settings": {
    "number_of_shards": 3,
    "number_of_replicas": 1
  },
  "mappings": {
    "properties": {
      "ext_id": { "type": "long" },
      "title": { "type": "text" },
      "category": { "type": "keyword" },
      "price": { "type": "float" }
    }
  }
}
```

### Common `external_knn` Query Parameters

| Parameter | Required | Default | Limits / Notes |
|---|---|---|---|
| `provider` | No | `external_knn.default_provider` (or sole configured provider) | Named provider under `external_knn.providers.<name>.*`. |
| `index` | Yes | — | External index (Redis) or schema (Vespa; also supports `"*"` for `sources *`). Supports `{shard_id}` in `shard` mode. |
| `field` | Yes | — | Vector field name in the external backend. |
| `vector` | Yes | — | Query vector (`float[]`, `1..4096` finite values). |
| `id_field` | No | `"ext_id"` | Indexed `long` field in Elasticsearch (and document field in Redis/Vespa unless `key_id_prefix` / `id_from_document_id` is used). |
| `k` | No | `1000` | `1..10000`. *(Vespa default `maxHits` is `400`; pass `k <= 400` or raise `maxHits` in Vespa's `default` query profile.)* |
| `target_index` | No | `null` | ES concrete index or single-target alias for coordinator-side Murmur3 shard partitioning. |
| `filter` | No | `null` (`"*"` on Redis) | Backend-native pre-filter (RediSearch syntax for Redis; YQL `where` predicate for Vespa). Supports `{shard_id}` in `shard` mode. |
| `metric` | No | `cosine` (Redis) / omitted (Vespa) | Redis distance metric (`cosine`, `l2`, `ip`, `dot_product`). Must be omitted on Vespa providers. |
| `execution_mode` | No | Provider / cluster default (`coordinator`) | Per-query `coordinator` or `shard` override. |
| `fallback_on_error` | No | Provider / cluster default (`true`) | Per-query graceful degradation (`true`) or fail-fast HTTP 500 (`false`). |
| `redis` / `vespa` | No | `null` | At most one typed driver sub-block; must match the resolved provider's `type`. |
| `boost` / `_name` | No | `1.0` / `null` | Standard Elasticsearch query boost and named query support. |

### Combining Redis & Vespa in a Single Query

A single Elasticsearch `bool.should` query can combine clauses from different providers and even different execution modes (for example, shard-local Redis + coordinator Vespa):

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
            "field": "title_embedding",
            "vector": [0.1, 0.2, 0.3],
            "k": 100,
            "metric": "cosine",
            "redis": { "ef_runtime": 64, "key_id_prefix": "doc:" }
          }
        },
        {
          "external_knn": {
            "provider": "vespa_prod",
            "execution_mode": "coordinator",
            "index": "products",
            "field": "image_embedding",
            "vector": [0.4, 0.5, 0.6],
            "k": 100,
            "target_index": "catalog",
            "vespa": { "ranking_profile": "image_hnsw", "query_tensor": "q_img", "id_from_document_id": true }
          }
        }
      ]
    }
  }
}
```

---

## `fallback_on_error`, Partial Degradation & Error Semantics

### Scenario A: Total Backend Outage, Timeout, or Saturation (`fallback_on_error: true`, Default)
- **Coordinator mode:** The `external_knn` clause degrades to `match_none` so lexical/other clauses return HTTP 200 OK normally. The coordinator logs full diagnostic details at `WARN` and attaches sanitized HTTP response headers:
  - `X-External-Knn-Degraded: true`
  - `X-External-Knn-Degraded-Reason: external_knn provider [<name>] degraded for index [<idx>], field [<field>]: <category>`
  - `Warning: 299 Elasticsearch-external-knn "<reason>"`
- **Shard mode:** Each affected shard degrades to `MatchNoDocsQuery`, caches `EMPTY` per `SearchExecutionContext` so duplicate clauses never amplify blocking timeouts, disables `IndicesRequestCache` (`context.disableCache()`) so degradations are never cached on `size: 0` / `?request_cache=true`, and logs a `WARN` on the executing data node.

### Scenario B: Partial Backend Degradation (Redis & Vespa)
- **Redis (`cluster.allow_partial_results: true`, default):** If a subset of Redis shards time out or fail during scatter-gather, responsive shard hits are gathered into top-`k` and coordinator degradation headers are emitted (`partial backend coverage`). Set `cluster.allow_partial_results: false` to treat partial shard failures as total clause failure.
- **Vespa (`allow_partial_coverage: true`, default):** If Vespa returns `root.coverage` with `coverage < 100`, `full: false`, `resultsFull < results`, any `degraded.*: true` flag, or partial `root.errors` alongside hits, hits are returned with coordinator degradation headers (`partial backend coverage`). Set `allow_partial_coverage: false` to fail on incomplete coverage.

### Scenario C: Strict Fail-Fast Outages (`fallback_on_error: false`)
- **Coordinator & Shard modes:** Outages, timeouts, saturation, and protocol errors fail the request/shard with a sanitized **HTTP 500 (`INTERNAL_SERVER_ERROR`)** containing only a generic error category (`backend timeout`, `backend connection error`, `backend protocol error`, `external_knn client closed`)—never leaking internal IPs, hostnames, ports, API keys, or raw server error bodies.

### Scenario D: Client Query & Configuration Validation Errors (Always HTTP 400)
- Unknown `provider`, missing/ambiguous default provider, mismatched `"redis"`/`"vespa"` option block, explicit `metric` on Vespa, `{shard_id}` used in `coordinator` mode, or malformed RediSearch/YQL filter syntax **always fail fast with HTTP 400** and are never silently swallowed by `fallback_on_error: true`.

---

## Operational Notes

- **Thread Pool Sizing (`external_knn.max_worker_threads`):** Shared across all providers (default `64`, range `4..1025`). Each active Redis provider pins 1 thread for its NIO `Selector` loop; the plugin enforces `activeRedisProviders <= max_worker_threads - 3` so Redis callbacks, DNS lookups, and Vespa HTTP/2 completions always retain dedicated worker headroom.
- **Backpressure Bounds:**
  - **Redis:** `channels_per_node * max_in_flight_per_channel` bounds queued commands per Redis node before failing fast with `PipelineSaturatedException`.
  - **Vespa:** `max_concurrent_requests` bounds in-flight HTTP/2 requests per provider before failing fast with `VespaSaturatedException`. Response bodies are streamed non-blockingly with a hard 16 MiB cap on 2xx responses (4 KiB on non-2xx error snippets) and cancelled end-to-end by ES's `ThreadPool.scheduler()` if headers or body exceed `timeout`.
- **Cache Safety:** `ExternalSliceQuery`'s `Weight#isCacheable` always returns `false` (`IndicesQueryCache` is never polluted), and `shard` mode calls `context.disableCache()` (`IndicesRequestCache` is never poisoned across `size: 0` / `?request_cache=true`).
- **Low-Overhead ID Extraction:** For lowest external latency, avoid per-candidate document/hash field fetches by using `redis.key_id_prefix: "doc:"` on Redis, or **`vespa.id_from_match_features: true`** (with `match-features { attribute(ext_id) }` in your Vespa `rank-profile` to skip Vespa's Phase-2 `docsum` fill RPC completely for integer IDs $\le 2^{53}$; fall back to `vespa.id_from_document_id: true` + `summary: "id_only"` for 64-bit IDs $> 2^{53}$).
- **Shard Alignment Helper:** Indexing pipelines preparing 1:1 shard-aligned Redis or Vespa shards for `execution_mode: "shard"` can compute exact ES shard IDs with `ShardPartitioner.computeShardId(IndexMetadata, docId)`.
- **Clause Deduplication & Fanout Cap:** Identical `external_knn` clauses (same provider, vector, index, filter, options, mode) within a request share a single backend execution while preserving independent per-clause `boost` and `_name`. Up to `32` distinct clauses per search request are allowed across coordinator and shard modes combined.

---

## Adding a New Backend Driver

1. Create a new Gradle subproject `driver-<backend>/` depending only on `api project(':core')`.
2. Implement:
   - `KnnDriverFactory` (registers affix settings under `external_knn.providers.<name>.*`, validates config and keystore secrets, creates drivers, parses/reads typed options)
   - `KnnDriver` (implements async `searchGlobal`, `searchShard`, `validateRequest`, `updateDynamicSettings`, `reloadCredentials`, `close`)
   - `DriverQueryOptions` (immutable `Writeable` + XContent value object for `"<backend>": { ... }`)
3. Add `implementation project(':driver-<backend>')` to [plugin/build.gradle](plugin/build.gradle), register the factory in [ExternalKnnPlugin.java](plugin/src/main/java/org/elasticsearch/plugin/externalknn/ExternalKnnPlugin.java), and add the module JAR to `verifyPluginBundle`.

---

## Benchmarks (`coordinator` & `shard` Modes)

Reproducible CPU-pinned apples-to-apples benchmark comparing **Elasticsearch 9.2.1 Native KNN**, **ES + Redis 8.4 (`external_knn`)**, and **ES + Vespa 8 (`external_knn`)** across both **`coordinator`** (2-hop global top-`k`) and **`shard`** (1-hop Murmur3-aligned shard-local) modes (`50,000 × 384d FLOAT32`, `M=16`, `ef_construction=200`, `ef_search=100`, 3 ES shards, 2 CPUs/node, **`100.0%` Recall@10**, **`max |Δscore| = 1.0e-7`** across all 6 modes):

![Search Throughput Comparison — Coordinator vs. Shard Mode](benchmark/charts/throughput-comparison.svg)

![Median Latency Comparison — Coordinator vs. Shard Mode](benchmark/charts/latency-comparison.svg)

![Mode Tradeoff & Elasticsearch Offload Savings](benchmark/charts/footprint-and-modes.svg)

- **ES Storage & Indexing Relief:** Offloading vectors cuts Elasticsearch disk usage by **`95.0%`** (`79.56 MiB` → `3.95 MiB`) and speeds up ES indexing by **`12.5×`** (`25.33 s` → `2.03 s`).
- **`ES + Redis` Throughput (`concurrency=8`):** Outperforms ES Native in **`coordinator` mode** on **Pure KNN (`1,016` QPS / `1.08×`)**, **High-K (`1,060` QPS / `1.17×`)**, **Hybrid (`840` QPS / `1.37×`)**, and **Hybrid Full (`680` QPS / `1.22×`)**.
- **`ES + Vespa` with Phase-1 Zero-Fill (`id_from_match_features: true`):** Skipping Vespa's Phase-2 `docsum` fill RPC boosts `vespa_coord` by **`+20–36%`**, reaching **`506` QPS (`0.83×` ES)** on **Hybrid** and **`503` QPS (`0.90×` ES, `p99 26.7 ms` vs ES `80.7 ms`)** on **Hybrid Full**, with `534–544` QPS on Pure/High-K KNN.
- **`coordinator` vs. `shard` Tradeoff:** Async `coordinator` mode (default) delivers the highest concurrent throughput for both **Redis** and **Vespa** without blocking ES search threads, while 1-hop `shard` mode trims single-query `p50` latency at `concurrency=1` across all three engines (e.g., Vespa Filtered `10.50 → 8.38 ms`, Hybrid `7.49 → 7.23 ms`; Redis Pure KNN `4.11 → 3.61 ms`, Hybrid Full `5.02 → 4.92 ms`).

See [benchmark/README.md](benchmark/README.md) for the complete Concurrency 8 & 1 tables, resource disclosure, and reproduction commands.

---

## Development, Tests & Benchmarks

```bash
# Build plugin ZIP and verify exact bundle contents (zero third-party JARs)
./gradlew verifyPluginBundle

# Run module test suites (across core, driver-redis, driver-vespa, and ES 9.2.1 single-node plugin tests)
./gradlew :core:test :driver-redis:test :driver-vespa:test :plugin:test

# Run local CPU-pinned 3-ES + 3-Redis + 3-Vespa dual-mode benchmark (see benchmark/README.md)
./benchmark/run-benchmark.sh

# Regenerate SVG benchmark charts from benchmark/results/latest.json
python3 benchmark/generate-charts.py
```

---

## License

Licensed under the [Apache License, Version 2.0](LICENSE.txt).
