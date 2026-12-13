# elasticsearch-external-knn

**Elasticsearch 9.2.1 Search Plugin** that offloads HNSW approximate nearest-neighbor (ANN) vector search to external vector backends through a **pluggable, zero-third-party-dependency driver architecture**.

Built-in drivers (click any driver for full setup, settings, queries, and scoring docs):
- **[Redis / RediSearch (`type: "redis"`)](docs/REDIS.md)** — custom non-blocking NIO `Selector` auto-pipelined RESP2 TCP client supporting sharded standalone Redis, Redis Sentinel auto-discovery (`SENTINEL MASTERS` + healthy replicas), Redis Cluster (`CLUSTER SLOTS` + Redis 8+ cluster search coordinator auto-detection), and standalone Redis.
- **[Qdrant (`type: "qdrant"`)](docs/QDRANT.md)** — non-blocking HTTP/2 multiplexed client (`java.net.http.HttpClient` + streaming `XContentParser`) targeting `POST /collections/{collection}/points/query`, supporting both native distributed clusters (`scatter_gather: false`) and direct 2-hop standalone shard scatter-gather (`scatter_gather: true`), zero-payload `u64` point IDs, `{shard_id}` shard keys, and exact ES score parity.
- **[Milvus (`type: "milvus"`)](docs/MILVUS.md)** — non-blocking HTTP/2 multiplexed client targeting Milvus 2.4+/2.5+ v2 REST (`POST /v2/vectordb/entities/search`), supporting both native distributed Milvus / Zilliz Cloud clusters (`scatter_gather: false`) and direct 2-hop standalone shard scatter-gather (`scatter_gather: true`), zero-scalar-fetch `Int64` primary keys, `{shard_id}` partitions, `consistency_level` control, and exact ES score parity.
- **[Self-Hosted Vespa (`type: "vespa"`)](docs/VESPA.md)** — non-blocking HTTP/2 multiplexed client targeting `POST /search/` with Bearer/API-key + in-memory PEM TLS keystore auth, JSON array or IEEE-754 `hex` query tensors, Phase-1 zero-fill `id_from_match_features` / `id_from_document_id`, and `root.coverage` partial degradation reporting.

---

## Key Features

- **Named Multi-Provider Registry (`external_knn.providers.<name>.*`):** Run Redis, Qdrant, Milvus, and Vespa backends simultaneously in one Elasticsearch cluster—even inside the **same `bool.should` search request**—and dynamically add, update, switch `default_provider`, or remove providers via `PUT /_cluster/settings` with zero downtime.
- **Dual Execution Modes (`coordinator` and `shard`):**
  - **`coordinator` (default):** Executes once asynchronously on the coordinator node during `doRewrite(QueryRewriteContext)` (zero external I/O on data nodes), Murmur3-partitions hits via `ShardPartitioner`, and transfers compact per-shard `writeVLong` delta-encoded `external_score` slices to data shards.
  - **`shard` (1-hop shard-local):** Skips coordinator backend I/O and executes lazily inside `ExternalShardKnnQuery#rewrite(IndexSearcher)` on each ES data shard (guaranteeing **exactly 1 backend RPC per shard**, zero duplicate calls during `FetchPhase`, and `context.disableCache()` so `IndicesRequestCache` is never poisoned). Supports deterministic `nodes[shard_id % N]` / `endpoints[shard_id % N]` routing, `{shard_id}` index/collection/schema/shard_key/partition templates, and `{shard_id}` pre-filter templates.
- **Zero Third-Party Runtime Dependencies:** Compiled as 6 isolated Gradle modules (`:core`, `:driver-redis`, `:driver-vespa`, `:driver-qdrant`, `:driver-milvus`, `:plugin`) assembled into one verified Elasticsearch plugin ZIP (`external-knn-9.2.1.zip`) with least-privilege `entitlement-policy.yaml` (`outbound_network` only).
- **Fast Native Lucene Intersection & Scoring:** `ExternalSliceQuery` intersects sorted non-negative `long` IDs directly against Lucene's BKD tree (`PointValues.intersect`), supports Block-Max WAND (`advanceShallow` / `getMaxScore`), and always marks `Weight#isCacheable = false` so per-query external hits never pollute `IndicesQueryCache`.
- **Full Elasticsearch Search Composability:** Works inside `bool` (`should`, `must`, `filter`), `dis_max`, `function_score`, `aggs`, `rescore`, `post_filter`, pagination, and `sort`, with per-request/per-shard clause deduplication (`MAX_CLAUSES_PER_REQUEST = 32`).
- **Graceful Degradation & Strict Client Validation:** Client query/config errors (unknown provider, mismatched driver block, explicit `metric` on Vespa, malformed filter) fail fast with **HTTP 400** even when `fallback_on_error: true`. Backend outages/timeouts degrade gracefully to `match_none` (attaching RFC 7234 `Warning`, `X-External-Knn-Degraded: true`, and `X-External-Knn-Degraded-Reason` headers on the active `ThreadContext` and logging full diagnostics at `WARN`) or fail with a sanitized **HTTP 500** (`fallback_on_error: false`) without leaking internal endpoints or secrets.

---

## Driver Guides & Comparison

| Driver | `type` | Transport | Auth & TLS (Keystore) | Coordinator Topologies | Fast-Path ID Extraction | Pre-Filter Syntax | Exact ES Score Parity | Detailed Guide |
|---|---|---|---|---|---|---|---|---|
| **Redis / RediSearch** | `redis` | Custom NIO `Selector` RESP2 TCP | ACL `username`/`password` + Sentinel ACL | Static scatter-gather, Sentinel auto-discovery, Cluster (`CLUSTER SLOTS` + Redis 8+ auto-detect) | `redis.key_id_prefix` (`RETURN 1 __vec_dist`) | RediSearch (`@cat:{audio}`) | Built-in (`cosine`, `l2`, `ip`, `dot_product`) | [docs/REDIS.md](docs/REDIS.md) |
| **Qdrant** | `qdrant` | JDK HTTP/2 (`POST /points/query`) | `api-key` / Bearer + PEM CA (`tls.ca_cert`) | Native Raft cluster (`scatter_gather: false`) or 2-hop standalone fanout (`scatter_gather: true`) | `qdrant.id_from_point_id: true` (`u64`, zero payload) | Qdrant JSON object string | Built-in (`Cosine`, unsquared `Euclid`, `Dot`) | [docs/QDRANT.md](docs/QDRANT.md) |
| **Milvus** | `milvus` | JDK HTTP/2 (`POST /v2/vectordb/entities/search`) | Bearer token / Zilliz API key + PEM CA (`tls.ca_cert`) | Native cluster / Zilliz Cloud (`scatter_gather: false`) or 2-hop standalone fanout (`scatter_gather: true`) | `milvus.id_from_primary_key: true` (`Int64`, no `outputFields`) | Milvus boolean expr (`cat == "audio"`) | Built-in (`COSINE`, squared `L2`, `IP`) | [docs/MILVUS.md](docs/MILVUS.md) |
| **Self-Hosted Vespa** | `vespa` | JDK HTTP/2 (`POST /search/`) | Bearer / custom API header + PEM CA (`tls.ca_cert`) | Stateless container round-robin + failover (container scatters to content nodes) | `vespa.id_from_match_features: true` (Phase-1 zero-fill) or `id_from_document_id` | Vespa YQL `where` predicate | `rank-profile` expression + `score_mode` | [docs/VESPA.md](docs/VESPA.md) |

---

## Architecture & Elasticsearch Request Flow

### Multi-Module Driver Layout

```text
elasticsearch-external-knn/
├── core/            # ES query/Lucene engine + Driver SPI (zero backend driver imports)
│   ├── spi/         #   KnnDriverFactory, KnnDriver, DriverCapabilities, DriverQueryOptions, DriverRegistry
│   ├── model/       #   KnnSearchRequest, ShardContext, KnnHitList, ExecutionMode, DistanceMetric, ScoreNormalization
│   ├── engine/      #   ExternalKnnService (named provider registry, dynamic settings, keystore reload, RFC 7234 headers)
│   ├── util/        #   HitGatherer (primitive top-k min-heap gatherer)
│   └── es/          #   ExternalKnnQueryBuilder, ExternalScoreQueryBuilder (VLong delta transport),
│                    #   ExternalSliceQuery (Lucene BKD PointValues + Block-Max WAND),
│                    #   ExternalShardKnnQuery (lazy Lucene rewrite hook), ShardPartitioner (Murmur3)
├── driver-redis/    # Depends ONLY on :core — AsyncRedisKnnClient, RedisEventLoop, Resp2Codec, Sentinel/Cluster
├── driver-qdrant/   # Depends ONLY on :core — AsyncQdrantClient (HTTP/2 + TLS + scatter-gather), QdrantCodec, QdrantScoreConverter
├── driver-milvus/   # Depends ONLY on :core — AsyncMilvusClient (HTTP/2 + TLS + scatter-gather), MilvusCodec, MilvusScoreConverter
├── driver-vespa/    # Depends ONLY on :core — AsyncVespaClient (HTTP/2 + TLS), VespaCodec (YQL + streaming JSON)
├── plugin/          # Thin assembly: ExternalKnnPlugin + entitlement-policy.yaml + bundlePlugin + verifyPluginBundle
├── docs/            # Dedicated driver guides: REDIS.md, QDRANT.md, MILVUS.md, VESPA.md
└── benchmark/       # Sequential isolated 5-engine benchmark suite + SVG charts
```

### Coordinator Mode Flow (`execution_mode: "coordinator"`, Default)

```text
Client ──▶ ES Coordinator (doRewrite Pass 1: registerAsyncAction)
               │
               ├──▶ Redis Driver:  NIO Selector scatter-gather (or Redis 8+ Cluster round-robin) ──▶ HitGatherer top-k
               ├──▶ Qdrant Driver: HTTP/2 POST /points/query (standalone scatter-gather or cluster round-robin)
               ├──▶ Milvus Driver: HTTP/2 POST /v2/vectordb/entities/search (standalone scatter-gather or cluster round-robin)
               └──▶ Vespa Driver:  HTTP/2 POST /search/ (Vespa container handles content scatter-gather)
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
               ├──▶ ES Shard 0 ──▶ ExternalShardKnnQuery#rewrite ──▶ 1 targeted Redis/Qdrant/Milvus/Vespa RPC for shard 0 ──▶ ExternalSliceQuery
               ├──▶ ES Shard 1 ──▶ ExternalShardKnnQuery#rewrite ──▶ 1 targeted Redis/Qdrant/Milvus/Vespa RPC for shard 1 ──▶ ExternalSliceQuery
               └──▶ ES Shard N ──▶ ExternalShardKnnQuery#rewrite ──▶ 1 targeted Redis/Qdrant/Milvus/Vespa RPC for shard N ──▶ ExternalSliceQuery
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

### Build & Install

```bash
# Build plugin ZIP and verify zero third-party dependencies
./gradlew bundlePlugin verifyPluginBundle

# Install on every Elasticsearch node, then restart Elasticsearch
bin/elasticsearch-plugin install file:///path/to/build/distributions/external-knn-9.2.1.zip
```

`verifyPluginBundle` enforces that `build/distributions/external-knn-9.2.1.zip` contains only `plugin-descriptor.properties`, `entitlement-policy.yaml`, `LICENSE.txt`, `NOTICE.txt`, and the six internal module JARs (`external-knn-*.jar`).

### Security Entitlements & Network/Keystore Placement

`entitlement-policy.yaml` grants only `outbound_network` (for async TCP and HTTP/HTTPS connections). All credentials (`username`, `password`, `sentinel.*`, `api_key`) and custom TLS CA bundles (`tls.ca_cert`) live in the Elasticsearch keystore—no filesystem read or thread-management entitlements are required.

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
| `external_knn.max_worker_threads` | `64` | No | Max threads in the shared `external_knn` scaling executor pool (`4..1025`). Each active Redis provider pins 1 selector thread; at least 3 worker threads are always reserved for callbacks, DNS, and HTTP/2 (enforced dynamically against the runtime `thread_pool.external_knn.max` pool size). |

### Common Provider Settings (`external_knn.providers.<name>.*`)

Provider `<name>` must match `[a-zA-Z0-9_-]{1,64}`. Up to **32** simultaneous providers are supported per node.

| Setting | Default | Dynamic | Description |
|---|---|---|---|
| `type` | *(required)* | Yes | Backend driver type: `redis`, `qdrant`, `milvus`, or `vespa`. |
| `timeout` | `50ms` | Yes | End-to-end per-request backend timeout (`1ms..60s`). |
| `execution_mode` | `""` | Yes | Optional per-provider override (`coordinator` or `shard`); inherits global when blank. |
| `fallback_on_error` | `""` | Yes | Optional per-provider override (`true` or `false`); inherits global when blank. |

For full driver-specific settings and keystore setup, see [docs/REDIS.md](docs/REDIS.md), [docs/QDRANT.md](docs/QDRANT.md), [docs/MILVUS.md](docs/MILVUS.md), and [docs/VESPA.md](docs/VESPA.md).

### Running Redis, Qdrant, Milvus & Vespa Side-by-Side (`elasticsearch.yml`)

```yaml
external_knn.default_provider: qdrant_prod

# Provider 1: Redis coordinator scatter-gather via Sentinel auto-discovery (docs/REDIS.md)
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

# Provider 3: Qdrant standalone shards (2-hop direct scatter-gather) over HTTPS (docs/QDRANT.md)
external_knn.providers.qdrant_prod.type: qdrant
external_knn.providers.qdrant_prod.endpoints: ["https://qdrant-01:6333", "https://qdrant-02:6333", "https://qdrant-03:6333"]
external_knn.providers.qdrant_prod.scatter_gather: true
external_knn.providers.qdrant_prod.hnsw_ef: 100
external_knn.providers.qdrant_prod.timeout: 60ms
external_knn.providers.qdrant_prod.execution_mode: coordinator

# Provider 4: Milvus 2.5 cluster / standalone shards over HTTPS (docs/MILVUS.md)
external_knn.providers.milvus_prod.type: milvus
external_knn.providers.milvus_prod.endpoints: ["https://milvus-01:19530", "https://milvus-02:19530"]
external_knn.providers.milvus_prod.ef: 100
external_knn.providers.milvus_prod.consistency_level: Eventually
external_knn.providers.milvus_prod.timeout: 80ms
external_knn.providers.milvus_prod.execution_mode: coordinator

# Provider 5: Self-hosted Vespa cluster over HTTPS (docs/VESPA.md)
external_knn.providers.vespa_prod.type: vespa
external_knn.providers.vespa_prod.endpoints: ["https://vespa-c1:8443", "https://vespa-c2:8443"]
external_knn.providers.vespa_prod.http_version: http2
external_knn.providers.vespa_prod.timeout: 80ms
external_knn.providers.vespa_prod.ranking_profile: semantic_hnsw
external_knn.providers.vespa_prod.query_tensor: q_embedding
external_knn.providers.vespa_prod.execution_mode: coordinator
```

### Dynamic Provider Management & Live Keystore Reload

Providers can be hot-added, updated in-place, switched as `default_provider`, or hot-removed (`null` out dynamic settings) via `PUT /_cluster/settings` without restarting Elasticsearch. *(Note: providers defined statically in `elasticsearch.yml` can be overridden dynamically, but fully removing a static provider also requires removing its keys from `elasticsearch.yml` and restarting the node.)*

```json
PUT /_cluster/settings
{
  "persistent": {
    "external_knn.providers.milvus_canary.type": "milvus",
    "external_knn.providers.milvus_canary.endpoints": ["https://milvus-canary:19530"],
    "external_knn.providers.milvus_canary.consistency_level": "Eventually",
    "external_knn.providers.milvus_canary.timeout": "100ms",
    "external_knn.default_provider": "milvus_canary"
  }
}
```

After updating any keystore secret (`username`, `password`, `sentinel.*`, `api_key`, `tls.ca_cert`), reload live across all nodes without restart (two-phase validated so malformed secrets never poison active connections):

```bash
curl -X POST http://localhost:9200/_nodes/reload_secure_settings
```

---

## Common Elasticsearch Setup & Multi-Backend Queries

### Elasticsearch Index Mapping

All four drivers intersect against the exact same indexed `long` field (`ext_id` by default)—no `dense_vector` field is stored in Elasticsearch:

```json
PUT /catalog
{
  "settings": { "number_of_shards": 3, "number_of_replicas": 1 },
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
| `index` | Yes | — | External index (Redis), collection (Qdrant/Milvus), or schema (Vespa; also supports `"*"`). Supports `{shard_id}` in `shard` mode. |
| `field` | Yes | — | Vector field name (`annsField` in Milvus; named vector in Qdrant unless `qdrant.using_default_vector: true`). |
| `vector` | Yes | — | Query vector (`float[]`, `1..4096` finite values). |
| `id_field` | No | `"ext_id"` | Indexed `long` field in Elasticsearch (and external ID field unless driver fast-path ID extraction is enabled). |
| `k` | No | `1000` | `1..10000`. *(Vespa default `maxHits` is `400`; pass `k <= 400` or raise `maxHits` in Vespa's `default` query profile.)* |
| `target_index` | No | `null` | ES concrete index or single-target alias for coordinator-side Murmur3 shard partitioning. |
| `filter` | No | `null` (`"*"` on Redis) | Backend-native pre-filter (see driver guides). Supports `{shard_id}` in `shard` mode. |
| `metric` | No | `cosine` (Redis/Qdrant/Milvus) / omitted (Vespa) | Distance metric (`cosine`, `l2`, `ip`, `dot_product`) for Redis, Qdrant, and Milvus. Must be omitted on Vespa providers. |
| `execution_mode` | No | Provider / cluster default (`coordinator`) | Per-query `coordinator` or `shard` override. |
| `fallback_on_error` | No | Provider / cluster default (`true`) | Per-query graceful degradation (`true`) or fail-fast HTTP 500 (`false`). |
| `redis` / `qdrant` / `milvus` / `vespa` | No | `null` | At most one typed driver sub-block; must match the resolved provider's `type` (see [Redis](docs/REDIS.md#6-typed-redis-query-parameters--filter-validation), [Qdrant](docs/QDRANT.md#6-typed-qdrant-query-parameters--filter-validation), [Milvus](docs/MILVUS.md#6-typed-milvus-query-parameters--filter-validation), [Vespa](docs/VESPA.md#6-typed-vespa-query-parameters--filter-validation)). |
| `boost` / `_name` | No | `1.0` / `null` | Standard Elasticsearch query boost and named query support. |

### Combining Multiple Drivers & Modes in a Single Query

A single Elasticsearch `bool.should` query can combine clauses from different backends and execution modes (e.g., shard-local Redis + coordinator Qdrant + coordinator Milvus + coordinator Vespa):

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
            "provider": "qdrant_prod",
            "execution_mode": "coordinator",
            "index": "products",
            "field": "description_embedding",
            "vector": [0.2, 0.3, 0.4],
            "k": 100,
            "target_index": "catalog",
            "metric": "cosine",
            "qdrant": { "hnsw_ef": 100, "id_from_point_id": true }
          }
        },
        {
          "external_knn": {
            "provider": "milvus_prod",
            "execution_mode": "coordinator",
            "index": "products",
            "field": "audio_embedding",
            "vector": [0.3, 0.4, 0.5],
            "k": 100,
            "target_index": "catalog",
            "metric": "cosine",
            "milvus": { "ef": 100, "consistency_level": "Eventually", "id_from_primary_key": true }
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
            "vespa": { "ranking_profile": "image_hnsw", "query_tensor": "q_img", "id_from_match_features": true }
          }
        }
      ]
    }
  }
}
```

---

## `fallback_on_error`, Partial Degradation & Error Semantics

- **Total Backend Outage (`fallback_on_error: true`, default):**
  - *Coordinator mode:* Degrades the `external_knn` clause to `match_none` (HTTP 200 OK for lexical/other clauses), logs full diagnostics at `WARN`, and attaches sanitized headers: `X-External-Knn-Degraded: true`, `X-External-Knn-Degraded-Reason`, and RFC 7234 `Warning: 299 Elasticsearch-external-knn "..."`.
  - *Shard mode:* Degrades affected shards to `MatchNoDocsQuery`, caches `EMPTY` per `SearchExecutionContext`, disables `IndicesRequestCache` (`context.disableCache()`), logs a `WARN` on the executing data node, and records `X-External-Knn-Degraded` / `Warning` headers on the executing shard's `ThreadContext`. Request cancellations (`TaskCancelledException`) propagate immediately without falling back to `MatchNoDocsQuery`.
- **Partial Backend Degradation:** Responsive hits are returned with coordinator degradation headers (`partial backend coverage`) when enabled per driver: Redis `cluster.allow_partial_results: true`, Qdrant/Milvus `allow_partial_results: true` (under `scatter_gather: true`), and Vespa `allow_partial_coverage: true`.
- **Strict Fail-Fast Outages (`fallback_on_error: false`):** Fails with a sanitized **HTTP 500 (`INTERNAL_SERVER_ERROR`)** containing only a generic error category—never leaking internal IPs, hostnames, ports, API keys, or raw error bodies.
- **Client Query & Config Errors (Always HTTP 400):** Unknown/ambiguous `provider`, mismatched driver block, explicit `metric` on Vespa, `{shard_id}` used in `coordinator` mode, or malformed filter syntax always fail fast with HTTP 400 regardless of `fallback_on_error`.

---

## Operational Notes

- **Thread Pool Sizing (`external_knn.max_worker_threads`):** Shared across all providers (default `64`, range `4..1025`). Each active Redis provider pins 1 selector thread; at least 3 worker threads are always reserved for callbacks, DNS, and HTTP/2 drivers.
- **Cache Safety:** `ExternalSliceQuery`'s `Weight#isCacheable` always returns `false` (`IndicesQueryCache` is never polluted), and `shard` mode calls `context.disableCache()` (`IndicesRequestCache` is never poisoned across `size: 0` / `?request_cache=true`).
- **Shard Alignment Helper:** Indexing pipelines preparing 1:1 shard-aligned backends for `execution_mode: "shard"` can compute exact ES shard IDs with `ShardPartitioner.computeShardId(IndexMetadata, docId)`.
- **Clause Deduplication & Fanout Cap:** Identical `external_knn` clauses within a request share a single backend execution while preserving independent `boost` and `_name`. Up to `32` distinct clauses per search request are allowed across coordinator and shard modes combined.

---

## Adding a New Backend Driver

1. Create a new Gradle subproject `driver-<backend>/` depending only on `api project(':core')`.
2. Implement `KnnDriverFactory`, `KnnDriver`, and an immutable `Writeable` + XContent `DriverQueryOptions` value object.
3. Add `implementation project(':driver-<backend>')` to [plugin/build.gradle](plugin/build.gradle), register the factory in [ExternalKnnPlugin.java](plugin/src/main/java/org/elasticsearch/plugin/externalknn/ExternalKnnPlugin.java), add the module JAR to `verifyPluginBundle`, and add a driver guide under `docs/`.

---

## Benchmarks (`coordinator` & `shard` Modes — Production Sequential Isolated Suite)

Reproducible CPU-pinned, **sequential isolated** production benchmark comparing **Elasticsearch 9.2.1 Native (6-CPU base & 12-CPU compute-matched)**, **ES + Redis 8.4 (AOF `everysec`, `auto` filtered policy)**, **ES + Qdrant 1.13 (HTTPS/HTTP2, synchronous `?wait=true` writes)**, **ES + Milvus 2.5 (HTTPS TLS)**, and **ES + Vespa 8 (HTTPS/HTTP2)** across both **`coordinator`** and **`shard`** modes. Competitors **never run in parallel**: `./benchmark/run-benchmark.sh` boots a fresh isolated stack per configuration on exclusive CPUs (`es`: 6 CPUs; `es_matched`: 12 CPUs; each external stack: 6 ES + 6 External = 12 CPUs), runs **`250,000 × 768d FLOAT32`** on natural multi-segment ES (`M=16`, `ef_construction=100`, `ef_search=100`, `concurrency=1,16,32`, `1%` multi-predicate range filter, and **`60 writes/s` live concurrent synchronous upserts**), and merges all 6 sequential runs (**`99.4–100.0%` Recall@10**, **`max |Δscore| ≤ 1.04e-7`** across all 12 modes, zero live-write errors):

![Production Search Throughput Comparison — Coordinator vs. Shard Mode](benchmark/charts/throughput-comparison.svg)

![Production Latency Comparison (p50 & p99 ms) — Coordinator vs. Shard Mode](benchmark/charts/latency-comparison.svg)

![Production Mode Tradeoff & Elasticsearch Offload Savings](benchmark/charts/footprint-and-modes.svg)

- **ES Storage & Indexing Relief:** Offloading `250k × 768d` vectors cuts Elasticsearch disk usage by **`97.4%`** (`765.2 MiB` → `20.2 MiB`) and speeds up ES bulk indexing by **`8.2×`** vs 6-CPU ES (`76.2 s` → `9.3 s`) and **`6.5×`** vs 12-CPU ES (`60.6 s` → `9.3 s`), shared identically across all four external drivers.
- **`ES + Qdrant` (HTTPS/HTTP2, `c=32`):** **#1 external backend on tight `1%` multi-predicate + range filters (`780` QPS — `2.0×` faster than Redis, `1.03×` ES 6-CPU)** and **lowest external RAM (`872 MiB` RSS — `54%` less than Redis & Milvus)**, scaling cleanly on Pure KNN (`549` QPS), High-K (`620` QPS), Hybrid (`593` QPS), and Live Traffic (`271` QPS with synchronous `?wait=true` writes).
- **`ES + Vespa` (HTTPS/HTTP2, `c=32`):** With real TLS/HTTP2 multiplexing, Phase-1 zero-fill (`id_from_match_features: true`), and `hex` tensors at `250k × 768d`, Vespa **outperforms even compute-matched 12-CPU ES** in `coordinator` mode on **Pure KNN (`694` vs `681` QPS)**, **High-K (`689` vs `659` QPS)**, **Hybrid (`686` vs `616` QPS)**, and **Live Traffic (`371` vs `308` QPS, with less than half the tail latency: `p99 169 ms` vs `382 ms`!)**, while beating Redis `1.45×` on 1% Filtered (`568` vs `393` QPS).
- **`ES + Redis` (AOF `everysec`, `c=32`):** Fastest on unfiltered Pure KNN (`1,065` / `894` QPS), High-K (`1,062` QPS), Hybrid (`865` QPS), Hybrid Full (`520` QPS), and Live Traffic (`421` QPS, lowest live `p99` at `159 ms`), **but** requires `1.86 GiB` RAM (100% in-memory) and trails Qdrant/Milvus/Vespa on tight 1% multi-predicate range filtering (`393` QPS, `p50 79.5 ms` with RediSearch `auto` hybrid policy).
- **`ES + Milvus` (HTTPS TLS, `c=32`):** Beats Redis **`1.48×`** on tight 1% multi-predicate range filtering (`581` vs `393` QPS via `INVERTED` + `STL_SORT` indexes) and delivers `457` QPS Pure KNN / `445` QPS Hybrid on sealed HNSW, while live uncompacted growing-segment writes reduce Live Traffic throughput (`188` QPS, `p99 458 ms`; `1.87 GiB` RSS with embedded etcd).
- **Compute-Matched `ES Native (12c)` vs. Offload:** 12-CPU ES dominates 1% Filtered (`1,143` / `1,160` QPS) and `shard`-mode Hybrid (`634` / `525` / `468` QPS), but consumes `38×` more ES disk (`765.2 MiB`), indexes `6.5×` slower, and suffers a `4.0×` `p99` tail-latency spike (`96 → 382 ms`) in `coordinator` mode under `60 writes/s` due to Lucene HNSW segment refreshes and merges.

See [benchmark/README.md](benchmark/README.md) for the complete Concurrency 32, 16, and 1 tables, sequential isolation & TLS setup, compute budget disclosure, and reproduction commands.

---

## Development, Tests & Benchmarks

```bash
# Build plugin ZIP and verify exact bundle contents (zero third-party JARs)
./gradlew verifyPluginBundle

# Run module test suites (core, driver-redis, driver-qdrant, driver-milvus, driver-vespa, and ES 9.2.1 plugin tests)
./gradlew :core:test :driver-redis:test :driver-qdrant:test :driver-milvus:test :driver-vespa:test :plugin:test

# Run sequential isolated 5-engine dual-mode benchmark (1 active competitor at a time; see benchmark/README.md)
./benchmark/run-benchmark.sh

# Regenerate SVG benchmark charts from benchmark/results/latest.json
python3 benchmark/generate-charts.py
```

---

## License

Licensed under the [Apache License, Version 2.0](LICENSE.txt).
