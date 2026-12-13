# elasticsearch-external-knn

**Elasticsearch 9.2.1 Search Plugin** that offloads HNSW approximate nearest-neighbor (ANN) vector search to external vector backends through a **pluggable, zero-third-party-dependency driver architecture**.

Built-in drivers:
- **Redis / RediSearch (`type: "redis"`)** — custom non-blocking NIO `Selector` multiplexed/auto-pipelined RESP2 TCP client supporting standalone Redis, static multi-node scatter-gather, Redis Sentinel auto-discovery (`SENTINEL MASTERS` + healthy replicas), and Redis Cluster (`CLUSTER SLOTS` + Redis 8+ cluster search coordinator auto-detection).
- **Self-Hosted Vespa (`type: "vespa"`)** — non-blocking HTTP/2 multiplexed client built on JDK 21's `java.net.http.HttpClient` + streaming ES `XContentParser` supporting HTTP/TLS (including in-memory PEM CA bundles via the ES keystore), Bearer / API-key authentication, JSON array or big-endian IEEE-754 hex query tensors, `id_from_document_id`, and `root.coverage` partial degradation reporting.

---

## Architecture

The project is structured as a **4-module Gradle build** that enforces compile-time isolation between core and backend drivers while assembling into a **single zero-third-party-dependency Elasticsearch plugin ZIP** (`build/distributions/external-knn-9.2.1.zip`):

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

### Key Design Properties

- **Named Multi-Provider Registry (`external_knn.providers.<name>.*`):** Configure multiple Redis and Vespa providers simultaneously in the same Elasticsearch cluster—even inside the **same `bool.should` query**—and dynamically add, update, switch `default_provider`, or remove providers via `PUT /_cluster/settings` with zero downtime.
- **Dual Execution Modes (`coordinator` and `shard`):**
  - **`coordinator` (default):** Executes asynchronously on the coordinator node during `doRewrite(QueryRewriteContext)` (zero external I/O on data nodes), Murmur3-partitions hits via `ShardPartitioner`, and serializes compact per-shard `writeVLong` delta-encoded slices (`external_score`) to data shards.
  - **`shard` (1-hop shard-local):** Skips coordinator backend I/O and executes lazily inside `ExternalShardKnnQuery#rewrite(IndexSearcher)` on each ES data shard (guaranteeing **exactly 1 backend RPC per shard**, zero duplicate calls during `FetchPhase`, and `context.disableCache()` to prevent `IndicesRequestCache` poisoning). Supports deterministic `endpoints[shard_id % N]` routing, `{shard_id}` index/schema templates, and `{shard_id}` pre-filter templates.
- **Zero-Allocation Lucene Scoring:** `ExternalSliceQuery` intersects sorted non-negative `long` `ext_id` slices directly with Lucene's BKD tree (`PointValues.intersect`), supports Block-Max WAND (`advanceShallow` / `getMaxScore`), and always marks `Weight#isCacheable = false`.
- **Fail-Fast Validation vs. Graceful Outage Degradation:** Client query/config mistakes (unknown provider, mismatched `"redis"`/`"vespa"` block, explicit `metric` on Vespa, invalid YQL/RediSearch filter) fail fast with **HTTP 400** even when `fallback_on_error: true`. Transient network, timeout, saturation, or backend protocol outages either degrade gracefully to `match_none` (in `coordinator` mode, attaching RFC 7234 `Warning`, `X-External-Knn-Degraded: true`, and `X-External-Knn-Degraded-Reason` headers; in `shard` mode, logging warnings on executing data nodes) or fail with a sanitized **HTTP 500** (`fallback_on_error: false`) without leaking internal endpoints or secrets.

---

## Requirements & Installation

- **Elasticsearch:** `9.2.1`
- **JDK:** Java 21+ (tested on JDK 21 and 25)
- **Elasticsearch Index Mapping:** Indexed `long` field matching external document IDs (default: `ext_id`), no `dense_vector` field required on ES shards.

### Build & Install

```bash
./gradlew bundlePlugin verifyPluginBundle
bin/elasticsearch-plugin install file:///path/to/build/distributions/external-knn-9.2.1.zip
```

`entitlement-policy.yaml` requests only `outbound_network` (Redis TCP / Vespa HTTP/2). All TLS CA certificates and API keys live in the Elasticsearch keystore—no filesystem read or thread-management entitlements are required.

> **Network & Keystore Placement:** In `coordinator` mode, coordinator nodes need egress and keystore credentials for external backends. In `shard` mode, data nodes hosting target shards also require egress and matching keystore credentials.

---

## Configuration

### Global Settings (`elasticsearch.yml` or `PUT /_cluster/settings`)

| Setting | Default | Dynamic | Description |
|---|---|---|---|
| `external_knn.default_provider` | `""` | Yes | Default provider when omitted in queries. If blank and exactly one provider is configured, that sole provider is auto-selected. |
| `external_knn.execution_mode` | `coordinator` | Yes | Global default placement mode: `coordinator` or `shard`. |
| `external_knn.fallback_on_error` | `true` | Yes | Degrade to `match_none` with warning headers on backend outages (`true`) or fail with HTTP 500 (`false`). |
| `external_knn.max_worker_threads` | `64` | No | Max threads in the shared `external_knn` scaling executor pool (`4..1025`). |

### Common Provider Settings (`external_knn.providers.<name>.*`)

| Setting | Default | Dynamic | Description |
|---|---|---|---|
| `type` | *(required)* | Yes | Backend driver type: `redis` or `vespa`. |
| `timeout` | `50ms` | Yes | Per-request backend timeout (`1ms..60s`). |
| `execution_mode` | `""` | Yes | Optional per-provider override (`coordinator` or `shard`). |
| `fallback_on_error` | `""` | Yes | Optional per-provider override (`true` or `false`). |

### Redis Driver Settings (`type: redis`)

| Setting | Default | Scope | Description |
|---|---|---|---|
| `host` / `port` | `127.0.0.1` / `6379` | Dynamic | Single Redis endpoint when `nodes` is empty. |
| `nodes` | `[]` | Dynamic | List of `host:port` (or `[ipv6]:port`) endpoints for static scatter-gather, Cluster seeds, or shard-aligned routing (`nodes[shard_id % N]`). |
| `username` / `password` | *(keystore)* | Reloadable | Redis ACL credentials stored in the Elasticsearch keystore. |
| `max_connections` | `16` | Node | Max pooled connections per endpoint (`1..1024`). |
| `channels_per_node` | `2` | Node | Multiplexed/auto-pipelined TCP channels per endpoint (`1..32`). |
| `max_in_flight_per_channel` | `128` | Node | Max pipelined in-flight commands per channel (`1..4096`). |
| `cluster.enabled` | `false` | Dynamic | Enables `CLUSTER SLOTS` discovery + Redis 8+ built-in cluster search auto-detection (`MODULE LIST`). Mutually exclusive with `sentinel.enabled`. |
| `cluster.topology_refresh_interval` | `30s` | Dynamic | Topology cache TTL for Cluster and Sentinel modes. |
| `cluster.allow_partial_results` | `true` | Dynamic | Gather partial shard results with degradation headers if a subset of Redis shards fail. |
| `cluster.read_from` | `master` | Dynamic | Per-shard read preference: `master`, `replica_preferred`, `any`, or `replica_only`. |
| `sentinel.enabled` | `false` | Dynamic | Enables Redis Sentinel HA discovery. When both `sentinel.master` and `sentinel.masters` are empty, auto-discovers all monitored shard masters via `SENTINEL MASTERS`. |
| `sentinel.master` / `sentinel.masters` | `""` / `[]` | Dynamic | Explicit Sentinel master name(s). |
| `sentinel.nodes` | `[]` | Dynamic | Sentinel `host:port` endpoints. |
| `sentinel.username` / `sentinel.password` | *(keystore)* | Reloadable | Separate Sentinel ACL credentials in the Elasticsearch keystore. |

### Vespa Driver Settings (`type: vespa`)

| Setting | Default | Scope | Description |
|---|---|---|---|
| `endpoints` | `["http://127.0.0.1:8080"]` | Dynamic | Vespa stateless container HTTP/HTTPS base URLs (`http://host:port` or `https://host:port[/prefix]`). Round-robined with failover in `coordinator` mode; indexed by `endpoints[shard_id % N]` in `shard` mode. |
| `http_version` | `http2` | Dynamic | HTTP protocol version: `http2` (multiplexed) or `http1_1`. |
| `connect_timeout` | `2s` | Dynamic | TCP/TLS connect timeout (`100ms..60s`). |
| `max_concurrent_requests` | `256` | Dynamic | Max concurrent in-flight HTTP requests before backpressure rejection (`1..4096`). |
| `ranking_profile` | `""` | Dynamic | Default Vespa `ranking.profile`. |
| `query_tensor` | `q` | Dynamic | Default query tensor input name used in `nearestNeighbor(<field>,<query_tensor>)` and `input.query(<query_tensor>)`. |
| `summary` | `""` | Dynamic | Optional default `presentation.summary` (e.g. a minimal ID-only summary). |
| `allow_partial_coverage` | `true` | Dynamic | Surface `root.coverage` degradation (`coverage < 100` or `degraded` flags) via warning headers (`true`) or fail (`false`). |
| `score_mode` | `clamp_zero` | Dynamic | Relevance normalization to Lucene-safe finite non-negative floats: `clamp_zero`, `sigmoid`, or `positive_shift`. |
| `vector_encoding` | `array` | Dynamic | Query tensor encoding: `array` (`[0.1, 0.2, ...]`, works with all Vespa tensor cell types) or `hex` (big-endian IEEE-754 32-bit float hex string, 8 chars/dim, for `tensor<float>`). |
| `target_hits_mode` | `target_hits` | Dynamic | YQL annotation: `target_hits` (all Vespa 8.x) or `total_target_hits` (Vespa 8.211+). |
| `auth_header` / `auth_scheme` | `Authorization` / `Bearer` | Dynamic | Header and scheme prefix for `api_key` (set `auth_scheme: ""` for raw headers like `X-Api-Key`). |
| `api_key` | *(keystore)* | Reloadable | Bearer token or API key stored in the Elasticsearch keystore. |
| `tls.ca_cert` | *(keystore)* | Reloadable | Optional PEM-encoded X.509 CA certificate bundle stored in the Elasticsearch keystore for self-hosted HTTPS Vespa. |

### Example Multi-Provider `elasticsearch.yml`

```yaml
external_knn.default_provider: vespa_prod

# Provider 1: Redis standalone shards (1:1 aligned with ES shards, shard-local execution)
external_knn.providers.redis_fast.type: redis
external_knn.providers.redis_fast.nodes: ["redis-01:6379", "redis-02:6379", "redis-03:6379"]
external_knn.providers.redis_fast.timeout: 50ms
external_knn.providers.redis_fast.execution_mode: shard

# Provider 2: Self-hosted Vespa cluster over HTTPS + Bearer token (coordinator execution)
external_knn.providers.vespa_prod.type: vespa
external_knn.providers.vespa_prod.endpoints: ["https://vespa-c1:8443", "https://vespa-c2:8443"]
external_knn.providers.vespa_prod.http_version: http2
external_knn.providers.vespa_prod.timeout: 80ms
external_knn.providers.vespa_prod.ranking_profile: semantic_hnsw
external_knn.providers.vespa_prod.query_tensor: q_embedding
external_knn.providers.vespa_prod.execution_mode: coordinator
```

Store secrets in the Elasticsearch keystore (and hot-reload anytime via `POST /_nodes/reload_secure_settings`):

```bash
bin/elasticsearch-keystore add external_knn.providers.vespa_prod.api_key
bin/elasticsearch-keystore add-file external_knn.providers.vespa_prod.tls.ca_cert /path/to/vespa-ca.pem
bin/elasticsearch-keystore add external_knn.providers.redis_fast.password
```

---

## Query DSL

### Common Fields

- `provider` *(optional)*: Named provider from `external_knn.providers.<name>.*` (defaults to `external_knn.default_provider` or sole configured provider).
- `index` *(required)*: External index/schema name (supports `{shard_id}` template in `shard` mode; Vespa also supports `"*"` for `from sources *`).
- `field` *(required)*: Vector field name in the external backend.
- `vector` *(required)*: Query vector (`float[]`, `1..4096` finite dimensions).
- `id_field` *(optional, default `ext_id`)*: Indexed `long` field in Elasticsearch (and document field in Redis/Vespa unless key/URI extraction is enabled).
- `k` *(optional, default `1000`, `1..10000`)*: Number of nearest neighbors to retrieve. *(Note for Vespa: Vespa's default query profile caps `maxHits` at `400`; pass an explicit `k <= 400` or raise `maxHits` in your Vespa `default` query profile when requesting larger `k`.)*
- `target_index` *(optional)*: ES index or single-target alias used for coordinator-side Murmur3 shard partitioning.
- `filter` *(optional)*: Backend-native pre-filter (RediSearch syntax for Redis; YQL `where` predicate for Vespa). Supports `{shard_id}` in `shard` mode.
- `metric` *(optional, Redis only)*: `cosine` (default), `l2`, `ip`, or `dot_product`. Omit for Vespa (Vespa computes similarity via its schema distance-metric and rank profile).
- `execution_mode` *(optional)*: Per-query `coordinator` or `shard` override.
- `fallback_on_error` *(optional)*: Per-query `true` or `false` override.
- `redis` / `vespa` *(optional, mutually exclusive)*: Strongly-typed driver option block validated at parse time.

### Vespa Hybrid Search (`coordinator` mode)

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
            "index": "products",
            "field": "embedding",
            "vector": [0.1, 0.2, 0.3],
            "k": 100,
            "target_index": "catalog",
            "filter": "in_stock = true and category contains 'audio'",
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
      ]
    }
  }
}
```

### Vespa 1-Hop Shard-Local Search (`shard` mode)

Works with **all three** shard-alignment layouts:
1. Shard-aligned Vespa clusters (`endpoints[shard_id % N]`)
2. Per-shard Vespa schemas (`"index": "products_shard_{shard_id}"`)
3. Shared Vespa cluster with a shard attribute filter (`"filter": "es_shard_id = {shard_id} and in_stock = true"`)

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
            "filter": "es_shard_id = {shard_id} and in_stock = true"
          }
        }
      ]
    }
  }
}
```

### Redis 1-Hop Shard-Local Search (`shard` mode)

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
            "filter": "@category:{audio}",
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

## Adding a New Backend Driver

1. Create a new Gradle subproject `driver-<backend>/` depending only on `api project(':core')`.
2. Implement:
   - `KnnDriverFactory` (registers affix settings under `external_knn.providers.<name>.*`, validates config, creates drivers, parses/reads typed options)
   - `KnnDriver` (implements async `searchGlobal`, `searchShard`, `validateRequest`, `updateDynamicSettings`, `reloadCredentials`, `close`)
   - `DriverQueryOptions` (immutable `Writeable` + XContent value object for `"<backend>": { ... }`)
3. Add `implementation project(':driver-<backend>')` to `plugin/build.gradle`, register the factory in `ExternalKnnPlugin`, and add the module JAR to `verifyPluginBundle`.

---

## Development & Verification

```bash
# Build plugin ZIP and verify exact bundle contents (zero third-party JARs)
./gradlew verifyPluginBundle

# Run targeted module tests
./gradlew :core:test :driver-redis:test :driver-vespa:test :plugin:test

# Run full local 3-ES + 3-Redis Docker Compose benchmark (see benchmark/README.md)
./benchmark/run-benchmark.sh
```

---

## License

Licensed under the [Apache License, Version 2.0](LICENSE.txt).
