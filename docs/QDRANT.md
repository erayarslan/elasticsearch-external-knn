# Qdrant Driver Guide (`type: "qdrant"`)

> Back to [README](../README.md) · [Architecture](ARCHITECTURE.md) · [Configuration](CONFIGURATION.md) · [Query Reference](QUERY_REFERENCE.md) · Drivers: [Redis](REDIS.md) · [Milvus](MILVUS.md) · [Vespa](VESPA.md) · [Benchmarks](../benchmark/README.md)

Zero-dependency non-blocking HTTP/2 multiplexed driver built on JDK 21's `java.net.http.HttpClient` + streaming Elasticsearch `XContentParser` targeting Qdrant's unified Query API (`POST /collections/{collection}/points/query`). Supports both native distributed Qdrant clusters (`scatter_gather: false`) and direct 2-hop standalone shard scatter-gather (`scatter_gather: true`), API-key / TLS PEM keystore auth, zero-payload `u64` point IDs (`id_from_point_id`), `{shard_id}` shard keys, and exact Elasticsearch score conversion.

---

## 1. Authentication & TLS Security (Keystore)

Store optional Qdrant API keys and custom self-hosted PEM CA certificates directly in the Elasticsearch keystore (zero filesystem read entitlements, hot-reloadable via `POST /_nodes/reload_secure_settings`):

```bash
# Qdrant API key (sent by default as HTTP header `api-key: <key>`)
bin/elasticsearch-keystore add external_knn.providers.qdrant_prod.api_key

# Optional PEM-encoded X.509 CA certificate (or bundle) for self-hosted HTTPS Qdrant
bin/elasticsearch-keystore add-file external_knn.providers.qdrant_prod.tls.ca_cert /path/to/qdrant-ca.pem
```

- By default, `api_key` is sent as `api-key: <key>` (`auth_header: "api-key"`, `auth_scheme: ""`).
- To send a Bearer token instead (for example behind a reverse proxy or Qdrant JWT RBAC), set `auth_header: "Authorization"` and `auth_scheme: "Bearer"`.
- Restricted HTTP/1.1 & RFC 9113 HTTP/2 headers (`Host`, `Connection`, `Content-Length`, `Expect`, `Upgrade`, `Content-Type`, `Accept`, `Transfer-Encoding`, `Date`, `Keep-Alive`, `Proxy-Connection`, `TE`) are rejected at validation time.
- Configuring `api_key` with any plaintext `http://` endpoint emits an operator `WARN` log; prefer `https://` in production.

---

## 2. Topologies & Deployment Modes

### A. Sharded Standalone Qdrant Nodes (`scatter_gather: true`, Recommended for Lowest Latency)

Independent standalone Qdrant shards coordinated directly by the plugin's async non-blocking scatter-gather + min-heap top-`k` merge (**2 network hops total**, eliminating Qdrant's internal cluster forward hop):

```yaml
external_knn.providers.qdrant_sharded.type: qdrant
external_knn.providers.qdrant_sharded.endpoints: ["http://qdrant-1:6333", "http://qdrant-2:6333", "http://qdrant-3:6333"]
external_knn.providers.qdrant_sharded.scatter_gather: true
external_knn.providers.qdrant_sharded.allow_partial_results: true
external_knn.providers.qdrant_sharded.hnsw_ef: 100
external_knn.providers.qdrant_sharded.id_from_point_id: true
external_knn.providers.qdrant_sharded.timeout: 60ms
```

### B. Native Distributed Qdrant Cluster (`scatter_gather: false`, Default)

When Qdrant manages its own distributed Raft cluster (`cluster.enabled: true` in Qdrant), leave `scatter_gather: false`. The ES coordinator sends **1 HTTP/2 `POST /collections/{collection}/points/query`** round-robined across configured Qdrant peers with automatic single-hop failover on transient network errors, `HttpConnectTimeoutException`, or HTTP `502`/`503`/`504`:

```yaml
external_knn.providers.qdrant_cluster.type: qdrant
external_knn.providers.qdrant_cluster.endpoints: ["https://qdrant-1:6333", "https://qdrant-2:6333", "https://qdrant-3:6333"]
external_knn.providers.qdrant_cluster.http_version: http2
external_knn.providers.qdrant_cluster.scatter_gather: false
external_knn.providers.qdrant_cluster.consistency: majority
external_knn.providers.qdrant_cluster.timeout: 80ms
```

### C. Single Self-Hosted Qdrant Endpoint

```yaml
external_knn.providers.qdrant_local.type: qdrant
external_knn.providers.qdrant_local.endpoints: ["http://127.0.0.1:6333"]
external_knn.providers.qdrant_local.timeout: 60ms
```

### D. Shard-Aligned Qdrant Topologies (`shard` Mode, 1-Hop)

In `execution_mode: "shard"`, each ES shard `s` executes **1 targeted Qdrant RPC** directly to `endpoints[s % N]` (zero cross-shard scatter-gather, zero cross-shard failover spillover) supporting all three layouts:
1. **1:1 standalone Qdrant shards:** `endpoints: ["http://qdrant-1:6333", "http://qdrant-2:6333", "http://qdrant-3:6333"]` populated with Murmur3 ES shard routing (`ShardPartitioner.computeShardId`)
2. **Per-shard Qdrant collections:** `"index": "products_shard_{shard_id}"`
3. **Custom Qdrant shard keys or payload shard filter:** `"qdrant": { "shard_key": "shard_{shard_id}" }` (native Qdrant custom sharding) or `"filter": "{\"must\":[{\"key\":\"es_shard_id\",\"match\":{\"value\":{shard_id}}}]}"`

> **Local Top-`k` Semantics:** In `shard` mode, each of the `N` ES shards retrieves up to **`k` local hits** from its aligned Qdrant shard/collection/slice (up to `N × k` total candidates across the index, matching Elasticsearch's query-DSL `knn` inside `bool.should`), whereas `coordinator` mode gathers a single **global top-`k`** (`<= k` total hits across the index, matching top-level Elasticsearch `knn`). See [Global vs. Per-Shard Local Top-`k`](ARCHITECTURE.md#global-top-k-coordinator-vs-per-shard-local-top-k-shard).

---

## 3. Complete Qdrant Settings Reference (`external_knn.providers.<name>.*`)

| Setting | Default | Scope | Description |
|---|---|---|---|
| `endpoints` | `["http://127.0.0.1:6333"]` | Dynamic | Qdrant REST HTTP/HTTPS base URLs (`1..256`, normalized & deduplicated). Round-robin + failover when `scatter_gather: false`; parallel fanout when `scatter_gather: true`; `endpoints[shard_id % N]` in `shard` mode. |
| `http_version` | `http2` | Dynamic | HTTP protocol version: `http2` (ALPN-multiplexed over `https://`; automatically uses keep-alive HTTP/1.1 on plaintext `http://` POSTs to avoid JDK `Upgrade: h2c` fallback overhead) or `http1_1`. |
| `connect_timeout` | `2s` | Dynamic | TCP/TLS connect timeout (`100ms..60s`). |
| `max_concurrent_requests` | `256` | Dynamic | Bounded in-flight concurrency backpressure limit (`1..4096`; must be `>= endpoints.size()` when `scatter_gather: true`). |
| `scatter_gather` | `false` | Dynamic | `false` for native distributed Qdrant cluster routing (1 RPC round-robin + failover); `true` for plugin-side async scatter-gather across independent standalone Qdrant shards. |
| `allow_partial_results` | `true` | Dynamic | When `scatter_gather: true`, gather partial shard results with degradation headers when a subset of shards fail (`true`) or fail the clause (`false`). |
| `hnsw_ef` | `0` *(collection default)* | Dynamic | Default `params.hnsw_ef` HNSW search width (`0..100000`, `0` omits `hnsw_ef`). |
| `exact` | `false` | Dynamic | Default `params.exact` (`true` forces exact brute-force scan instead of HNSW). |
| `indexed_only` | `false` | Dynamic | Default `params.indexed_only` (`true` skips unindexed segments during search). |
| `id_from_point_id` | `true` | Dynamic | Extract ES `ext_id` directly from Qdrant's native integer `u64` point `id` (`with_payload: false, with_vector: false`, zero payload disk I/O). Set `false` to fetch `with_payload: {"include": ["<id_field>"]}` and read `payload.<id_field>` (supports nested dotted paths like `meta.ext_id`; required when Qdrant point IDs are UUIDs). |
| `consistency` | `""` | Dynamic | Optional default Qdrant read consistency query param (`majority`, `quorum`, `all`, or positive integer `1..100`). |
| `auth_header` / `auth_scheme` | `api-key` / `""` | Dynamic | Auth HTTP header name and optional prefix (e.g. `Authorization` / `Bearer`). |
| `api_key` | *(keystore)* | Reloadable | Qdrant API key or JWT Bearer token. |
| `tls.ca_cert` | *(keystore)* | Reloadable | Optional PEM-encoded X.509 CA certificate(s) loaded into an in-memory `SSLContext`. |

Common provider settings (`type`, `timeout`, `execution_mode`, `fallback_on_error`) are documented in [Configuration & Operations](CONFIGURATION.md#common-provider-settings).

---

## 4. Backend Schema / Index Setup (Qdrant Collection & Payload Indexes)

Create a Qdrant collection with named vector `embedding` (`on_disk: false` for in-memory HNSW), matching `m` / `ef_construct`, and keyword/integer payload indexes on any fields used in pre-filters:

```bash
# 1. Create collection with named vector "embedding"
curl -X PUT "http://127.0.0.1:6333/collections/products" \
  -H "Content-Type: application/json" \
  -d '{
    "vectors": {
      "embedding": { "size": 384, "distance": "Cosine", "on_disk": false }
    },
    "hnsw_config": { "m": 16, "ef_construct": 200, "on_disk": false },
    "optimizers_config": { "default_segment_number": 1 },
    "on_disk_payload": false
  }'

# 2. Create payload indexes for fast filtered HNSW
curl -X PUT "http://127.0.0.1:6333/collections/products/index?wait=true" \
  -H "Content-Type: application/json" \
  -d '{"field_name": "category", "field_schema": "keyword"}'

# 3. Upsert points using native integer u64 IDs matching ES ext_id (for id_from_point_id: true)
curl -X PUT "http://127.0.0.1:6333/collections/products/points?wait=true" \
  -H "Content-Type: application/json" \
  -d '{
    "points": [
      { "id": 42, "vector": { "embedding": [0.1, 0.2, 0.3] }, "payload": { "ext_id": 42, "category": "audio", "in_stock": true } }
    ]
  }'
```

When using native integer `u64` point IDs (`id_from_point_id: true`, default), the plugin sends `"with_payload": false, "with_vector": false`, returning minimal `{ "id": 42, "score": 0.96 }` hits with zero payload reads. If your collection uses UUID point IDs, set `"qdrant": { "id_from_point_id": false }` so the plugin requests `"with_payload": { "include": ["ext_id"] }` and traverses `payload.<id_field>` (including nested dotted paths such as `meta.ext_id`).

---

## 5. Qdrant Query Examples

### Pure Vector Search (`coordinator` mode)

```json
GET /catalog/_search
{
  "size": 10,
  "query": {
    "external_knn": {
      "provider": "qdrant_prod",
      "index": "products",
      "field": "embedding",
      "vector": [0.1, 0.2, 0.3],
      "id_field": "ext_id",
      "k": 100,
      "target_index": "catalog",
      "metric": "cosine",
      "qdrant": {
        "hnsw_ef": 128,
        "id_from_point_id": true
      }
    }
  }
}
```

### Hybrid Search (`coordinator` mode) with Qdrant JSON Pre-Filter, Aggregations & `rescore`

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
            "execution_mode": "coordinator",
            "index": "products",
            "field": "embedding",
            "vector": [0.1, 0.2, 0.3],
            "id_field": "ext_id",
            "k": 100,
            "target_index": "catalog",
            "metric": "cosine",
            "filter": "{\"must\":[{\"key\":\"category\",\"match\":{\"value\":\"audio\"}},{\"key\":\"in_stock\",\"match\":{\"value\":true}}]}",
            "boost": 2.0,
            "qdrant": {
              "hnsw_ef": 128,
              "id_from_point_id": true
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
            "provider": "qdrant_prod",
            "execution_mode": "shard",
            "index": "products",
            "field": "embedding",
            "vector": [0.1, 0.2, 0.3],
            "k": 100,
            "metric": "cosine",
            "filter": "{\"must\":[{\"key\":\"category\",\"match\":{\"value\":\"audio\"}}]}",
            "qdrant": {
              "hnsw_ef": 128,
              "shard_key": "shard_{shard_id}",
              "id_from_point_id": true
            }
          }
        }
      ]
    }
  }
}
```

---

## 6. Typed `"qdrant"` Query Parameters & Filter Validation

| Parameter | Type | Default | Description |
|---|---|---|---|
| `qdrant.hnsw_ef` | `int` | *(provider/collection default)* | Per-query `params.hnsw_ef` HNSW search width (`1..100000`). |
| `qdrant.exact` | `boolean` | *(provider default `false`)* | Sets `params.exact` (`true` = exact brute-force scan). |
| `qdrant.indexed_only` | `boolean` | *(provider default `false`)* | Sets `params.indexed_only` (`true` = search indexed HNSW segments only). |
| `qdrant.score_threshold` | `float` | `null` | Qdrant `score_threshold` cutoff applied in Qdrant's raw distance/score space prior to ES score conversion. |
| `qdrant.shard_key` | `string` | `null` | Routes search to a custom Qdrant `shard_key`. Supports `{shard_id}` template substitution in `shard` mode. |
| `qdrant.id_from_point_id` | `boolean` | *(provider default `true`)* | `true`: extract ES `ext_id` directly from integer `u64` point `id` (`with_payload: false`); `false`: fetch `with_payload: {"include": [id_field]}` and parse `payload.<id_field>` (supports dotted nested paths). |
| `qdrant.using_default_vector` | `boolean` | `false` | Set `true` for Qdrant collections defined with a single unnamed default vector (omits `"using": "<field>"` from `/points/query`). |
| `qdrant.consistency` | `string` or `int` | *(provider default)* | Per-query read consistency override: `majority`, `quorum`, `all`, or positive integer (`1..100`). |

Qdrant `filter` validation strictly parses the JSON string as a single top-level JSON object (no trailing tokens, max length `4096`, max nesting depth `16`, max `2048` tokens, finite numeric literals only, no control characters; HTTP 400 on malformed JSON). Collection and field identifiers match `[a-zA-Z0-9._-]` (up to `256` chars, rejecting `"."`/`".."`).

---

## 7. Scoring Semantics & Elasticsearch KNN Score Equivalence

Qdrant returns raw distance/similarity scores (`Cosine` returns raw $\cos(q, v) \in [-1, 1]$, `Euclid` returns unsquared $\|q - v\|$, and `Dot` returns $q \cdot v$). The Qdrant driver converts raw scores via `metric` to match Elasticsearch / Lucene `VectorSimilarityFunction` scores identically (finite, `>= 0`):

| `metric` | Aliases | Qdrant Collection `distance` | Qdrant Raw Score `s` | Lucene Similarity Score |
|---|---|---|---|---|
| `cosine` *(default)* | — | `Cosine` | `cos(q, v)` (`[-1, 1]`) | `max(0, min(1, (1 + s) / 2))` |
| `l2` | `l2_norm`, `euclidean` | `Euclid` | `\|\|q - v\|\|` (unsquared) | `1 / (1 + s * s)` |
| `ip` | `max_inner_product` | `Dot` | `q · v` | `s >= 0 ? s + 1 : 1 / (1 - s)` (`VectorUtil.scaleMaxInnerProductScore`) |
| `dot_product` | — | `Dot` (unit vectors) | `q · v` | `max(0, min(1, (1 + s) / 2))` |

---

## 8. Driver-Specific Operational Notes

- **Backpressure & Response Caps:** `max_concurrent_requests` bounds in-flight HTTP requests per provider before failing fast with `QdrantSaturatedException`. Response bodies are streamed non-blockingly with a 16 MiB cap on 2xx responses (4 KiB on non-2xx error snippets) and cancelled end-to-end by ES's `ThreadPool.scheduler()` if headers or body exceed `timeout`.
- **Partial Shard Degradation:** When `scatter_gather: true` and `allow_partial_results: true` (default), if a subset of standalone Qdrant shards time out or fail, responsive shard hits are merged into top-`k` and coordinator degradation headers are emitted (`partial backend coverage`). Set `allow_partial_results: false` to fail on any shard error.
- **Lowest-Overhead ID Extraction:** Keep `id_from_point_id: true` (default) with integer `u64` point IDs matching ES `ext_id` to skip payload disk I/O completely (`with_payload: false`).
