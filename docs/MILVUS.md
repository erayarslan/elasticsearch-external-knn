# Milvus Driver Guide (`type: "milvus"`)

> Back to [README](../README.md) · [Architecture](ARCHITECTURE.md) · [Configuration](CONFIGURATION.md) · [Query Reference](QUERY_REFERENCE.md) · Drivers: [Redis](REDIS.md) · [Qdrant](QDRANT.md) · [Vespa](VESPA.md) · [Benchmarks](../benchmark/README.md)

Zero-dependency non-blocking HTTP/2 multiplexed driver built on JDK 21's `java.net.http.HttpClient` + streaming Elasticsearch `XContentParser` targeting Milvus 2.4+/2.5+ v2 REST (`POST /v2/vectordb/entities/search`). Supports both native distributed Milvus / Zilliz Cloud clusters (`scatter_gather: false`) and direct 2-hop standalone shard scatter-gather (`scatter_gather: true`), Bearer token / TLS PEM keystore auth, zero-scalar-fetch `Int64` primary keys (`id_from_primary_key`), `{shard_id}` partition templates, `consistency_level` control, and exact Elasticsearch score conversion.

---

## 1. Authentication & TLS Security (Keystore)

Store optional Milvus Bearer tokens (`user:password` or Zilliz Cloud API keys) and custom self-hosted PEM CA certificates directly in the Elasticsearch keystore (zero filesystem read entitlements, hot-reloadable via `POST /_nodes/reload_secure_settings`):

```bash
# Milvus auth token (e.g. "root:Milvus" or Zilliz Cloud API key, sent as `Authorization: Bearer <key>`)
bin/elasticsearch-keystore add external_knn.providers.milvus_prod.api_key

# Optional PEM-encoded X.509 CA certificate (or bundle) for self-hosted HTTPS Milvus
bin/elasticsearch-keystore add-file external_knn.providers.milvus_prod.tls.ca_cert /path/to/milvus-ca.pem
```

- By default, `api_key` is sent as `Authorization: Bearer <key>` (`auth_header: "Authorization"`, `auth_scheme: "Bearer"`).
- For custom auth headers, override `auth_header` and `auth_scheme`.
- Restricted HTTP/1.1 & RFC 9113 HTTP/2 headers (`Host`, `Connection`, `Content-Length`, `Expect`, `Upgrade`, `Content-Type`, `Accept`, `Transfer-Encoding`, `Date`, `Keep-Alive`, `Proxy-Connection`, `TE`) are rejected at validation time.
- Configuring `api_key` with any plaintext `http://` endpoint emits an operator `WARN` log; prefer `https://` in production.

---

## 2. Topologies & Deployment Modes

### A. Sharded Standalone Milvus Nodes (`scatter_gather: true`, 2-Hop Direct Scatter-Gather)

Independent standalone Milvus 2.4+/2.5+ nodes coordinated directly by the plugin's async non-blocking scatter-gather + min-heap top-`k` merge (**2 network hops total**):

```yaml
external_knn.providers.milvus_sharded.type: milvus
external_knn.providers.milvus_sharded.endpoints: ["http://milvus-1:19530", "http://milvus-2:19530", "http://milvus-3:19530"]
external_knn.providers.milvus_sharded.scatter_gather: true
external_knn.providers.milvus_sharded.allow_partial_results: true
external_knn.providers.milvus_sharded.ef: 100
external_knn.providers.milvus_sharded.consistency_level: Eventually
external_knn.providers.milvus_sharded.id_from_primary_key: true
external_knn.providers.milvus_sharded.timeout: 80ms
```

### B. Native Distributed Milvus Cluster or Zilliz Cloud (`scatter_gather: false`, Default)

When Milvus manages its own distributed QueryNode cluster (or Zilliz Cloud serverless/dedicated), leave `scatter_gather: false`. The ES coordinator sends **1 HTTP/2 `POST /v2/vectordb/entities/search`** round-robined across configured Milvus Proxy endpoints with automatic single-hop failover on transient network errors, `HttpConnectTimeoutException`, or HTTP `502`/`503`/`504`:

```yaml
external_knn.providers.milvus_cluster.type: milvus
external_knn.providers.milvus_cluster.endpoints: ["https://milvus-proxy-1:19530", "https://milvus-proxy-2:19530"]
external_knn.providers.milvus_cluster.http_version: http2
external_knn.providers.milvus_cluster.scatter_gather: false
external_knn.providers.milvus_cluster.db_name: default
external_knn.providers.milvus_cluster.consistency_level: Bounded
external_knn.providers.milvus_cluster.timeout: 100ms
```

### C. Single Self-Hosted Milvus Standalone Endpoint

```yaml
external_knn.providers.milvus_local.type: milvus
external_knn.providers.milvus_local.endpoints: ["http://127.0.0.1:19530"]
external_knn.providers.milvus_local.consistency_level: Eventually
external_knn.providers.milvus_local.timeout: 80ms
```

### D. Shard-Aligned Milvus Topologies (`shard` Mode, 1-Hop)

In `execution_mode: "shard"`, each ES shard `s` executes **1 targeted Milvus RPC** directly to `endpoints[s % N]` (zero cross-shard scatter-gather, zero cross-shard failover spillover) supporting all three layouts:
1. **1:1 standalone Milvus shards:** `endpoints: ["http://milvus-1:19530", "http://milvus-2:19530", "http://milvus-3:19530"]` populated with Murmur3 ES shard routing (`ShardPartitioner.computeShardId`)
2. **Per-shard Milvus collections:** `"index": "products_shard_{shard_id}"`
3. **Per-shard Milvus partitions or scalar shard filter:** `"milvus": { "partition_names": ["shard_{shard_id}"] }` or `"filter": "es_shard_id == {shard_id} and category == \"audio\""`

> **Local Top-`k` Semantics:** In `shard` mode, each of the `N` ES shards retrieves up to **`k` local hits** from its aligned Milvus shard/collection/partition/slice (up to `N × k` total candidates across the index, matching Elasticsearch's query-DSL `knn` inside `bool.should`), whereas `coordinator` mode gathers a single **global top-`k`** (`<= k` total hits across the index, matching top-level Elasticsearch `knn`). See [Global vs. Per-Shard Local Top-`k`](ARCHITECTURE.md#global-top-k-coordinator-vs-per-shard-local-top-k-shard).

---

## 3. Complete Milvus Settings Reference (`external_knn.providers.<name>.*`)

| Setting | Default | Scope | Description |
|---|---|---|---|
| `endpoints` | `["http://127.0.0.1:19530"]` | Dynamic | Milvus v2 REST HTTP/HTTPS base URLs (`1..256`, normalized & deduplicated). Round-robin + failover when `scatter_gather: false`; parallel fanout when `scatter_gather: true`; `endpoints[shard_id % N]` in `shard` mode. |
| `http_version` | `http2` | Dynamic | HTTP protocol version: `http2` (ALPN-multiplexed over `https://`; automatically uses keep-alive HTTP/1.1 on plaintext `http://` POSTs to avoid JDK `Upgrade: h2c` fallback overhead) or `http1_1`. |
| `connect_timeout` | `2s` | Dynamic | TCP/TLS connect timeout (`100ms..60s`). |
| `max_concurrent_requests` | `256` | Dynamic | Bounded in-flight concurrency backpressure limit (`1..4096`; must be `>= endpoints.size()` when `scatter_gather: true`). |
| `scatter_gather` | `false` | Dynamic | `false` for native distributed Milvus / Zilliz Cloud routing (1 RPC round-robin + failover); `true` for plugin-side async scatter-gather across independent standalone Milvus shards. |
| `allow_partial_results` | `true` | Dynamic | When `scatter_gather: true`, gather partial shard results with degradation headers when a subset of shards fail (`true`) or fail the clause (`false`). |
| `db_name` | `""` *(Milvus default)* | Dynamic | Optional default Milvus database name (`dbName` in REST v2 requests). |
| `ef` | `0` *(index default)* | Dynamic | Default HNSW `searchParams.params.ef` search width (`0..100000`, `0` omits `ef`). |
| `consistency_level` | `""` *(collection default)* | Dynamic | Default Milvus read consistency: `Eventually` (lowest latency, skips TSO sync wait), `Bounded`, `Session`, or `Strong`. |
| `id_from_primary_key` | `true` | Dynamic | Extract ES `ext_id` directly from Milvus `Int64` primary key `id` (omits `outputFields`, zero scalar fetch I/O). Set `false` to request `outputFields: [id_field]` and parse `hit.<id_field>` (required for `VarChar` primary keys). |
| `auth_header` / `auth_scheme` | `Authorization` / `Bearer` | Dynamic | Auth HTTP header name and optional prefix. |
| `api_key` | *(keystore)* | Reloadable | Milvus auth token (`user:password` or Zilliz Cloud API key). |
| `tls.ca_cert` | *(keystore)* | Reloadable | Optional PEM-encoded X.509 CA certificate(s) loaded into an in-memory `SSLContext`. |

Common provider settings (`type`, `timeout`, `execution_mode`, `fallback_on_error`) are documented in [Configuration & Operations](CONFIGURATION.md#common-provider-settings).

---

## 4. Backend Schema / Index Setup (Milvus v2 REST Collection & HNSW Index)

Create a Milvus collection with an `Int64` primary key (`ext_id`), `FloatVector` embedding field, `HNSW` vector index, and `INVERTED` scalar indexes on filter fields, then flush and load into memory:

```bash
# 1. Create collection
curl -X POST "http://127.0.0.1:19530/v2/vectordb/collections/create" \
  -H "Content-Type: application/json" \
  -d '{
    "collectionName": "products",
    "schema": {
      "autoId": false,
      "enableDynamicField": false,
      "fields": [
        { "fieldName": "ext_id", "dataType": "Int64", "isPrimary": true },
        { "fieldName": "category", "dataType": "VarChar", "elementTypeParams": { "max_length": "32" } },
        { "fieldName": "embedding", "dataType": "FloatVector", "elementTypeParams": { "dim": "384" } }
      ]
    },
    "params": { "shardsNum": 1, "consistencyLevel": "Eventually" }
  }'

# 2. Insert entities, flush, build HNSW + INVERTED indexes, and load
curl -X POST "http://127.0.0.1:19530/v2/vectordb/entities/insert" \
  -H "Content-Type: application/json" \
  -d '{"collectionName": "products", "data": [{"ext_id": 42, "category": "audio", "embedding": [0.1, 0.2, 0.3]}]}'
curl -X POST "http://127.0.0.1:19530/v2/vectordb/collections/flush" \
  -H "Content-Type: application/json" -d '{"collectionName": "products"}'
curl -X POST "http://127.0.0.1:19530/v2/vectordb/indexes/create" \
  -H "Content-Type: application/json" \
  -d '{
    "collectionName": "products",
    "indexParams": [
      { "fieldName": "embedding", "indexName": "idx_vec", "metricType": "COSINE", "indexType": "HNSW", "params": { "M": 16, "efConstruction": 200 } },
      { "fieldName": "category", "indexName": "idx_cat", "indexType": "INVERTED" }
    ]
  }'
curl -X POST "http://127.0.0.1:19530/v2/vectordb/collections/load" \
  -H "Content-Type: application/json" -d '{"collectionName": "products"}'
```

> **Performance tip (`consistency_level`):** In Milvus, `Strong` consistency waits for an etcd TSO timetick barrier on every search (~300–400 ms). Prefer `Eventually` (zero barrier wait) or `Bounded` for low-latency vector search.

---

## 5. Milvus Query Examples

### Pure Vector Search (`coordinator` mode)

```json
GET /catalog/_search
{
  "size": 10,
  "query": {
    "external_knn": {
      "provider": "milvus_prod",
      "index": "products",
      "field": "embedding",
      "vector": [0.1, 0.2, 0.3],
      "id_field": "ext_id",
      "k": 100,
      "target_index": "catalog",
      "metric": "cosine",
      "milvus": {
        "ef": 128,
        "consistency_level": "Eventually",
        "id_from_primary_key": true
      }
    }
  }
}
```

### Hybrid Search (`coordinator` mode) with Milvus Filter Expression, Aggregations & `rescore`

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
            "provider": "milvus_prod",
            "execution_mode": "coordinator",
            "index": "products",
            "field": "embedding",
            "vector": [0.1, 0.2, 0.3],
            "id_field": "ext_id",
            "k": 100,
            "target_index": "catalog",
            "metric": "cosine",
            "filter": "category == \"audio\" and in_stock == true",
            "boost": 2.0,
            "milvus": {
              "ef": 128,
              "consistency_level": "Eventually",
              "id_from_primary_key": true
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
            "provider": "milvus_prod",
            "execution_mode": "shard",
            "index": "products",
            "field": "embedding",
            "vector": [0.1, 0.2, 0.3],
            "k": 100,
            "metric": "cosine",
            "filter": "category == \"audio\"",
            "milvus": {
              "ef": 128,
              "partition_names": ["shard_{shard_id}"],
              "consistency_level": "Eventually",
              "id_from_primary_key": true
            }
          }
        }
      ]
    }
  }
}
```

---

## 6. Typed `"milvus"` Query Parameters & Filter Validation

| Parameter | Type | Default | Description |
|---|---|---|---|
| `milvus.db_name` | `string` | *(provider default)* | Per-query Milvus `dbName` override. |
| `milvus.ef` | `int` | *(provider/index default)* | Per-query HNSW `searchParams.params.ef` search width (`1..100000`). |
| `milvus.nprobe` | `int` | `null` | Per-query IVF `searchParams.params.nprobe` (`1..100000`). |
| `milvus.radius` | `float` | `null` | Range search outer `radius` boundary (in Milvus's raw distance/score space). |
| `milvus.range_filter` | `float` | `null` | Range search inner `range_filter` boundary (in Milvus's raw distance/score space). |
| `milvus.partition_names` | `string[]` | `null` | Target Milvus `partitionNames` (up to `64`). Supports `{shard_id}` template substitution in `shard` mode. |
| `milvus.consistency_level` | `string` | *(provider default)* | Per-query consistency override: `Eventually`, `Bounded`, `Session`, or `Strong`. |
| `milvus.id_from_primary_key` | `boolean` | *(provider default `true`)* | `true`: extract ES `ext_id` strictly from non-negative `Int64` primary key `id` (no `outputFields`; non-integer/UUID or negative IDs fail loudly with `MilvusProtocolException`); `false`: request `outputFields: [id_field]` and read `hit.<id_field>`. |

Milvus `filter` validation enforces strictly nested balanced quotes/parentheses/brackets (rejecting crossed delimiters like `([)]`), max nesting depth `16`, max length `4096`, and rejects control characters and `;` statement terminators (HTTP 400). Collection, field, database, and partition identifiers match `[a-zA-Z_][a-zA-Z0-9_]*` (`<= 255` chars; up to `64` partition names).

---

## 7. Scoring Semantics & Elasticsearch KNN Score Equivalence

Milvus v2 REST returns `distance` in metric-specific units (`COSINE` returns raw $\cos(q, v) \in [-1, 1]$, `L2` returns **squared** $\|q - v\|^2$, and `IP` returns $q \cdot v$). The Milvus driver converts raw values via `metric` to match Elasticsearch / Lucene `VectorSimilarityFunction` scores identically (finite, `>= 0`):

| `metric` | Aliases | Milvus `metricType` | Milvus Raw `distance` `d` | Lucene Similarity Score |
|---|---|---|---|---|
| `cosine` *(default)* | — | `COSINE` | `cos(q, v)` (`[-1, 1]`) | `max(0, min(1, (1 + d) / 2))` |
| `l2` | `l2_norm`, `euclidean` | `L2` | `\|\|q - v\|\|^2` (squared) | `1 / (1 + max(0, d))` |
| `ip` | `max_inner_product` | `IP` | `q · v` | `d >= 0 ? d + 1 : 1 / (1 - d)` (`VectorUtil.scaleMaxInnerProductScore`) |
| `dot_product` | — | `IP` (unit vectors) | `q · v` | `max(0, min(1, (1 + d) / 2))` |

---

## 8. Driver-Specific Operational Notes

- **Backpressure & Response Caps:** `max_concurrent_requests` bounds in-flight HTTP requests per provider before failing fast with `MilvusSaturatedException`. Response bodies are streamed non-blockingly with a 16 MiB cap on 2xx responses (4 KiB on non-2xx error snippets) and cancelled end-to-end by ES's `ThreadPool.scheduler()` if headers or body exceed `timeout`. Milvus REST v2 application errors (HTTP 200 with non-zero `"code"`) are detected and classified strictly by `MilvusCodec`.
- **Partial Shard Degradation:** When `scatter_gather: true` and `allow_partial_results: true` (default), if a subset of standalone Milvus shards time out or fail, responsive shard hits are merged into top-`k` and coordinator degradation headers are emitted (`partial backend coverage`). Set `allow_partial_results: false` to fail on any shard error.
- **Lowest-Overhead ID Extraction:** Keep `id_from_primary_key: true` (default) with `Int64` primary keys matching ES `ext_id` to omit `outputFields` and avoid per-candidate scalar fetches.
