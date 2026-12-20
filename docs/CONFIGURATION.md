# Configuration, Security & Operations

> Back to [README](../README.md) · [Architecture](ARCHITECTURE.md) · [Query Reference](QUERY_REFERENCE.md) · Drivers: [Redis](REDIS.md) · [Qdrant](QDRANT.md) · [Milvus](MILVUS.md) · [Vespa](VESPA.md)

## Global Settings

Configure in `elasticsearch.yml` or dynamically via `PUT /_cluster/settings`:

| Setting | Default | Dynamic | Description |
|---|---|---|---|
| `external_knn.default_provider` | `""` | Yes | Default provider when a query omits `provider`. When blank and exactly one provider is configured, that sole provider is auto-selected. |
| `external_knn.execution_mode` | `coordinator` | Yes | Global default execution placement mode: `coordinator` or `shard`. |
| `external_knn.fallback_on_error` | `true` | Yes | Use `match_none` on backend outages (`true`) or fail the coordinator request or affected shard (`false`). See [requiring a complete search](#requiring-a-complete-search). |
| `external_knn.max_worker_threads` | `64` | No | Maximum size of the shared `external_knn` worker pool (`4..1025`). Redis selectors run in a separate pool. See [operational notes](#operational-notes). |

---

## Index Settings

The static setting [`index.external_knn.routing_id_field`](QUERY_REFERENCE.md#optional-coordinator-partitioning) enables coordinator partitioning for the named ID field on eligible indexes. Leave it unset unless all documents use the decimal field value as `_id` with default routing.

### Segment ID lookups

Both execution modes use `index.external_knn.cache_id_lookup` (default `true`). This static index setting works independently of routing and `target_index`. Set it to `false` when creating an index to always use direct Lucene point intersections.

- The plugin builds a table of external IDs and Lucene document numbers for frequently queried segment fields. The first searches use the BKD tree. One search pays the cost of reading the segment's points to build the table. Concurrent searches continue using the tree until the table is ready.
- Each table uses 12 bytes of array storage per indexed point. All tables together can reserve up to 1% of the JVM's maximum heap or 64 MiB, whichever is smaller. Tracking is limited to 4,096 segment and field pairs. Lucene releases the reservation when the segment core closes.
- Fields with fewer than 256 or more than 262,144 points, readers without a core cache key, and requests over the memory budget use the BKD tree directly.
- The table stores only the mapping for immutable segment data. Each query supplies current backend hits and scores. Lucene applies the current reader's deletions, and refreshed or merged segments get their own mapping.

---

## Common Provider Settings

Configured under `external_knn.providers.<name>.*` where `<name>` matches `[a-zA-Z0-9_-]{1,64}`. Up to **32** simultaneous providers are supported per node.

| Setting | Default | Dynamic | Description |
|---|---|---|---|
| `type` | *(required)* | Yes | Backend driver type: `redis`, `qdrant`, `milvus`, or `vespa`. |
| `timeout` | `50ms` | Yes | End-to-end per-request backend timeout (`1ms..60s`). |
| `execution_mode` | `""` | Yes | Optional per-provider override (`coordinator` or `shard`); inherits global when blank. |
| `fallback_on_error` | `""` | Yes | Optional per-provider override (`true` or `false`); inherits global when blank. |

For full driver-specific settings and keystore setup, see [Redis](REDIS.md), [Qdrant](QDRANT.md), [Milvus](MILVUS.md), and [Vespa](VESPA.md).

---

## Running Redis, Qdrant, Milvus & Vespa Side-by-Side (`elasticsearch.yml`)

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

---

## Dynamic Provider Management & Live Keystore Reload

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

## Security Entitlements & Network/Keystore Placement

`entitlement-policy.yaml` grants only `outbound_network` (for async TCP and HTTP/HTTPS connections). All credentials (`username`, `password`, `sentinel.*`, `api_key`) and custom TLS CA bundles (`tls.ca_cert`) live in the Elasticsearch keystore—no filesystem read or thread-management entitlements are required.

- In **`coordinator` mode**, coordinator nodes require network egress and keystore credentials for external backends.
- In **`shard` mode**, data nodes hosting target shards also require network egress and matching keystore credentials.

---

## `fallback_on_error`, Partial Degradation & Error Semantics

- **Total Backend Outage (`fallback_on_error: true`, default):**
  - *Coordinator mode:* Degrades the `external_knn` clause to `match_none` (HTTP 200 OK for lexical/other clauses), logs full diagnostics at `WARN`, and attaches sanitized headers: `X-External-Knn-Degraded: true`, `X-External-Knn-Degraded-Reason`, and RFC 7234 `Warning: 299 Elasticsearch-external-knn "..."`.
  - *Shard mode:* Degrades affected shards to `MatchNoDocsQuery`, caches `EMPTY` per `SearchExecutionContext`, disables `IndicesRequestCache` (`context.disableCache()`), logs a `WARN` on the executing data node, and records `X-External-Knn-Degraded` / `Warning` headers on the executing shard's `ThreadContext`. Request cancellations (`TaskCancelledException`) propagate immediately without falling back to `MatchNoDocsQuery`.
- **Partial Backend Degradation:** Responsive hits are returned with coordinator degradation headers (`partial backend coverage`) when enabled per driver: Redis `cluster.allow_partial_results: true`, Qdrant/Milvus `allow_partial_results: true` (under `scatter_gather: true`), and Vespa `allow_partial_coverage: true`.
- **With `fallback_on_error: false`**, a backend outage in coordinator mode fails the search with a sanitized HTTP 500. In shard mode the affected shard fails. If Elasticsearch allows partial search results, other shards can still return hits with HTTP 200. Check `_shards.failed` and `_shards.failures` in the response.
- **Client Query & Config Errors (Always HTTP 400):** Unknown/ambiguous `provider`, mismatched driver block, explicit `metric` on Vespa, `{shard_id}` used in `coordinator` mode, or malformed filter syntax always fail fast with HTTP 400 regardless of `fallback_on_error`.

### Requiring a complete search

In shard mode, set both `fallback_on_error` on the clause and `allow_partial_search_results` on the Elasticsearch request to `false`. With these settings a backend outage on one shard fails the whole search with HTTP 500.

```json
GET /catalog/_search?allow_partial_search_results=false
{
  "query": {
    "external_knn": {
      "provider": "redis_fast",
      "execution_mode": "shard",
      "index": "idx:products:shard_{shard_id}",
      "field": "embedding",
      "vector": [0.1, 0.2, 0.3],
      "k": 10,
      "fallback_on_error": false
    }
  }
}
```

Drivers can also accept partial responses from their own backends. To require complete backend coverage, set Redis `cluster.allow_partial_results`, Qdrant or Milvus `allow_partial_results`, or Vespa `allow_partial_coverage` to `false` on the provider. For Vespa, also omit `vespa.soft_timeout` or set it to `false`.

---

## Operational Notes

- **Worker threads** in `external_knn` handle callbacks, DNS and HTTP requests. The configured Redis provider limit remains the smaller of 32 and the runtime worker limit minus three. A lower `thread_pool.external_knn_selector.max` also caps the provider count.
- **Redis selector threads** run in the separate Elasticsearch-managed `external_knn_selector` pool. It starts at zero and defaults to a maximum of `2 × min(32, external_knn.max_worker_threads - 3)` additional threads, enough for a full provider replacement with default pool settings. Each live selector retains its slot until it exits. If repeated updates exhaust the slots, starting another selector fails immediately under the configured fallback policy. A later request can retry as retiring providers finish.
- **Cache Safety:** `ExternalSliceQuery`'s `Weight#isCacheable` always returns `false` (`IndicesQueryCache` is never polluted), and `shard` mode calls `context.disableCache()` (`IndicesRequestCache` is never poisoned across `size: 0` / `?request_cache=true`).
- **Shard Alignment Helper:** Indexing pipelines preparing 1:1 shard-aligned backends for `execution_mode: "shard"` can compute exact ES shard IDs with `ShardPartitioner.computeShardId(IndexMetadata, docId)`.
- **Clause Deduplication & Fanout Cap:** Identical `external_knn` clauses within a request share a single backend execution while preserving independent `boost` and `_name`. Up to `32` distinct clauses per search request are allowed across coordinator and shard modes combined.
