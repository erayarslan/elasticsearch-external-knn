# Query DSL Reference & Multi-Backend Usage

> Back to [README](../README.md) · [Architecture](ARCHITECTURE.md) · [Configuration & Operations](CONFIGURATION.md) · Drivers: [Redis](REDIS.md) · [Qdrant](QDRANT.md) · [Milvus](MILVUS.md) · [Vespa](VESPA.md)

## Elasticsearch Index Mapping

All four drivers resolve external non-negative integer IDs against an indexed Elasticsearch `long` field (`ext_id` by default), an indexed `keyword` field (decimal string values, including normalizers and multi-fields like `ext_id.keyword`), or Elasticsearch's native `_id` field directly—no `dense_vector` field is stored in Elasticsearch:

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

> **Tip (`keyword` / `_id`):** Mapping `ext_id` as `keyword`—or setting `"id_field": "_id"` when using backend native IDs (Qdrant `id_from_point_id: true`, Milvus `id_from_primary_key: true`, Redis `key_id_prefix`, or Vespa `id_from_document_id: true` / `vespa.id_field` + `id_from_match_features: true`)—uses Lucene's inverted `TermsEnum.seekExact` directly with zero extra heap cache on segments of any size.

---

## Optional coordinator partitioning

By default, every shard checks the same global candidate list. This works with generated document IDs, prefixed IDs, and optional custom routing. Existing indexes use this behavior after upgrading even when a query supplies `target_index`.

To let the coordinator group hits by shard, set `index.external_knn.routing_id_field` when creating the index. Only use this setting if **every document** has one value for that field, uses its decimal string as `_id` (no prefix or leading zeros), and uses default routing. Elasticsearch metadata cannot verify how documents were written. Declaring the wrong field or supplying custom `routing` on writes can cause missing hits.

```json
PUT /catalog_aligned
{
  "settings": {
    "number_of_shards": 3,
    "index.external_knn.routing_id_field": "ext_id"
  },
  "mappings": { "properties": { "ext_id": { "type": "long" } } }
}
```

```json
PUT /catalog_aligned/_doc/42
{ "ext_id": 42 }
```

Search this index with `"target_index": "catalog_aligned"` in the `external_knn` clause. The declared field must match `id_field` (default `ext_id`). Otherwise the query uses all candidates on each shard. See [partitioning checks](ARCHITECTURE.md#how-murmur3-shard-partitioning--safety-fallbacks-work) for index and alias restrictions.

---

## Common `external_knn` Query Parameters

The four driver guides use three-dimensional examples. When you change the embedding model, match the dimensions of the backend schema, stored vectors, and query vectors.

| Parameter | Required | Default | Limits / Notes |
|---|---|---|---|
| `provider` | No | `external_knn.default_provider` (or sole configured provider) | Named provider under `external_knn.providers.<name>.*`. |
| `index` | Yes | — | External index (Redis), collection (Qdrant/Milvus), or schema (Vespa; also supports `"*"`). Supports `{shard_id}` in `shard` mode. |
| `field` | Yes | — | Vector field name (`annsField` in Milvus; named vector in Qdrant unless `qdrant.using_default_vector: true`). |
| `vector` | Yes | — | Query vector (`float[]`, `1..4096` finite values). |
| `id_field` | No | `"ext_id"` | Indexed `long`, `keyword`, or native `_id` field in Elasticsearch (also used as the external backend field name unless driver-side ID extraction such as `id_from_point_id`, `id_from_primary_key`, `key_id_prefix`, `id_from_document_id`, or `vespa.id_field` is configured). |
| `k` | No | `1000` | JSON integer from `1` to `10000`. Fractions and strings are rejected. **Global top-`k`** (`<= k` total across the index) in `coordinator` mode; **per-shard local top-`k`** (`<= k` per ES shard, up to `N × k` total) in `shard` mode — see [Global vs. Per-Shard Local Top-`k`](ARCHITECTURE.md#global-top-k-coordinator-vs-per-shard-local-top-k-shard). *(Vespa default `maxHits` is `400`; pass `k <= 400` or raise `maxHits` in Vespa's `default` query profile.)* |
| `target_index` | No | `null` | Concrete index or single-target alias for [opt-in coordinator partitioning](#optional-coordinator-partitioning). |
| `filter` | No | `null` (`"*"` on Redis) | Backend-native pre-filter (see driver guides). Supports `{shard_id}` in `shard` mode. |
| `metric` | No | `cosine` (Redis/Qdrant/Milvus) / omitted (Vespa) | Distance metric (`cosine`, `l2`, `ip`, `dot_product`) for Redis, Qdrant, and Milvus. Must be omitted on Vespa providers. |
| `execution_mode` | No | Provider / cluster default (`coordinator`) | Per-query `coordinator` or `shard` override. |
| `fallback_on_error` | No | Provider / cluster default (`true`) | Use `match_none` on backend failure (`true`) or fail the coordinator request or affected shard (`false`). For strict shard searches also set [`allow_partial_search_results=false`](CONFIGURATION.md#requiring-a-complete-search). |
| `redis` / `qdrant` / `milvus` / `vespa` | No | `null` | At most one typed driver sub-block; must match the resolved provider's `type` (see [Redis](REDIS.md#6-typed-redis-query-parameters--filter-validation), [Qdrant](QDRANT.md#6-typed-qdrant-query-parameters--filter-validation), [Milvus](MILVUS.md#6-typed-milvus-query-parameters--filter-validation), [Vespa](VESPA.md#6-typed-vespa-query-parameters--filter-validation)). |
| `boost` / `_name` | No | `1.0` / `null` | Standard Elasticsearch query boost and named query support. |

---

## Combining Multiple Drivers & Modes in a Single Query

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
