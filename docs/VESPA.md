# Vespa Driver Guide (`type: "vespa"`)

> Back to [README](../README.md) · [Architecture](ARCHITECTURE.md) · [Configuration](CONFIGURATION.md) · [Query Reference](QUERY_REFERENCE.md) · Drivers: [Redis](REDIS.md) · [Qdrant](QDRANT.md) · [Milvus](MILVUS.md) · [Benchmarks](../benchmark/README.md)

Zero-dependency non-blocking HTTP/2 multiplexed driver built on JDK 21's `java.net.http.HttpClient` + streaming Elasticsearch `XContentParser` targeting self-hosted Vespa Search API (`POST /search/`). Supports HTTP/TLS (including in-memory PEM CA bundles in the ES keystore), Bearer / API-key authentication, JSON array or big-endian IEEE-754 hex query tensors, `id_from_match_features` (Phase-1 zero-fill) / `id_from_document_id`, and `root.coverage` partial degradation reporting.

---

## 1. Authentication & TLS Security (Keystore)

Store optional Bearer tokens / API keys and custom self-hosted PEM CA certificates directly in the Elasticsearch keystore (zero filesystem read entitlements, hot-reloadable via `POST /_nodes/reload_secure_settings`):

```bash
# Bearer token or raw API key
bin/elasticsearch-keystore add external_knn.providers.vespa_prod.api_key

# Optional PEM-encoded X.509 CA certificate (or bundle) for self-hosted HTTPS Vespa
bin/elasticsearch-keystore add-file external_knn.providers.vespa_prod.tls.ca_cert /path/to/vespa-ca.pem
```

- By default, `api_key` is sent as `Authorization: Bearer <key>`.
- For custom API-key headers (such as `X-Api-Key`), set `auth_header: "X-Api-Key"` and `auth_scheme: ""`.
- Restricted HTTP/1.1 & RFC 9113 HTTP/2 headers (`Host`, `Connection`, `Content-Length`, `Expect`, `Upgrade`, `Content-Type`, `Accept`, `Transfer-Encoding`, `Date`, `Keep-Alive`, `Proxy-Connection`, `TE`) are rejected at validation time.
- Configuring `api_key` with any plaintext `http://` endpoint emits an operator `WARN` log; prefer `https://` in production.

---

## 2. Topologies & Deployment Modes

### A. Multi-Container Stateless Vespa Cluster (Recommended for `coordinator` Mode)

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

### B. Single Self-Hosted Vespa Endpoint

```yaml
external_knn.providers.vespa_local.type: vespa
external_knn.providers.vespa_local.endpoints: ["http://127.0.0.1:8080"]
external_knn.providers.vespa_local.timeout: 80ms
```

### C. Shard-Aligned Vespa Topologies (`shard` Mode, 1-Hop)

In `execution_mode: "shard"`, each ES shard `s` executes 1 targeted Vespa RPC (`endpoints[s % N]`, zero cross-shard failover spillover) supporting all three layouts:
1. **Shard-aligned Vespa clusters/containers:** `endpoints: ["https://vespa-s0:8443", "https://vespa-s1:8443", "https://vespa-s2:8443"]`
2. **Per-shard Vespa schemas:** `"index": "products_shard_{shard_id}"`
3. **Shared Vespa cluster with shard attribute pre-filter:** `"filter": "es_shard_id = {shard_id} and in_stock = true"`

> **Local Top-`k` Semantics:** Across all three `shard`-mode layouts, each of the `N` ES shards issues a Vespa RPC with `hits = k` and retrieves up to **`k` local hits** (up to `N × k` total candidates across the index, matching Elasticsearch's query-DSL `knn` inside `bool.should`), whereas `coordinator` mode issues a single global Vespa RPC returning **`<= k` total hits** across the index (matching top-level Elasticsearch `knn`). *(Note: `vespa.target_hits_mode` controls Vespa's internal per-content-node `targetHits` vs. cluster-wide `totalTargetHits` HNSW candidate budget within each RPC, not the ES coordinator-vs-shard top-`k` split.)* See [Global vs. Per-Shard Local Top-`k`](ARCHITECTURE.md#global-top-k-coordinator-vs-per-shard-local-top-k-shard).

---

## 3. Complete Vespa Settings Reference (`external_knn.providers.<name>.*`)

| Setting | Default | Scope | Description |
|---|---|---|---|
| `endpoints` | `["http://127.0.0.1:8080"]` | Dynamic | Vespa stateless container HTTP/HTTPS base URLs (`1..256`, normalized & deduplicated). Round-robin + failover in `coordinator` mode; `endpoints[shard_id % N]` in `shard` mode. |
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

Common provider settings (`type`, `timeout`, `execution_mode`, `fallback_on_error`) are documented in [Configuration & Operations](CONFIGURATION.md#common-provider-settings).

---

## 4. Backend Schema / Index Setup (Vespa `.sd` & Query Profile)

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
        field embedding type tensor<float>(x[3]) {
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
            query(q_embedding) tensor<float>(x[3])
        }
        first-phase {
            # Default Vespa closeness; for exact ES cosine score parity use:
            # (1.0 + cos(distance(field, embedding))) / 2.0
            expression: closeness(field, embedding)
        }
        # Optional: return ext_id in Phase-1 ranking so vespa.id_from_match_features=true
        # skips Vespa's Phase-2 docsum fill RPC completely (exact integer IDs <= 2^53 - 1).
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

---

## 5. Vespa Query Examples

### Pure Vector Search (`coordinator` mode)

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

### Hybrid Search (`coordinator` mode) with YQL Pre-Filter, Aggregations & `rescore`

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

### 1-Hop Shard-Local Search (`shard` mode)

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

---

## 6. Typed `"vespa"` Query Parameters & Filter Validation

| Parameter | Type | Default | Description |
|---|---|---|---|
| `vespa.ranking_profile` | `string` | *(provider default)* | Overrides Vespa `ranking.profile`. |
| `vespa.query_tensor` | `string` | `"q"` *(or provider default)* | Query tensor name declared in Vespa `rank-profile` `inputs`. |
| `vespa.explore_additional_hits` | `int` | `null` | Sets YQL `hnsw.exploreAdditionalHits` (`0..100000`). |
| `vespa.approximate` | `boolean` | `null` | Sets YQL `approximate` (`true` = HNSW, `false` = exact scan). |
| `vespa.summary` | `string` | *(provider default)* | Sets Vespa `presentation.summary`. |
| `vespa.id_field` | `string` | *(top-level `id_field`)* | Optional Vespa-side attribute / summary / match-feature field name when it differs from Elasticsearch's `id_field` (for example ES `"id_field": "_id"` or `"ext_id.keyword"` paired with Vespa `"id_field": "ext_id"` and `id_from_match_features: true`). Mutually exclusive with `id_from_document_id: true`. |
| `vespa.id_from_document_id` | `boolean` | `false` | Extracts trailing numeric ID after the 4th `:` delimiter from `fields.documentid` (or hit `id` URI—supporting standard `id:ns:products::42`, grouped `id:ns:products:g=tenant:42`, and number-scoped `id:ns:products:n=7:42` URIs) using `select documentid`. Mutually exclusive with `id_from_match_features` and `vespa.id_field`. |
| `vespa.id_from_match_features` | `boolean` | `false` | **Lowest Vespa latency (zero Phase-2 docsum fill RPC):** sends `select matchfeatures` and omits provider default `presentation.summary`, extracting `fields.matchfeatures["attribute(<field>)"]` (or `<field>`, using `vespa.id_field` when set or top-level `id_field` otherwise) directly from Phase-1 ranking. Requires `match-features { attribute(ext_id) }` in the Vespa `rank-profile`; supports exact integer IDs up to $2^{53} - 1$ (`9007199254740991`; use `id_from_document_id` or summary field for 64-bit IDs $\ge 2^{53}$). |
| `vespa.target_hits_mode` | `string` | *(provider default)* | `target_hits` (`targetHits:k`) or `total_target_hits` (`totalTargetHits:k`). |
| `vespa.score_mode` | `string` | *(provider default)* | Per-query override of `clamp_zero`, `sigmoid`, or `positive_shift`. |
| `vespa.vector_encoding` | `string` | *(provider default)* | Per-query override of `array` or `hex` (`float32` big-endian IEEE-754). |
| `vespa.soft_timeout` | `boolean` | *(provider `allow_partial_coverage`)* | Sets `ranking.softtimeout.enable`. Setting `true` permits soft-timeout-only (`timeout`) partial coverage even when `allow_partial_coverage: false`, while still failing on non-timeout coverage errors (`adaptive-timeout`, down nodes, or `root.errors`). |

Vespa YQL `filter` validation (max length `4096`, max nesting depth `16`) enforces balanced quotes/parentheses/braces/brackets and rejects control characters, `;` statement terminators, unquoted `|` grouping pipes, YQL comments (`/*`, `*/`, `//`, `#`) outside string literals, and embedded `nearestNeighbor` / `userInput` / `userQuery` / `select` operators (HTTP 400). YQL schema (`index`, unless `*`) and `query_tensor` identifiers must match `[a-zA-Z_][a-zA-Z0-9_]*` (no `-` or `.`); YQL vector `field` and Vespa-side `id_field` identifiers must consist of `[a-zA-Z_][a-zA-Z0-9_]*` segments separated by single `.` (nested struct fields supported); `ranking_profile` and `summary` permit `[a-zA-Z_][a-zA-Z0-9_-]*` segments separated by single `.` (all `<= 256` chars).

---

## 7. Scoring Semantics, Normalization & Elasticsearch Score Equivalence

Unlike Redis, Qdrant, and Milvus (which return raw distances/similarities), Vespa computes **`hit.relevance`** inside your schema's `rank-profile` (for example `closeness(field, embedding)` or a custom multi-phase ranking expression). Passing `metric` on a Vespa query is rejected with HTTP 400 so queries never silently ignore a mismatched metric.

Because Lucene requires finite non-negative scores (`>= 0.0f`), Vespa relevance scores are normalized via `score_mode`:

| `score_mode` | Formula | Best For |
|---|---|---|
| `clamp_zero` *(default)* | `r > 0 ? r : 0` | `closeness(field, embedding)`, ES-parity `rank-profile` expressions, and other naturally non-negative rank profiles (zero distortion). |
| `sigmoid` | `1 / (1 + exp(-r))` | Neural rerankers / unbounded logits mapped smoothly into `(0, 1)`. |
| `positive_shift` | `r >= 0 ? r + 1 : 1 / (1 - r)` (`VectorUtil.scaleMaxInnerProductScore`) | Raw inner-product / dot-product rank profiles (`distance-metric: dotproduct`) that can produce negative scores while preserving strict monotonic order. |

### Achieving Exact Elasticsearch / Lucene KNN Score Parity in Vespa

Vespa's default `closeness(field, embedding)` computes `1 / (1 + distance)` for `angular`, `prenormalized-angular`, and `euclidean` (note also that Vespa's `euclidean` distance is unsquared `||q - v||`), which preserves ranking order but produces different numerical scores than Elasticsearch's native `VectorSimilarityFunction`. To match Elasticsearch native KNN scores identically with zero plugin overhead, compute the exact ES score in your Vespa `rank-profile`:

| Elasticsearch `similarity` | Vespa `distance-metric` | Vespa `rank-profile` `first-phase` expression | Vespa driver `score_mode` |
|---|---|---|---|
| `cosine` | `angular` | `(1.0 + cos(distance(field, embedding))) / 2.0` | `clamp_zero` *(default)* |
| `cosine` / `dot_product` *(unit vectors)* | `prenormalized-angular` | `min(1.0, max(0.0, 1.0 - distance(field, embedding) / 2.0))` | `clamp_zero` *(default)* |
| `l2_norm` | `euclidean` | `1.0 / (1.0 + pow(distance(field, embedding), 2))` | `clamp_zero` *(default)* |
| `max_inner_product` | `dotproduct` | `closeness(field, embedding)` | `positive_shift` |

---

## 8. Driver-Specific Operational Notes

- **Backpressure & Response Caps:** `max_concurrent_requests` bounds in-flight HTTP requests per provider before failing fast with `VespaSaturatedException`. Response bodies are streamed non-blockingly with a 16 MiB cap on 2xx responses (4 KiB on non-2xx error snippets) and cancelled end-to-end by ES's `ThreadPool.scheduler()` if headers or body exceed `timeout`.
- **Partial Coverage Degradation:** With `allow_partial_coverage: true` (default), if Vespa returns `root.coverage` with `coverage < 100`, `full: false`, `resultsFull < results`, any `degraded.*: true` flag, or partial `root.errors` alongside hits, hits are returned with coordinator degradation headers (`partial backend coverage`). Set `allow_partial_coverage: false` to fail on incomplete coverage.
- **Lowest-Overhead ID Extraction:** Use `vespa.id_from_match_features: true` (with `match-features { attribute(ext_id) }` in your `rank-profile`, plus `"vespa": { "id_field": "ext_id" }` when Elasticsearch resolves against `"id_field": "_id"`) to eliminate Vespa's Phase-2 `docsum` fill RPC completely for exact integer IDs $\le 2^{53} - 1$; fall back to `vespa.id_from_document_id: true` + `summary: "id_only"` for 64-bit IDs $\ge 2^{53}$. Combine with `vector_encoding: "hex"` for compact query tensors.
