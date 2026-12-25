# Shard-Local `external_rescore` Guide

Shard-local **`external_rescore`** offloads per-shard rescoring (such as custom cosine similarity over 768d embeddings) to a remote, language-agnostic **gRPC** service (Go, Java, Rust, etc.) — eliminating `dense_vector` storage and vector CPU overhead from Elasticsearch while preserving full `N_shards × window_size` local recall before coordinator merge.

---

## Architecture Highlights

- **Non-Blocking Multi-Shard Execution (Two-Stage Async Handoff):** On multi-shard searches (`numberOfShards > 1`), `ExternalRescoreTransportInterceptor` (`NetworkPlugin`) decouples Stage 1 from Stage 2:
  1. **Stage 1 (ES `search` thread, ~0.05 ms, zero network I/O):** `ExternalRescorer` reads candidate `long` IDs from Lucene's off-heap `SortedNumericDocValues` and immediately frees the ES `search` thread.
  2. **Stage 2 (0 ES `search` threads held):** The wrapped `TransportChannel` executes the remote HTTP/2 gRPC RPC asynchronously on our dedicated NIO event loop (`AsyncHttp2GrpcClient`), applies score normalization/blending and `from + size` trimming off the selector thread, and completes `QuerySearchResult` cleanly (with strict `RefCounted` and `ReaderContext` cleanup on error/cancel).
  - Single-shard `query_and_fetch`, `collapse`, `explain`, `profile`, and non-tail chained rescorers fall back cleanly to synchronous execution capped at `min(max_concurrent_requests, max(1, searchPoolMax - 2))`.
- **`long` `doc_values` Only (Zero Stored-Field Decompression, Zero JVM Heap Caches):** Always reads primitive `long` IDs directly from off-heap `NumericDocValues` / `SortedNumericDocValues` (~0.05 ms / 1,000 docs, immune to `_source` size, `store: true` fields, and codec).
- **Zero Third-Party Dependencies & Low-Overhead HTTP/2 Hot Path:** Pure-Java RFC 9113 HTTP/2 (`h2c` prior-knowledge + TLS ALPN `h2`) and stateless RFC 7541 HPACK (`SETTINGS_HEADER_TABLE_SIZE = 0`) + Proto3 wire codec in `driver-rescore-grpc` with:
  - **Multi-selector I/O sharding** (up to 4 independent NIO selector event loops across connections/endpoints).
  - **Pre-encoded query prefix** (`query_vector` + `params` serialized once per search query and reused across all local shards) and pre-encoded static HPACK request header prefixes per endpoint.
  - **Coalesced single-write `HEADERS + DATA` framing**, zero-copy inbound HTTP/2 frame parsing, pre-sized gRPC response buffers, and single-hop worker completion (off-selector Protobuf decoding + scoring on one worker thread).

---

## Step-by-Step Setup

### 1. Configure a Remote Rescore Provider

Rescore providers live in their own namespace (`external_rescore.providers.<name>.*`), isolated from `external_knn.*`:

```json
PUT /_cluster/settings
{
  "persistent": {
    "external_rescore.default_provider": "cosine_prod",
    "external_rescore.providers.cosine_prod.type": "grpc",
    "external_rescore.providers.cosine_prod.endpoints": [
      "http://rescore-1.internal:50051",
      "http://rescore-2.internal:50051"
    ],
    "external_rescore.providers.cosine_prod.id_field": "doc_id",
    "external_rescore.providers.cosine_prod.timeout": "50ms",
    "external_rescore.providers.cosine_prod.max_concurrent_requests": 256,
    "external_rescore.providers.cosine_prod.score_normalization": "cosine_es",
    "external_rescore.providers.cosine_prod.missing_score_policy": "zero"
  }
}
```

Optional keystore credentials (live-reloadable via `POST /_nodes/reload_secure_settings`):

```bash
bin/elasticsearch-keystore add external_rescore.providers.cosine_prod.api_key
bin/elasticsearch-keystore add-file external_rescore.providers.cosine_prod.tls.ca_cert /path/to/ca.pem
```

### 2. Map a `long` `doc_values` `id_field`

#### Path A — Index Already Sends a `long` ID Field (e.g., `_source` Disabled)

```json
PUT /catalog
{
  "settings": { "number_of_shards": 12 },
  "mappings": {
    "_source": { "enabled": false },
    "properties": {
      "doc_id":   { "type": "long", "index": false, "doc_values": true },
      "category": { "type": "keyword" },
      "title":    { "type": "text" }
    }
  }
}
```

#### Path B — Auto-Mirror `_id` via `default_pipeline` (Zero Client Write Changes)

```json
PUT /_ingest/pipeline/copy_id_to_docvalues
{
  "processors": [
    { "set":     { "field": "_ext_id", "value": "{{{_id}}}" } },
    { "convert": { "field": "_ext_id", "type": "long" } }
  ]
}

PUT /catalog
{
  "settings": {
    "number_of_shards": 12,
    "index.default_pipeline": "copy_id_to_docvalues"
  },
  "mappings": {
    "_source": { "excludes": ["_ext_id"] },
    "properties": {
      "_ext_id":  { "type": "long", "index": false, "doc_values": true },
      "category": { "type": "keyword" },
      "title":    { "type": "text" }
    }
  }
}
```

*(Works identically with `"_source": { "enabled": false }` — ingest pipelines run before `_source` is discarded.)*

### 3. Run Queries with `external_rescore`

```json
GET /catalog/_search
{
  "size": 1000,
  "query": {
    "bool": {
      "filter": [{ "term": { "category": "headphones" } }],
      "must":   [{ "match": { "title": "wireless headphones" } }]
    }
  },
  "rescore": {
    "window_size": 1000,
    "external_rescore": {
      "vector": [0.12, -0.04, 0.88],
      "params": {
        "collection": "catalog",
        "vector_field": "embedding",
        "model": "v2"
      }
    }
  }
}
```

All optional per-query overrides:
- `provider`, `id_field`, `include_scores` (default `false`), `score_normalization` (`cosine_es`, `clamp_zero`, `sigmoid`, `positive_shift`), `score_mode` (`replace`, `total`, `multiply`, `avg`, `max`, `min`), `query_weight` (`1.0`, finite `>= 0`), `rescore_query_weight` (`1.0`, finite `>= 0`), `missing_score_policy` (`zero`, `drop`), and `fallback_on_error`.
- **Missing-doc `drop` caveat:** `missing_score_policy: "drop"` excludes missing documents **only** when `score_mode: "replace"` is active; under blending modes (`total`, `multiply`, `avg`, `max`, `min`), missing documents are kept with rescore contribution `0.0`.
- **Validation limits:** `window_size` `1..10000`; `vector` `1..4096` finite floats; `params` up to `64` entries with scalar values (`string` `<= 1024` chars, `int64`, `double`, `bool`) and key length `<= 128`.
- **Degradation & strict failure semantics:** When `fallback_on_error: true` (default) or the backend sets `partial: true`, the coordinator aggregates and emits `X-External-Knn-Degraded: true`, `X-External-Knn-Degraded-Reason`, and RFC 7234 `Warning: 299 Elasticsearch-external-knn "..."`. To fail the entire multi-shard search on a shard outage, pair `fallback_on_error: false` with `?allow_partial_search_results=false`.

---

## Configuration Reference

| Setting | Default | Dynamic | Description |
|---|---|---|---|
| `external_rescore.default_provider` | `""` | Yes | Default provider when omitted in query (auto-selects when exactly one provider is defined). |
| `external_rescore.fallback_on_error` | `true` | Yes | Preserve first-phase scores + `X-External-Knn-Degraded` / `X-External-Knn-Degraded-Reason` / `Warning: 299` headers on transient error (`true`) or fail shard (`false`; pair with `?allow_partial_search_results=false` to fail the full multi-shard request). |
| `external_rescore.providers.<name>.type` | *(required)* | Yes | Driver type (`grpc`). |
| `external_rescore.providers.<name>.endpoints` | *(required)* | Yes | `1..256` remote replica URLs (`http://` `h2c` or `https://` TLS ALPN `h2`); round-robin + 1 failover retry. |
| `external_rescore.providers.<name>.id_field` | `""` | Yes | Default mapped `long` field with `doc_values: true` (HTTP `400` if omitted in both provider & query). |
| `external_rescore.providers.<name>.timeout` | `100ms` | Yes | Per-shard RPC deadline (`1ms..60s`), sent via `grpc-timeout`. |
| `external_rescore.providers.<name>.connect_timeout` | `2s` | Yes | TCP/TLS connect timeout (`100ms..60s`). |
| `external_rescore.providers.<name>.max_concurrent_requests` | `256` | Yes | Per-provider concurrency limit (`1..4096`) on NIO async path. |
| `external_rescore.providers.<name>.connections_per_endpoint` | `2` | No | Multiplexed HTTP/2 connections per endpoint (`1..16`). |
| `external_rescore.providers.<name>.score_normalization` | `cosine_es` | Yes | Default score normalization (`cosine_es`, `clamp_zero`, `sigmoid`, `positive_shift`). |
| `external_rescore.providers.<name>.missing_score_policy` | `zero` | Yes | Default missing-doc handling (`zero` or `drop`; `drop` applies only under `score_mode: "replace"`). |
| `external_rescore.providers.<name>.fallback_on_error` | `""` | Yes | Optional per-provider override of `external_rescore.fallback_on_error`. |
| `external_rescore.providers.<name>.auth_header` / `auth_scheme` | `authorization` / `Bearer` | Yes | Lowercase HTTP/2 metadata header name and optional prefix. |
| `external_rescore.providers.<name>.api_key` | *(keystore)* | Reloadable | Bearer token / API key. |
| `external_rescore.providers.<name>.tls.ca_cert` | *(keystore)* | Reloadable | Optional PEM X.509 CA bundle for TLS gRPC endpoints. |

---

## Canonical gRPC Contract & Example Go Server

- Canonical language-agnostic contract: [`proto/externalknn/rescore/v1/rescore.proto`](../proto/externalknn/rescore/v1/rescore.proto) (zero language options; inject `go_package` / `java_package` via `buf.gen.yaml` or `protoc` flags).
- Example Go `RescoreEngine` server: [`examples/rescore-engine-go/`](../examples/rescore-engine-go/) (`google.golang.org/grpc` + `grpc.health.v1.Health` + contiguous L2-normalized `float32` slab with runtime-dispatched **AVX-512F / AVX2+FMA** SIMD dot product assembly and portable scalar fallback).

---

## Benchmark: ES Native `rescore` vs. Shard-Local `external_rescore` (Go gRPC)

Reproduce locally with:

```bash
DOCS=100000 ./benchmark/run-rescore-benchmark.sh
```

Measured on **100,000 × 768d** normalized `float32` vectors, **12 shards**, `_source: false`, `window_size: 1000`, comparing:
- **ES Native Rescore:** flat `dense_vector` (`index: false`) scored in-process via compiled ES `DenseVector.cosineSimilarity(...)` (Lucene 10 Panama AVX-512 FMA SIMD).
- **ES + `external_rescore` (Go):** vector-less ES index (`long` `doc_values` `doc_id`) using two-stage async `TransportInterceptor` handoff over `h2c` gRPC (`4` connections / `4` NIO selector shards) to `examples/rescore-engine-go` (`avx512f` SIMD assembly).

**Parity & Index Footprint**
- **Ranking & Score Parity:** `200/200` (**100.0%**) exact top-20 ID matches across 10 queries, max score diff **`1.00e-07`**.
- **ES Disk Size:** `922.45 MiB` (ES native `dense_vector`) → **`4.13 MiB`** (vector-less ES) — **99.6% smaller ES disk** (`18.7×` faster ES bulk indexing: `20.97s` → `1.12s`).

**Search Throughput & Latency**

| Scenario (`12` shards, `window_size=1000`) | Engine | QPS | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---:|---:|---:|---:|
| `size=1000, c=1` | ES Native Rescore | 55.2 | 17.43 | 22.15 | 36.65 |
| `size=1000, c=1` | **ES + `external_rescore` (Go)** | **100.5** | **9.99** | **11.71** | **12.77** |
| `size=1000, c=8` | ES Native Rescore | 147.2 | 53.18 | 70.58 | 81.78 |
| `size=1000, c=8` | **ES + `external_rescore` (Go)** | **291.4** | **26.96** | **34.26** | **38.02** |
| `size=1000, c=16` | ES Native Rescore | 168.4 | 92.77 | 110.73 | 123.53 |
| `size=1000, c=16` | **ES + `external_rescore` (Go)** | **379.9** | **39.93** | **56.64** | **70.79** |
| `size=20+agg, c=8` | ES Native Rescore | 367.6 | 20.72 | 30.52 | 38.10 |
| `size=20+agg, c=8` | **ES + `external_rescore` (Go)** | **390.6** | **20.26** | **25.92** | **28.68** |

> **Note:** Localhost loopback eliminates physical LAN RTT (~0.5–1.5 ms on a production LAN), while also sharing the same host CPU between ES and Go. Deploying the Go `RescoreEngine` on dedicated compute nodes offloads cosine CPU from Elasticsearch completely. Even at `CONNS=2`, `external_rescore` outperformed ES native across all 4 scenarios (`354.0` vs `343.4` QPS and `32.05 ms` vs `40.61 ms` p99 on `size=20+agg, c=8`).
