# Architecture & Execution Modes

> Back to [README](../README.md) · [Configuration & Operations](CONFIGURATION.md) · [Query Reference](QUERY_REFERENCE.md) · [External Rescore](EXTERNAL_RESCORE.md) · [Benchmarks](../benchmark/README.md)

## Multi-Module Driver Layout

```text
elasticsearch-external-knn/
├── core/                  # ES query/Lucene/rescore engine + Driver SPIs (zero backend driver imports)
│   ├── spi/               #   KnnDriverFactory, KnnDriver, DriverCapabilities, DriverQueryOptions, DriverRegistry
│   ├── model/             #   KnnSearchRequest, ShardContext, KnnHitList, ExecutionMode, DistanceMetric, ScoreNormalization
│   ├── engine/            #   ExternalKnnService (named provider registry, dynamic settings, keystore snapshot/reload, RFC 7234 headers)
│   ├── http/              #   HttpClientSupport (ClientLease, graceful retirement, PEM TLS) + BoundedByteArraySubscriber
│   ├── util/              #   HitGatherer (primitive top-k min-heap gatherer)
│   ├── es/                #   ExternalKnnQueryBuilder, ExternalScoreQueryBuilder (VLong delta transport),
│   │                      #   ExternalSliceQuery (Lucene BKD PointValues, keyword/_id TermsEnum + Block-Max WAND),
│   │                      #   ExternalShardKnnQuery (lazy Lucene rewrite hook), ShardPartitioner (Murmur3)
│   └── rescore/           #   Shard-local external_rescore: RescoreDriver SPI, ExternalRescoreService, ExternalRescoreBuilder,
│                          #   ExternalRescorer, ShardDocIdExtractor (long doc_values), ExternalRescoreTransportInterceptor
├── driver-redis/          # Depends ONLY on :core — AsyncRedisKnnClient, RedisEventLoop, Resp2Codec, Sentinel/Cluster
├── driver-qdrant/         # Depends ONLY on :core — AsyncQdrantClient (HTTP/2 + TLS + scatter-gather), QdrantCodec, QdrantScoreConverter
├── driver-milvus/         # Depends ONLY on :core — AsyncMilvusClient (HTTP/2 + TLS + scatter-gather), MilvusCodec, MilvusScoreConverter
├── driver-vespa/          # Depends ONLY on :core — AsyncVespaClient (HTTP/2 + TLS), VespaCodec (YQL + streaming JSON)
├── driver-rescore-grpc/   # Depends ONLY on :core — zero-dep RFC 9113 HTTP/2 + RFC 7541 HPACK + Proto3 gRPC RescoreDriver
├── plugin/                # Thin assembly: ExternalKnnPlugin (SearchPlugin + NetworkPlugin + ReloadablePlugin) + verifyPluginBundle
├── proto/                 # Canonical language-agnostic Proto3 contract (externalknn/rescore/v1/rescore.proto)
├── examples/              # Reference Go RescoreEngine gRPC server with AVX-512F / AVX2+FMA SIMD assembly
├── docs/                  # Architecture, configuration, query reference, external_rescore, and driver guides (REDIS, QDRANT, MILVUS, VESPA)
└── benchmark/             # Sequential isolated 5-engine KNN benchmark suite + ES native vs external_rescore benchmark
```

---

## Coordinator Mode Flow (`execution_mode: "coordinator"`, Default)

```text
Client ──▶ ES Coordinator (doRewrite Pass 1: registerAsyncAction ──▶ global top-k, <= k total hits)
               │
               ├──▶ Redis Driver:  NIO Selector scatter-gather (or Redis 8+ Cluster round-robin) ──▶ HitGatherer global top-k
               ├──▶ Qdrant Driver: HTTP/2 POST /points/query (standalone scatter-gather or cluster round-robin)
               ├──▶ Milvus Driver: HTTP/2 POST /v2/vectordb/entities/search (standalone scatter-gather or cluster round-robin)
               └──▶ Vespa Driver:  HTTP/2 POST /search/ (Vespa container handles content scatter-gather)
               │
               ▼ (Pass 2: sort and deduplicate global hits, optionally group by shard)
           ExternalScoreQueryBuilder (delta-encoded IDs and optional shard offsets)
               │
               ├──▶ ES Shard 0 ──▶ ExternalSliceQuery (TermsEnum or BKD) ──▶ BM25 + KNN + Aggs + Rescore
               ├──▶ ES Shard 1 ──▶ ExternalSliceQuery (TermsEnum or BKD) ──▶ BM25 + KNN + Aggs + Rescore
               └──▶ ES Shard N ──▶ ExternalSliceQuery (TermsEnum or BKD) ──▶ BM25 + KNN + Aggs + Rescore
```

---

## Shard Mode Flow (`execution_mode: "shard"`, 1-Hop Shard-Local)

```text
Client ──▶ ES Coordinator (doRewrite stamps explicit provider + SHARD; zero backend I/O)
               │
               ├──▶ ES Shard 0 ──▶ ExternalShardKnnQuery#rewrite ──▶ 1 targeted RPC (<= k local hits) ──▶ ExternalSliceQuery
               ├──▶ ES Shard 1 ──▶ ExternalShardKnnQuery#rewrite ──▶ 1 targeted RPC (<= k local hits) ──▶ ExternalSliceQuery
               └──▶ ES Shard N ──▶ ExternalShardKnnQuery#rewrite ──▶ 1 targeted RPC (<= k local hits) ──▶ ExternalSliceQuery
                                                                     (up to N × k total candidates across N ES shards)
```

---

## Global Top-`k` (`coordinator`) vs. Per-Shard Local Top-`k` (`shard`)

The two execution modes differ not only in network hops and routing, but also in **how `k` is applied**—mirroring the distinction between Elasticsearch's top-level `knn` search section and query-DSL `knn` inside `bool.should`:

| Dimension | `execution_mode: "coordinator"` (Default) | `execution_mode: "shard"` (1-Hop Shard-Local) |
|---|---|---|
| **KNN Scope** | **Global top-`k`** across the entire index (`<= k` total vector hits returned by the backend / `HitGatherer`). | **Per-shard local top-`k`**: each of the `N` ES shards independently retrieves up to `k` local vector hits. |
| **Total Vector Candidates Across `N` ES Shards** | Up to `k` global hits. Each shard checks the full list by default, or about `k / N` candidates with partitioning enabled. | Up to **`N × k`** total across the index (reduced to `size` during Elasticsearch Query-Then-Fetch). |
| **Native Elasticsearch Equivalent** | Top-level `"knn": { "k": ... }` search section (global top-`k` phase before merging with `"query"`). | Query-DSL `"knn": { "k": ... }` inside `"query": { "bool": { "should": [...] } }` (Lucene `KnnVectorQuery` gathers `k` local hits per shard). |
| **Effect on `hits.total`, `aggs`, `rescore` & Hybrid / ES Filters** | Downstream BM25 fusion, aggregations, `rescore`, and ES-only filters see only the **`<= k` global** vector hits. | Downstream BM25 fusion, aggregations, `rescore`, and ES-only filters see up to **`N × k`** candidates—higher candidate recall for hybrid or ES-filtered queries, and larger `hits.total` / aggregation bucket counts for the same `k`. |
| **Choosing `k`** | Pass the exact global vector hit budget you want across the index. | Pass the per-shard candidate budget you want (keep `k` as-is to match ES `bool.should` query-DSL `knn` recall, or scale down toward `ceil(global_k / N)` for a tighter total candidate budget). |

---

## Merging hits and finding local documents

For Redis, Qdrant and Milvus scatter-gather searches, `HitGatherer` checks that each list is ranked by descending score with lower external IDs winning ties. When the combined lists exceed `k` and have that order, a priority queue merges the best remaining hit from each shard. The first occurrence of each ID has its highest score, so merging stops at `k` distinct IDs. Unordered responses use the general ID sort and deduplication path.

On each shard, `ExternalSliceQuery` dispatches based on the mapped Elasticsearch field type of `id_field`:

- **`keyword` and native `_id`:** `ExternalSliceQuery` encodes the shard's candidate IDs once per query in `createWeight` (raw ASCII decimal bytes or the field's configured normalizer for `keyword`; Elasticsearch `Uid.encodeId(Long.toString(id))` for `_id`), sorts them lexicographically, prunes each segment via `Terms.getMin()`/`getMax()`, and resolves doc IDs directly via `TermsEnum.seekExact` + `PostingsEnum.NONE` with zero extra heap cache regardless of segment size.
- **`long`:** `ExternalSliceQuery` narrows the candidate range to the segment bounds and intersects Lucene `PointValues` directly.

All lookup paths retain the highest score per matching document, skip sorting when doc IDs are already strictly increasing, respect `liveDocs`, and expose Block-Max WAND (`advanceShallow`/`getMaxScore`).

---

## How Murmur3 Shard Partitioning & Safety Fallbacks Work

In `coordinator` mode, each shard normally intersects the full sorted list of candidate IDs with its local Lucene points. The plugin keeps the highest score for each ID. This also works when the Elasticsearch `_id` and external ID differ or a writer supplies optional custom routing.

[Partitioning is opt-in](QUERY_REFERENCE.md#optional-coordinator-partitioning). The index setting `index.external_knn.routing_id_field` must match the query's `id_field`. It declares that every document uses `Long.toString(id)` as `_id` and default routing. A wrong declaration can exclude matching documents because neither condition can be inferred from index metadata.

1. `target_index` must resolve to one standard index or a single-target alias without routing overrides. Data streams, join fields, required routing, routing paths, partitioned routing and active resharding disable partitioning.
2. `ShardPartitioner` uses `IndexRouting.fromIndexMetadata(meta).getShard(Long.toString(id), null)` to group hits by shard. It sorts and deduplicates each slice and delta-encodes IDs for transport.
3. Each data shard verifies the index UUID, shard count, resharding state and resolved field name before using its slice. If a check fails, the shard sorts and deduplicates the full list and checks all candidates.

---

## Adding a New Backend Driver

1. Create a new Gradle subproject `driver-<backend>/` depending only on `api project(':core')`.
2. Implement `KnnDriverFactory`, `KnnDriver`, and an immutable `Writeable` + XContent `DriverQueryOptions` value object.
3. Add `implementation project(':driver-<backend>')` to [plugin/build.gradle](../plugin/build.gradle), register the factory in [ExternalKnnPlugin.java](../plugin/src/main/java/org/elasticsearch/plugin/externalknn/ExternalKnnPlugin.java), add the module JAR to `verifyPluginBundle`, and add a driver guide under `docs/`.
