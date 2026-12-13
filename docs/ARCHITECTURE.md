# Architecture & Execution Modes

> Back to [README](../README.md) · [Configuration & Operations](CONFIGURATION.md) · [Query Reference](QUERY_REFERENCE.md) · [Benchmarks](../benchmark/README.md)

## Multi-Module Driver Layout

```text
elasticsearch-external-knn/
├── core/            # ES query/Lucene engine + Driver SPI (zero backend driver imports)
│   ├── spi/         #   KnnDriverFactory, KnnDriver, DriverCapabilities, DriverQueryOptions, DriverRegistry
│   ├── model/       #   KnnSearchRequest, ShardContext, KnnHitList, ExecutionMode, DistanceMetric, ScoreNormalization
│   ├── engine/      #   ExternalKnnService (named provider registry, dynamic settings, keystore snapshot/reload, RFC 7234 headers)
│   ├── http/        #   HttpClientSupport (ClientLease, graceful retirement, PEM TLS) + BoundedByteArraySubscriber
│   ├── util/        #   HitGatherer (primitive top-k min-heap gatherer)
│   └── es/          #   ExternalKnnQueryBuilder, ExternalScoreQueryBuilder (VLong delta transport),
│                    #   ExternalSliceQuery (Lucene BKD PointValues + Block-Max WAND),
│                    #   ExternalShardKnnQuery (lazy Lucene rewrite hook), ShardPartitioner (Murmur3)
├── driver-redis/    # Depends ONLY on :core — AsyncRedisKnnClient, RedisEventLoop, Resp2Codec, Sentinel/Cluster
├── driver-qdrant/   # Depends ONLY on :core — AsyncQdrantClient (HTTP/2 + TLS + scatter-gather), QdrantCodec, QdrantScoreConverter
├── driver-milvus/   # Depends ONLY on :core — AsyncMilvusClient (HTTP/2 + TLS + scatter-gather), MilvusCodec, MilvusScoreConverter
├── driver-vespa/    # Depends ONLY on :core — AsyncVespaClient (HTTP/2 + TLS), VespaCodec (YQL + streaming JSON)
├── plugin/          # Thin assembly: ExternalKnnPlugin + entitlement-policy.yaml + bundlePlugin + verifyPluginBundle
├── docs/            # Architecture, configuration, query reference, and driver guides (REDIS, QDRANT, MILVUS, VESPA)
└── benchmark/       # Sequential isolated 5-engine benchmark suite + SVG charts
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
               ▼ (Pass 2: ShardPartitioner Murmur3 bucket + sort/dedup ──▶ ~k / N hits per shard)
           ExternalScoreQueryBuilder (per-shard writeVLong delta slices)
               │
               ├──▶ ES Shard 0 ──▶ ExternalSliceQuery (BKD PointValues.intersect) ──▶ BM25 + KNN + Aggs + Rescore
               ├──▶ ES Shard 1 ──▶ ExternalSliceQuery (BKD PointValues.intersect) ──▶ BM25 + KNN + Aggs + Rescore
               └──▶ ES Shard N ──▶ ExternalSliceQuery (BKD PointValues.intersect) ──▶ BM25 + KNN + Aggs + Rescore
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
| **Total Vector Candidates Across `N` ES Shards** | `<= k` total (`~k / N` hits per ES shard on average after Murmur3 `ShardPartitioner` bucketing). | Up to **`N × k`** total across the index (reduced to `size` during Elasticsearch Query-Then-Fetch). |
| **Native Elasticsearch Equivalent** | Top-level `"knn": { "k": ... }` search section (global top-`k` phase before merging with `"query"`). | Query-DSL `"knn": { "k": ... }` inside `"query": { "bool": { "should": [...] } }` (Lucene `KnnVectorQuery` gathers `k` local hits per shard). |
| **Effect on `hits.total`, `aggs`, `rescore` & Hybrid / ES Filters** | Downstream BM25 fusion, aggregations, `rescore`, and ES-only filters see only the **`<= k` global** vector hits. | Downstream BM25 fusion, aggregations, `rescore`, and ES-only filters see up to **`N × k`** candidates—higher candidate recall for hybrid or ES-filtered queries, and larger `hits.total` / aggregation bucket counts for the same `k`. |
| **Choosing `k`** | Pass the exact global vector hit budget you want across the index. | Pass the per-shard candidate budget you want (keep `k` as-is to match ES `bool.should` query-DSL `knn` recall, or scale down toward `ceil(global_k / N)` for a tighter total candidate budget). |

---

## How Murmur3 Shard Partitioning & Safety Fallbacks Work

In `coordinator` mode, when `target_index` is provided and resolves in `ClusterState` to a concrete `IndexMode.STANDARD` index (or single-target alias without routing overrides):
1. `ShardPartitioner` computes each hit's exact ES shard via `IndexRouting.fromIndexMetadata(meta).getShard(Long.toString(extId), null)`, matching Elasticsearch's Murmur3 `_id` routing formula.
2. Each shard slice is sorted ascending by non-negative `long` ID (deduplicating repeated IDs by keeping the highest score) and delta-encoded on the transport wire via `writeVLong`.
3. On each data shard, `ExternalScoreQueryBuilder` verifies `indexUuid`, shard count, and absence of active resharding before slicing `[shardOffsets[shardId], shardOffsets[shardId + 1])`.
4. If `target_index` is omitted, points to a multi-index alias, data stream, join-field index, custom-routing/routing-partitioned index, or fails the `indexUuid`/resharding check on a shard, the plugin safely falls back to scanning the full globally sorted hit list on every shard.

---

## Adding a New Backend Driver

1. Create a new Gradle subproject `driver-<backend>/` depending only on `api project(':core')`.
2. Implement `KnnDriverFactory`, `KnnDriver`, and an immutable `Writeable` + XContent `DriverQueryOptions` value object.
3. Add `implementation project(':driver-<backend>')` to [plugin/build.gradle](../plugin/build.gradle), register the factory in [ExternalKnnPlugin.java](../plugin/src/main/java/org/elasticsearch/plugin/externalknn/ExternalKnnPlugin.java), add the module JAR to `verifyPluginBundle`, and add a driver guide under `docs/`.
