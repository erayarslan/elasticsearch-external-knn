# Example Go `RescoreEngine` Service

Reference Go implementation of [`proto/externalknn/rescore/v1/rescore.proto`](../../proto/externalknn/rescore/v1/rescore.proto) built on standard `google.golang.org/grpc` + `google.golang.org/protobuf` (`protowire`).

## Features
- Implements `/externalknn.rescore.v1.RescoreEngine/Rescore` and `grpc.health.v1.Health`.
- Stores L2-normalized `float32` embeddings in a contiguous memory slab with O(1) dense ID lookup and runtime-dispatched **AVX-512F / AVX2+FMA** SIMD dot product assembly (`dot_amd64.s`, ~8× faster than scalar, with portable 8-way unrolled scalar fallback on non-`amd64` / non-AVX2 CPUs).
- Deterministic SplitMix64 vector generator (`--docs`, `--dims`, `--seed`) matching the Java benchmark so ES native `dense_vector` rescore and Go `external_rescore` score identical vectors.
- Propagates cancellation via `ctx.Err()`, validates query vector dimensions (`INVALID_ARGUMENT`), and supports optional Bearer token authentication (`--auth-token`).

## Quick Start

```bash
cd examples/rescore-engine-go
go test -v -bench=BenchmarkDotProduct768 ./...
go build -o rescore-engine-go .
./rescore-engine-go --listen 0.0.0.0:50051 --http-ready 127.0.0.1:50052 --docs 100000 --dims 768 --seed 42
```

## Generating Standard `protoc` / `buf` Stubs

The canonical [`proto/externalknn/rescore/v1/rescore.proto`](../../proto/externalknn/rescore/v1/rescore.proto) contains zero language-specific options. Use [`buf.gen.yaml`](buf.gen.yaml) (managed mode) or `protoc --go_opt=M...` to generate Go or Java stubs without modifying the `.proto` file.
