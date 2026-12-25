// Copyright 2026 Eray Arslan and contributors
// Licensed under the Apache License, Version 2.0.

//go:build !amd64

package main

import "context"

var dotBackendName = "scalar"

func scoreVectorsBatch(ctx context.Context, qNorm []float32, store *VectorStore, ids []int64, scores []float32) ([]int32, bool) {
	return scoreVectorsBatchScalar(ctx, qNorm, store, ids, scores)
}
