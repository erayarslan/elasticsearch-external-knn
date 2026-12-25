// Copyright 2026 Eray Arslan and contributors
// Licensed under the Apache License, Version 2.0.

//go:build amd64

package main

import (
	"context"

	"golang.org/x/sys/cpu"
)

//go:noescape
func dotProductAVX512Asm(a, b *float32, n int) float32

//go:noescape
func dotProductAVX2Asm(a, b *float32, n int) float32

type dotBackendKind int

const (
	dotBackendScalar dotBackendKind = iota
	dotBackendAVX2
	dotBackendAVX512
)

var (
	activeDotBackend = dotBackendScalar
	dotBackendName   = "scalar"
)

func init() {
	if cpu.X86.HasAVX512F && cpu.X86.HasFMA {
		activeDotBackend = dotBackendAVX512
		dotBackendName = "avx512f"
	} else if cpu.X86.HasAVX2 && cpu.X86.HasFMA {
		activeDotBackend = dotBackendAVX2
		dotBackendName = "avx2-fma"
	}
}

func dotProductAVX512(a, b []float32) float32 {
	n := len(a)
	if n == 0 || len(b) < n {
		return 0
	}
	return clampCosine(dotProductAVX512Asm(&a[0], &b[0], n))
}

func dotProductAVX2(a, b []float32) float32 {
	n := len(a)
	if n == 0 || len(b) < n {
		return 0
	}
	return clampCosine(dotProductAVX2Asm(&a[0], &b[0], n))
}

func scoreVectorsBatch(ctx context.Context, qNorm []float32, store *VectorStore, ids []int64, scores []float32) ([]int32, bool) {
	dims := store.dims
	if dims <= 0 || len(qNorm) < dims {
		return nil, true
	}
	data := store.data
	denseRows := store.denseRows
	denseLen := int64(len(denseRows))
	sparse := store.sparse
	qPtr := &qNorm[0]

	var missing []int32
	switch activeDotBackend {
	case dotBackendAVX512:
		for i, id := range ids {
			if (i&255) == 0 && ctx.Err() != nil {
				return nil, false
			}
			var row int32 = -1
			if id >= 0 && id < denseLen {
				row = denseRows[id]
			} else if sparse != nil {
				if r, ok := sparse[id]; ok {
					row = r
				}
			}
			if row < 0 {
				scores[i] = 0.0
				missing = append(missing, int32(i))
				continue
			}
			scores[i] = clampCosine(dotProductAVX512Asm(qPtr, &data[int(row)*dims], dims))
		}
	case dotBackendAVX2:
		for i, id := range ids {
			if (i&255) == 0 && ctx.Err() != nil {
				return nil, false
			}
			var row int32 = -1
			if id >= 0 && id < denseLen {
				row = denseRows[id]
			} else if sparse != nil {
				if r, ok := sparse[id]; ok {
					row = r
				}
			}
			if row < 0 {
				scores[i] = 0.0
				missing = append(missing, int32(i))
				continue
			}
			scores[i] = clampCosine(dotProductAVX2Asm(qPtr, &data[int(row)*dims], dims))
		}
	default:
		return scoreVectorsBatchScalar(ctx, qNorm, store, ids, scores)
	}
	return missing, true
}
