// Copyright 2026 Eray Arslan and contributors
// Licensed under the Apache License, Version 2.0.

//go:build amd64

package main

import (
	"math"
	"testing"

	"golang.org/x/sys/cpu"
)

func TestDotProductSimdParity(t *testing.T) {
	lengths := []int{0, 1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 767, 768, 769, 1024, 1536}
	for _, n := range lengths {
		a := make([]float32, n)
		b := make([]float32, n)
		if n > 0 {
			fillNormalizedVector(a, 42, uint64(n)+1)
			fillNormalizedVector(b, 99, uint64(n)+7)
		}
		scalar := dotProduct8(a, b)
		if cpu.X86.HasAVX2 && cpu.X86.HasFMA {
			got := dotProductAVX2(a, b)
			if diff := math.Abs(float64(got - scalar)); diff > 1e-5 {
				t.Fatalf("len=%d avx2=%g scalar=%g diff=%g", n, got, scalar, diff)
			}
		}
		if cpu.X86.HasAVX512F && cpu.X86.HasFMA {
			got := dotProductAVX512(a, b)
			if diff := math.Abs(float64(got - scalar)); diff > 1e-5 {
				t.Fatalf("len=%d avx512=%g scalar=%g diff=%g", n, got, scalar, diff)
			}
		}
	}
	t.Logf("active SIMD backend: %s (avx2=%v fma=%v avx512f=%v)", dotBackendName, cpu.X86.HasAVX2, cpu.X86.HasFMA, cpu.X86.HasAVX512F)
}

var benchSink float32

func BenchmarkDotProduct768(b *testing.B) {
	a := make([]float32, 768)
	v := make([]float32, 768)
	fillNormalizedVector(a, 42, 1)
	fillNormalizedVector(v, 42, 2)

	b.Run("scalar", func(b *testing.B) {
		var sum float32
		for i := 0; i < b.N; i++ {
			sum += dotProduct8(a, v)
		}
		benchSink = sum
	})
	if cpu.X86.HasAVX2 && cpu.X86.HasFMA {
		b.Run("avx2-fma", func(b *testing.B) {
			var sum float32
			for i := 0; i < b.N; i++ {
				sum += dotProductAVX2(a, v)
			}
			benchSink = sum
		})
	}
	if cpu.X86.HasAVX512F && cpu.X86.HasFMA {
		b.Run("avx512f", func(b *testing.B) {
			var sum float32
			for i := 0; i < b.N; i++ {
				sum += dotProductAVX512(a, v)
			}
			benchSink = sum
		})
	}
}
