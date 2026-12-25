// Copyright 2026 Eray Arslan and contributors
// Licensed under the Apache License, Version 2.0.

//go:build amd64

#include "textflag.h"

// func dotProductAVX512Asm(a, b *float32, n int) float32
//
// Computes the float32 dot product of a[0:n] and b[0:n] using 4x unrolled
// AVX-512F FMA accumulators (64 floats/iter), 16-float ZMM tail, and scalar FMA tail.
// Uses only AVX-512F + FMA instructions (no AVX-512DQ required).
TEXT ·dotProductAVX512Asm(SB), NOSPLIT, $0-28
	MOVQ a+0(FP), AX
	MOVQ b+8(FP), BX
	MOVQ n+16(FP), CX

	// Zero Z0..Z3 via 128-bit VXORPS Xn (baseline AVX; zero-extends all 512 bits without AVX512DQ).
	VXORPS X0, X0, X0
	VXORPS X1, X1, X1
	VXORPS X2, X2, X2
	VXORPS X3, X3, X3

	CMPQ CX, $64
	JL tail16_512

loop64_512:
	VMOVUPS 0(AX), Z4
	VFMADD231PS 0(BX), Z4, Z0
	VMOVUPS 64(AX), Z5
	VFMADD231PS 64(BX), Z5, Z1
	VMOVUPS 128(AX), Z6
	VFMADD231PS 128(BX), Z6, Z2
	VMOVUPS 192(AX), Z7
	VFMADD231PS 192(BX), Z7, Z3

	ADDQ $256, AX
	ADDQ $256, BX
	SUBQ $64, CX
	CMPQ CX, $64
	JGE loop64_512

tail16_512:
	VADDPS Z1, Z0, Z0
	VADDPS Z3, Z2, Z2
	VADDPS Z2, Z0, Z0

	CMPQ CX, $16
	JL reduce_512

loop16_512:
	VMOVUPS 0(AX), Z4
	VFMADD231PS 0(BX), Z4, Z0
	ADDQ $64, AX
	ADDQ $64, BX
	SUBQ $16, CX
	CMPQ CX, $16
	JGE loop16_512

reduce_512:
	// Fold 512-bit Z0 -> 256-bit Y0 -> 128-bit X0 -> scalar float32 in X0[0].
	VEXTRACTF64X4 $1, Z0, Y1
	VADDPS Y1, Y0, Y0
	VEXTRACTF128 $1, Y0, X1
	VADDPS X1, X0, X0
	VHADDPS X0, X0, X0
	VHADDPS X0, X0, X0

	TESTQ CX, CX
	JLE done_512

scalar_512:
	VMOVSS 0(AX), X1
	VFMADD231SS 0(BX), X1, X0
	ADDQ $4, AX
	ADDQ $4, BX
	DECQ CX
	JNZ scalar_512

done_512:
	VZEROUPPER
	MOVSS X0, ret+24(FP)
	RET

// func dotProductAVX2Asm(a, b *float32, n int) float32
//
// Computes the float32 dot product of a[0:n] and b[0:n] using 4x unrolled
// AVX2 + FMA accumulators (32 floats/iter), 8-float YMM tail, and scalar FMA tail.
TEXT ·dotProductAVX2Asm(SB), NOSPLIT, $0-28
	MOVQ a+0(FP), AX
	MOVQ b+8(FP), BX
	MOVQ n+16(FP), CX

	VXORPS Y0, Y0, Y0
	VXORPS Y1, Y1, Y1
	VXORPS Y2, Y2, Y2
	VXORPS Y3, Y3, Y3

	CMPQ CX, $32
	JL tail8_avx2

loop32_avx2:
	VMOVUPS 0(AX), Y4
	VFMADD231PS 0(BX), Y4, Y0
	VMOVUPS 32(AX), Y5
	VFMADD231PS 32(BX), Y5, Y1
	VMOVUPS 64(AX), Y6
	VFMADD231PS 64(BX), Y6, Y2
	VMOVUPS 96(AX), Y7
	VFMADD231PS 96(BX), Y7, Y3

	ADDQ $128, AX
	ADDQ $128, BX
	SUBQ $32, CX
	CMPQ CX, $32
	JGE loop32_avx2

tail8_avx2:
	VADDPS Y1, Y0, Y0
	VADDPS Y3, Y2, Y2
	VADDPS Y2, Y0, Y0

	CMPQ CX, $8
	JL reduce_avx2

loop8_avx2:
	VMOVUPS 0(AX), Y4
	VFMADD231PS 0(BX), Y4, Y0
	ADDQ $32, AX
	ADDQ $32, BX
	SUBQ $8, CX
	CMPQ CX, $8
	JGE loop8_avx2

reduce_avx2:
	VEXTRACTF128 $1, Y0, X1
	VADDPS X1, X0, X0
	VHADDPS X0, X0, X0
	VHADDPS X0, X0, X0

	TESTQ CX, CX
	JLE done_avx2

scalar_avx2:
	VMOVSS 0(AX), X1
	VFMADD231SS 0(BX), X1, X0
	ADDQ $4, AX
	ADDQ $4, BX
	DECQ CX
	JNZ scalar_avx2

done_avx2:
	VZEROUPPER
	MOVSS X0, ret+24(FP)
	RET
