// Copyright 2026 Eray Arslan and contributors
// Licensed under the Apache License, Version 2.0.

package main

import (
	"context"
	"crypto/subtle"
	"math"
	"strings"
	"sync/atomic"
	"time"

	"github.com/relfishere/elasticsearch-external-knn/examples/rescore-engine-go/pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// VectorStore stores pre-L2-normalized float32 embeddings in a single contiguous slab so
// cosine similarity reduces to a pure L1/L2-cache-friendly dot product with zero read locks.
type VectorStore struct {
	dims      int
	numDocs   int
	data      []float32 // row i occupies data[i*dims : (i+1)*dims]
	denseRows []int32   // fast O(1) lookup for doc IDs in [0, len(denseRows)); -1 means absent
	sparse    map[int64]int32
}

// NewSyntheticVectorStore generates deterministic L2-normalized vectors for doc IDs 1..numDocs
// using SplitMix64 (matching ExternalRescoreVsEsRescoreBenchmark.java bit-for-bit).
func NewSyntheticVectorStore(numDocs, dims int, seed int64) *VectorStore {
	if numDocs < 0 || dims <= 0 {
		panic("numDocs must be >= 0 and dims must be > 0")
	}
	if numDocs > 0 && dims > math.MaxInt/numDocs {
		panic("numDocs * dims overflows int")
	}
	data := make([]float32, numDocs*dims)
	denseRows := make([]int32, numDocs+1)
	for i := range denseRows {
		denseRows[i] = -1
	}

	for docID := 1; docID <= numDocs; docID++ {
		row := docID - 1
		denseRows[docID] = int32(row)
		fillNormalizedVector(data[row*dims:(row+1)*dims], uint64(seed), uint64(docID))
	}

	return &VectorStore{
		dims:      dims,
		numDocs:   numDocs,
		data:      data,
		denseRows: denseRows,
	}
}

// NewMapVectorStore builds a VectorStore from arbitrary ID -> vector pairs (useful for tests/custom loaders).
func NewMapVectorStore(dims int, vectors map[int64][]float32) *VectorStore {
	if dims <= 0 {
		panic("dims must be > 0")
	}
	data := make([]float32, 0, len(vectors)*dims)
	sparse := make(map[int64]int32, len(vectors))
	row := int32(0)
	for id, v := range vectors {
		if len(v) != dims {
			panic("vector dimension mismatch in NewMapVectorStore")
		}
		off := len(data)
		data = append(data, make([]float32, dims)...)
		copy(data[off:off+dims], v)
		if !normalizeInPlace(data[off : off+dims]) {
			panic("vector must be finite with non-zero L2 norm in NewMapVectorStore")
		}
		sparse[id] = row
		row++
	}
	return &VectorStore{
		dims:    dims,
		numDocs: int(row),
		data:    data,
		sparse:  sparse,
	}
}

func (s *VectorStore) Dims() int    { return s.dims }
func (s *VectorStore) NumDocs() int { return s.numDocs }

func (s *VectorStore) lookupRow(id int64) int32 {
	if id >= 0 && id < int64(len(s.denseRows)) {
		return s.denseRows[id]
	}
	if s.sparse != nil {
		if row, ok := s.sparse[id]; ok {
			return row
		}
	}
	return -1
}

// CosineRescoreServer implements externalknn.rescore.v1.RescoreEngine over standard gRPC.
type CosineRescoreServer struct {
	store          *VectorStore
	authEnabled    bool
	authTokenBytes []byte
	authBearerBytes []byte
	requestsTotal  atomic.Uint64
	docsScored     atomic.Uint64
}

func NewCosineRescoreServer(store *VectorStore, authToken string) *CosineRescoreServer {
	trimmed := strings.TrimSpace(authToken)
	if authToken != "" && trimmed == "" {
		panic("authToken must not be whitespace-only")
	}
	srv := &CosineRescoreServer{store: store}
	if trimmed != "" {
		srv.authEnabled = true
		srv.authTokenBytes = []byte(trimmed)
		srv.authBearerBytes = []byte("Bearer " + trimmed)
	}
	return srv
}

func (s *CosineRescoreServer) RequestsTotal() uint64 { return s.requestsTotal.Load() }
func (s *CosineRescoreServer) DocsScored() uint64    { return s.docsScored.Load() }

func (s *CosineRescoreServer) Rescore(ctx context.Context, req *pb.RescoreRequest) (*pb.RescoreResponse, error) {
	if s.authEnabled {
		if err := s.verifyAuth(ctx); err != nil {
			return nil, err
		}
	}
	if len(req.QueryVector) != s.store.dims {
		return nil, status.Errorf(
			codes.InvalidArgument,
			"query_vector dimensions [%d] do not match engine dimensions [%d]",
			len(req.QueryVector),
			s.store.dims,
		)
	}

	start := time.Now()
	n := len(req.Ids)
	if n == 0 {
		return &pb.RescoreResponse{EngineTookUs: 0}, nil
	}

	// Normalize query vector once per shard RPC so cosine similarity = dot(qNorm, docNorm).
	// Avoid heap allocation for common dimensionalities (<= 1024).
	var qStack [1024]float32
	var qNorm []float32
	if s.store.dims <= len(qStack) {
		qNorm = qStack[:s.store.dims]
	} else {
		qNorm = make([]float32, s.store.dims)
	}
	copy(qNorm, req.QueryVector)
	if !normalizeInPlace(qNorm) {
		return nil, status.Error(codes.InvalidArgument, "query_vector must have non-zero L2 norm")
	}

	scores := make([]float32, n)
	missing, ok := scoreVectorsBatch(ctx, qNorm, s.store, req.Ids, scores)
	if !ok {
		return nil, status.FromContextError(ctx.Err()).Err()
	}

	s.requestsTotal.Add(1)
	s.docsScored.Add(uint64(n))

	return &pb.RescoreResponse{
		Scores:         scores,
		MissingIndices: missing,
		EngineTookUs:   time.Since(start).Microseconds(),
	}, nil
}

func scoreVectorsBatchScalar(ctx context.Context, qNorm []float32, store *VectorStore, ids []int64, scores []float32) ([]int32, bool) {
	var missing []int32
	dims := store.dims
	data := store.data
	for i, id := range ids {
		if (i&255) == 0 && ctx.Err() != nil {
			return nil, false
		}
		row := store.lookupRow(id)
		if row < 0 {
			scores[i] = 0.0
			missing = append(missing, int32(i))
			continue
		}
		off := int(row) * dims
		scores[i] = dotProduct8(qNorm, data[off:off+dims])
	}
	return missing, true
}

func clampCosine(sum float32) float32 {
	if sum > 1.0 {
		return 1.0
	}
	if sum < -1.0 {
		return -1.0
	}
	return sum
}

func (s *CosineRescoreServer) verifyAuth(ctx context.Context) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing authorization metadata")
	}
	vals := md.Get("authorization")
	for _, v := range vals {
		vb := []byte(v)
		if subtle.ConstantTimeCompare(vb, s.authBearerBytes) == 1 ||
			subtle.ConstantTimeCompare(vb, s.authTokenBytes) == 1 {
			return nil
		}
	}
	return status.Error(codes.Unauthenticated, "invalid authorization token")
}

// dotProduct8 computes an 8-way unrolled float32 dot product over equal-length slices,
// eliminating loop overhead and bounds checks in the inner hot loop.
func dotProduct8(a, b []float32) float32 {
	n := len(a)
	if n == 0 || len(b) < n {
		return 0
	}
	_ = b[n-1]
	var s0, s1, s2, s3, s4, s5, s6, s7 float32
	i := 0
	for ; i+7 < n; i += 8 {
		s0 += a[i] * b[i]
		s1 += a[i+1] * b[i+1]
		s2 += a[i+2] * b[i+2]
		s3 += a[i+3] * b[i+3]
		s4 += a[i+4] * b[i+4]
		s5 += a[i+5] * b[i+5]
		s6 += a[i+6] * b[i+6]
		s7 += a[i+7] * b[i+7]
	}
	sum := (s0 + s1) + (s2 + s3) + (s4 + s5) + (s6 + s7)
	for ; i < n; i++ {
		sum += a[i] * b[i]
	}
	if sum > 1.0 {
		return 1.0
	}
	if sum < -1.0 {
		return -1.0
	}
	return sum
}

// fillNormalizedVector matches Java SplitMix64 vector generation bit-for-bit so ES native
// dense_vector rescore and Go external_rescore score identical embeddings.
func fillNormalizedVector(dst []float32, seed, key uint64) {
	state := seed + key*0x9e3779b97f4a7c15
	var sumSq float64
	for i := range dst {
		state += 0x9e3779b97f4a7c15
		z := state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z = z ^ (z >> 31)
		// Map upper 24 bits to [-1.0, 1.0)
		u := float32(z>>40) / float32(1<<24)
		val := u*2.0 - 1.0
		dst[i] = val
		sumSq += float64(val) * float64(val)
	}
	invNorm := 1.0 / math.Sqrt(sumSq)
	for i := range dst {
		dst[i] = float32(float64(dst[i]) * invNorm)
	}
}

func normalizeInPlace(v []float32) bool {
	var sumSq float64
	for _, x := range v {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return false
		}
		sumSq += float64(x) * float64(x)
	}
	if sumSq <= 0 || math.IsNaN(sumSq) || math.IsInf(sumSq, 0) {
		return false
	}
	invNorm := 1.0 / math.Sqrt(sumSq)
	if math.IsNaN(invNorm) || math.IsInf(invNorm, 0) {
		return false
	}
	for i := range v {
		scaled := float32(float64(v[i]) * invNorm)
		if math.IsNaN(float64(scaled)) || math.IsInf(float64(scaled), 0) {
			return false
		}
		v[i] = scaled
	}
	return true
}
