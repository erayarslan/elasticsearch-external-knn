// Copyright 2026 Eray Arslan and contributors
// Licensed under the Apache License, Version 2.0.

package main

import (
	"context"
	"math"
	"net"
	"testing"

	"github.com/relfishere/elasticsearch-external-knn/examples/rescore-engine-go/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestRescoreEngineGrpcEndToEnd(t *testing.T) {
	store := NewMapVectorStore(4, map[int64][]float32{
		10: {1, 0, 0, 0},
		20: {0, 1, 0, 0},
		30: {-1, 0, 0, 0},
	})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	srv := grpc.NewServer(grpc.ForceServerCodecV2(pb.FastProtoCodec()))
	pb.RegisterRescoreEngineServer(srv, NewCosineRescoreServer(store, "bench-secret"))
	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, hs)
	go srv.Serve(lis)
	defer srv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Health check
	hc := healthpb.NewHealthClient(conn)
	hr, err := hc.Check(context.Background(), &healthpb.HealthCheckRequest{})
	if err != nil || hr.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("expected SERVING health, got %v err=%v", hr, err)
	}

	client := pb.NewRescoreEngineClient(conn)
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer bench-secret")

	resp, err := client.Rescore(ctx, &pb.RescoreRequest{
		QueryVector: []float32{1, 0, 0, 0},
		Ids:         []int64{10, 20, 30, 999},
		Params: map[string]pb.ParamValue{
			"collection": {Kind: pb.ParamKindString, StringValue: "catalog"},
		},
	})
	if err != nil {
		t.Fatalf("Rescore failed: %v", err)
	}
	if len(resp.Scores) != 4 {
		t.Fatalf("expected 4 scores, got %d", len(resp.Scores))
	}
	if math.Abs(float64(resp.Scores[0]-1.0)) > 1e-6 ||
		math.Abs(float64(resp.Scores[1]-0.0)) > 1e-6 ||
		math.Abs(float64(resp.Scores[2]-(-1.0))) > 1e-6 ||
		resp.Scores[3] != 0.0 {
		t.Fatalf("unexpected scores: %v", resp.Scores)
	}
	if len(resp.MissingIndices) != 1 || resp.MissingIndices[0] != 3 {
		t.Fatalf("expected missing_indices=[3], got %v", resp.MissingIndices)
	}

	// Dimension mismatch -> INVALID_ARGUMENT
	_, err = client.Rescore(ctx, &pb.RescoreRequest{
		QueryVector: []float32{1, 0},
		Ids:         []int64{10},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}

	// Missing and wrong auth tokens -> UNAUTHENTICATED
	_, err = client.Rescore(context.Background(), &pb.RescoreRequest{
		QueryVector: []float32{1, 0, 0, 0},
		Ids:         []int64{10},
	})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated for missing token, got %v", err)
	}
	wrongCtx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer wrong-secret")
	_, err = client.Rescore(wrongCtx, &pb.RescoreRequest{
		QueryVector: []float32{1, 0, 0, 0},
		Ids:         []int64{10},
	})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated for wrong token, got %v", err)
	}

	// Subnormal finite float32 query vector must normalize accurately in float64 without +Inf/NaN overflow
	subResp, err := client.Rescore(ctx, &pb.RescoreRequest{
		QueryVector: []float32{1e-40, 0, 0, 0},
		Ids:         []int64{10, 20},
	})
	if err != nil {
		t.Fatalf("subnormal Rescore failed: %v", err)
	}
	if len(subResp.Scores) != 2 || math.IsNaN(float64(subResp.Scores[0])) || math.Abs(float64(subResp.Scores[0]-1.0)) > 1e-6 {
		t.Fatalf("expected finite cosine 1.0 for subnormal query vector, got %v", subResp.Scores)
	}
	if math.IsNaN(float64(subResp.Scores[1])) || math.Abs(float64(subResp.Scores[1])) > 1e-6 {
		t.Fatalf("expected finite cosine 0.0 for orthogonal subnormal query vector, got %v", subResp.Scores)
	}
}

func TestPbWireValidationAndBounds(t *testing.T) {
	// Invalid wire type on RescoreResponse.scores (field 1, wire type 0 varint instead of fixed32/bytes)
	var badResp pb.RescoreResponse
	if err := pb.UnmarshalResponse([]byte{0x08, 0x01}, &badResp); err == nil {
		t.Fatalf("expected wire-type error for varint on RescoreResponse.scores")
	}

	// Invalid wire type on RescoreRequest.params map entry (field 4, wire type 0 instead of length-delimited)
	var badReq pb.RescoreRequest
	if err := pb.UnmarshalRequest([]byte{0x20, 0x01}, &badReq); err == nil {
		t.Fatalf("expected wire-type error for varint on RescoreRequest.params")
	}

	// Round-trip request + response with all ParamValue kinds
	origReq := &pb.RescoreRequest{
		QueryVector: []float32{0.5, -0.5},
		Ids:         []int64{7, 8},
		DocScores:   []float32{1.25, 0.75},
		Params: map[string]pb.ParamValue{
			"s": {Kind: pb.ParamKindString, StringValue: "ok"},
			"i": {Kind: pb.ParamKindInt64, Int64Value: -42},
			"d": {Kind: pb.ParamKindDouble, DoubleValue: 3.5},
			"b": {Kind: pb.ParamKindBool, BoolValue: true},
		},
	}
	raw := pb.MarshalRequest(origReq)
	var decReq pb.RescoreRequest
	if err := pb.UnmarshalRequest(raw, &decReq); err != nil {
		t.Fatalf("UnmarshalRequest: %v", err)
	}
	if len(decReq.Ids) != 2 || decReq.Ids[0] != 7 || decReq.Params["i"].Int64Value != -42 || !decReq.Params["b"].BoolValue {
		t.Fatalf("unexpected decoded request: %+v", decReq)
	}
}
