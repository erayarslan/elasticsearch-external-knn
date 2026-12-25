// Copyright 2026 Eray Arslan and contributors
// Licensed under the Apache License, Version 2.0.

package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/relfishere/elasticsearch-external-knn/examples/rescore-engine-go/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func main() {
	listenAddr := flag.String("listen", "127.0.0.1:50051", "gRPC listen address")
	httpReadyAddr := flag.String("http-ready", "", "optional HTTP readiness/metrics listen address (e.g. 127.0.0.1:50052)")
	numDocs := flag.Int("docs", 100000, "number of synthetic unit vectors to generate (IDs 1..docs)")
	dims := flag.Int("dims", 768, "vector dimensionality")
	seed := flag.Int64("seed", 42, "deterministic SplitMix64 seed matching benchmark")
	authToken := flag.String("auth-token", "", "optional expected Bearer API key")
	flag.Parse()

	if *numDocs < 0 {
		log.Fatalf("--docs must be >= 0, got %d", *numDocs)
	}
	if *dims <= 0 || *dims > 65536 {
		log.Fatalf("--dims must be in [1, 65536], got %d", *dims)
	}
	if *authToken != "" && strings.TrimSpace(*authToken) == "" {
		log.Fatalf("--auth-token must not be whitespace-only")
	}

	genStart := time.Now()
	log.Printf("Generating %d x %dd normalized float32 vectors (seed=%d)...", *numDocs, *dims, *seed)
	store := NewSyntheticVectorStore(*numDocs, *dims, *seed)
	memMiB := float64(len(store.data)*4+len(store.denseRows)*4) / (1024 * 1024)
	log.Printf("VectorStore ready in %s (%.1f MiB contiguous float32 RAM)", time.Since(genStart).Round(time.Millisecond), memMiB)

	lis, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", *listenAddr, err)
	}

	grpcServer := grpc.NewServer(
		grpc.ForceServerCodecV2(pb.FastProtoCodec()),
		grpc.MaxRecvMsgSize(16<<20),
		grpc.MaxSendMsgSize(16<<20),
		grpc.MaxConcurrentStreams(1024),
		grpc.InitialWindowSize(4<<20),
		grpc.InitialConnWindowSize(16<<20),
		grpc.ReadBufferSize(64<<10),
		grpc.WriteBufferSize(64<<10),
	)
	rescoreSrv := NewCosineRescoreServer(store, *authToken)
	pb.RegisterRescoreEngineServer(grpcServer, rescoreSrv)

	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus(pb.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcServer, healthSrv)

	var readySrv *http.Server
	if *httpReadyAddr != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(
				w,
				`{"status":"ready","docs":%d,"dims":%d,"simd":"%s","requests_total":%d,"docs_scored":%d}`+"\n",
				store.NumDocs(),
				store.Dims(),
				dotBackendName,
				rescoreSrv.RequestsTotal(),
				rescoreSrv.DocsScored(),
			)
		})
		readySrv = &http.Server{
			Addr:              *httpReadyAddr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       10 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       30 * time.Second,
		}
		go func() {
			if err := readySrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Printf("readiness HTTP server error: %v", err)
			}
		}()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		log.Printf("Shutting down RescoreEngine (requests=%d, docs_scored=%d)...", rescoreSrv.RequestsTotal(), rescoreSrv.DocsScored())
		healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
		if readySrv != nil {
			_ = readySrv.Close()
		}
		done := make(chan struct{})
		go func() {
			grpcServer.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			log.Printf("GracefulStop timed out after 5s; forcing Stop()")
			grpcServer.Stop()
		}
	}()

	log.Printf("RescoreEngine gRPC listening on %s (service=%s, simd=%s)", lis.Addr().String(), pb.ServiceName, dotBackendName)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("gRPC serve failed: %v", err)
	}
}
