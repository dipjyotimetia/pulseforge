// Command refserver is a ground-truth latency HTTP/gRPC target (SPEC-06).
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/dipjyotimetia/pulseforge/internal/refserver"
)

func main() {
	httpAddr := flag.String("http", "127.0.0.1:8088", "HTTP listen address")
	grpcAddr := flag.String("grpc", "127.0.0.1:9088", "gRPC listen address")
	truthPath := flag.String("truth-log", "", "optional JSONL path for ground-truth service times")
	flag.Parse()

	srv, err := refserver.NewServer(*httpAddr, *grpcAddr, *truthPath)
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := srv.Start(ctx); err != nil {
		log.Fatal(err)
	}
	log.Printf("refserver http=%s grpc=%s", srv.HTTPAddr, srv.GRPCAddr)

	<-ctx.Done()
	if err := srv.Close(); err != nil {
		log.Printf("close: %v", err)
	}
	os.Exit(0)
}
