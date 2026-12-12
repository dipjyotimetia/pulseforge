package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/dipjyotimetia/pulseforge/internal/adapters/kafka"
	"github.com/dipjyotimetia/pulseforge/pkg/adaptersdk"
)

func main() {
	socket := flag.String("socket", "", "Unix domain socket path for gRPC")
	flag.Parse()
	if *socket == "" {
		fmt.Fprintln(os.Stderr, "-socket is required")
		os.Exit(2)
	}
	if err := run(*socket); err != nil {
		fmt.Fprintln(os.Stderr, "kafka-adapter:", err)
		os.Exit(1)
	}
}

// run serves the Kafka adapter on socket until SIGINT or SIGTERM. Serve
// ends open streams, cancels their ops and closes the broker on the way
// out.
func run(socket string) error {
	if err := os.RemoveAll(socket); err != nil {
		return err
	}
	lis, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	defer os.Remove(socket)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Serve returns ctx.Err() once a signal stops it: a clean exit.
	if err := adaptersdk.Serve(ctx, lis, kafka.NewHandler(kafka.NewMemory())); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
