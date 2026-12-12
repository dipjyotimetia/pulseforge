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

	"github.com/dipjyotimetia/pulseforge/examples/echo-adapter/go/echo"
	"github.com/dipjyotimetia/pulseforge/pkg/adaptersdk"
)

func main() {
	socket := flag.String("socket", "/tmp/pulseforge-echo.sock", "Unix domain socket path for gRPC")
	flag.Parse()
	if err := run(*socket); err != nil {
		fmt.Fprintln(os.Stderr, "echo-adapter:", err)
		os.Exit(1)
	}
}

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
	if err := adaptersdk.Serve(ctx, lis, echo.NewServer()); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
