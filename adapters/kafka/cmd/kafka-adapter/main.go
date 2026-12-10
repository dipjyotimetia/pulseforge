package main

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/dipjyotimetia/pulseforge/adapters/kafka"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"google.golang.org/grpc"
)

func main() {
	socket := flag.String("socket", "", "Unix domain socket path for gRPC")
	flag.Parse()
	if *socket == "" {
		fmt.Fprintln(os.Stderr, "-socket is required")
		os.Exit(2)
	}
	if err := os.RemoveAll(*socket); err != nil {
		panic(err)
	}
	lis, err := net.Listen("unix", *socket)
	if err != nil {
		panic(err)
	}
	srv := grpc.NewServer()
	adapterv0.RegisterAdapterServer(srv, kafka.New(kafka.NewMemory()))
	go func() {
		if err := srv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			panic(err)
		}
	}()
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	<-ch
	srv.GracefulStop()
	_ = os.Remove(*socket)
}
