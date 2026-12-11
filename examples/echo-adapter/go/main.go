package main

import (
	"flag"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/dipjyotimetia/pulseforge/examples/echo-adapter/go/echo"
	"google.golang.org/grpc"
)

func main() {
	socket := flag.String("socket", "/tmp/pulseforge-echo.sock", "Unix domain socket path for gRPC")
	flag.Parse()

	if err := os.RemoveAll(*socket); err != nil {
		panic(err)
	}

	lis, err := net.Listen("unix", *socket)
	if err != nil {
		panic(err)
	}

	srv := grpc.NewServer()
	echo.NewServer().Register(srv)

	go func() {
		if err := srv.Serve(lis); err != nil {
			panic(err)
		}
	}()

	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	<-ch
	srv.GracefulStop()
	_ = os.Remove(*socket)
}
