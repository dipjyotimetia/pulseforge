package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/controller"
	"google.golang.org/protobuf/proto"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:7443", "listen address")
	runID := flag.String("run", "", "run id")
	planPath := flag.String("plan", "plan.pb", "compiled plan")
	out := flag.String("out", "evidence", "merged evidence directory")
	shards := flag.Uint("shard-count", 1, "number of worker shards")
	ttl := flag.Duration("lease", 2*time.Second, "lease ttl")
	flag.Parse()
	if *runID == "" {
		fmt.Fprintln(os.Stderr, "run id is required")
		os.Exit(3)
	}
	raw, err := os.ReadFile(*planPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(3)
	}
	var plan planv0.Plan
	if err := proto.Unmarshal(raw, &plan); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(3)
	}
	ctl := controller.New(nil)
	if err := ctl.Open(controller.RunSpec{
		RunID:      *runID,
		Plan:       &plan,
		ShardCount: uint32(*shards),
		OutDir:     *out,
		LeaseTTL:   *ttl,
	}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(3)
	}
	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(3)
	}
	fmt.Println(lis.Addr().String())
	srv, err := ctl.Serve(lis)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(3)
	}
	defer srv.Stop()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := ctl.Wait(ctx, *runID); err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
