package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"github.com/dipjyotimetia/pulseforge/worker"
	"google.golang.org/protobuf/proto"
)

func main() {
	addr := flag.String("controller", "127.0.0.1:7443", "controller address")
	runID := flag.String("run", "", "run id")
	planPath := flag.String("plan", "plan.pb", "compiled plan")
	digest := flag.String("plan-digest", "", "expected plan digest hex")
	allow := flag.String("allow", "127.0.0.1", "comma-separated allowlist")
	maxN := flag.Uint64("max-arrivals", 0, "arrival cap")
	executors := flag.Int("executors", 1, "executor count")
	shards := flag.Uint("shard-count", 1, "shard count")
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
	if *digest != "" {
		got, err := canonical.DigestHex(&plan)
		if err != nil || got != *digest {
			fmt.Fprintf(os.Stderr, "plan digest %s want %s\n", got, *digest)
			os.Exit(3)
		}
	}
	err = worker.Run(context.Background(), worker.Options{
		Address:     *addr,
		RunID:       *runID,
		Plan:        &plan,
		AllowHosts:  splitAllow(*allow),
		MaxArrivals: *maxN,
		Executors:   *executors,
		ShardCount:  uint32(*shards),
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func splitAllow(s string) []string {
	var out []string
	start := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == ',' {
			part := s[start:i]
			if part != "" {
				out = append(out, part)
			}
			start = i + 1
		}
	}
	return out
}
