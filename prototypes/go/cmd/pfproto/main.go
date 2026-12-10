package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/dipjyotimetia/pulseforge/prototypes/go/internal/scheduler"
)

func main() {
	var (
		rate     = flag.Float64("rate", 1000, "target arrivals per second")
		duration = flag.Duration("duration", 3*time.Second, "run duration")
		workers  = flag.Int("workers", 4, "worker goroutines")
		url      = flag.String("url", "", "HTTP echo URL (http mode)")
		mode     = flag.String("mode", "http", "http or sidecar")
		socket   = flag.String("socket", "", "unix socket path (sidecar mode)")
		arrival  = flag.String("arrival", "constant", "constant or poisson")
		inflight = flag.Int("inflight", 256, "max in-flight ops (drop when full)")
		deadline = flag.Duration("deadline", 50*time.Millisecond, "per-op deadline (0 disables)")
		jsonOut  = flag.String("json", "", "write report JSON to path")
	)
	flag.Parse()

	cfg := scheduler.Config{
		Rate:        *rate,
		Duration:    *duration,
		Workers:     *workers,
		MaxInflight: *inflight,
		Arrival:     *arrival,
		Mode:        *mode,
		URL:         *url,
		Socket:      *socket,
		Deadline:    *deadline,
	}

	report, err := scheduler.Run(context.Background(), cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if *jsonOut != "" {
		if err := os.WriteFile(*jsonOut, data, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	fmt.Println(string(data))
}
