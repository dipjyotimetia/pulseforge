package run

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dipjyotimetia/pulseforge/engine/record"
)

// promQuantiles are the latency quantiles exposed per series.
var promQuantiles = []float64{50, 90, 95, 99, 99.9}

// serveMetrics exposes the recorder's live counters and latency quantiles in
// the Prometheus text format on addr until ctx ends. It returns the bound
// address.
func serveMetrics(ctx context.Context, addr, runID string, rec *record.Recorder) (string, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return "", fmt.Errorf("run: metrics listen: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = io.WriteString(w, promText(runID, rec))
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(lis) }()
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	return lis.Addr().String(), nil
}

// promText renders counters as pulseforge_<name>_total and each latency
// series as a summary with quantiles in seconds.
func promText(runID string, rec *record.Recorder) string {
	var b strings.Builder
	run := "run=" + strconv.Quote(runID)
	counters := rec.Counters()
	names := make([]string, 0, len(counters))
	for k := range counters {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		name := "pulseforge_" + promName(k) + "_total"
		fmt.Fprintf(&b, "# TYPE %s counter\n%s{%s} %d\n", name, name, run, counters[k])
	}
	qs := rec.Quantiles(promQuantiles...)
	series := make([]string, 0, len(qs))
	for k := range qs {
		series = append(series, k)
	}
	sort.Strings(series)
	if len(series) > 0 {
		b.WriteString("# HELP pulseforge_latency_seconds Intended-to-completed latency per metric series.\n# TYPE pulseforge_latency_seconds summary\n")
	}
	for _, k := range series {
		q := qs[k]
		lbl := fmt.Sprintf("%s,series=%q", run, k)
		for i, p := range promQuantiles {
			fmt.Fprintf(&b, "pulseforge_latency_seconds{%s,quantile=\"%s\"} %g\n", lbl, strconv.FormatFloat(p/100, 'f', -1, 64), float64(q.Values[i])/1e9)
		}
		fmt.Fprintf(&b, "pulseforge_latency_seconds_count{%s} %d\n", lbl, q.Count)
	}
	return b.String()
}

// promName maps a counter name onto [a-zA-Z0-9_].
func promName(s string) string {
	return strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			return r
		}
		return '_'
	}, s)
}
