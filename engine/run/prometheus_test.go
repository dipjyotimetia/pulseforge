package run

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/engine/record"
)

func TestPrometheusEndpoint(t *testing.T) {
	rec := record.New()
	rec.Add("ops.completed", 3)
	rec.Add("in-flight.peak", 1)
	for _, ms := range []int64{10, 20, 30} {
		rec.Observe("browse.get.latency_nano", ms*int64(time.Millisecond))
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, err := serveMetrics(ctx, "127.0.0.1:0", "r1", rec)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	body := string(raw)
	for _, want := range []string{
		`pulseforge_ops_completed_total{run="r1"} 3`,
		`pulseforge_in_flight_peak_total{run="r1"} 1`,
		`pulseforge_latency_seconds_count{run="r1",series="browse.get.latency_nano"} 3`,
		`pulseforge_latency_seconds{run="r1",series="browse.get.latency_nano",quantile="0.5"} 0.02`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in\n%s", want, body)
		}
	}
}
