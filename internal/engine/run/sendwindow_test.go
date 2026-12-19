package run

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/summary"
)

// Rates are over the send window (start to the hard end), not over the
// collection window, which includes the graceful drain of journeys still
// in flight at the hard end. A 1 s run whose last requests take 700 ms
// to answer used to report its request rate over about 1.7 s.
func TestRatesUseSendWindowNotDrain(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(700 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: drain\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:20/s\n    gracefulStop: 5s\n    steps:\n"+
		"      - {name: get, op: http, kind: get, url: '"+srv.URL+"/x'}\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}, Gates: sloTestGates()})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Duration < 900*time.Millisecond || sum.Duration > 1100*time.Millisecond {
		t.Fatalf("send window %v, want about the 1s hard end", sum.Duration)
	}
	if sum.Drain < 300*time.Millisecond {
		t.Fatalf("drain %v, want the in-flight journeys' finish after the hard end", sum.Drain)
	}
	raw, err := os.ReadFile(filepath.Join(sum.BundleDir, "run.json"))
	if err != nil {
		t.Fatal(err)
	}
	var info struct {
		Start      int64 `json:"start_unix_nano"`
		End        int64 `json:"end_unix_nano"`
		SendStart  int64 `json:"send_start_unix_nano"`
		SendEnd    int64 `json:"send_end_unix_nano"`
		SendWindow int64 `json:"send_window_nano"`
		Drain      int64 `json:"drain_nano"`
	}
	if err := json.Unmarshal(raw, &info); err != nil {
		t.Fatal(err)
	}
	if info.SendWindow != int64(sum.Duration) || info.SendEnd-info.SendStart != info.SendWindow || info.Drain <= 0 {
		t.Fatalf("run.json send window %+v, summary %v", info, sum.Duration)
	}
	s, err := summary.Read(filepath.Join(sum.BundleDir, summary.FileName))
	if err != nil {
		t.Fatal(err)
	}
	total := float64(sum.Counters["ops.total"])
	if total == 0 {
		t.Fatal("no requests")
	}
	m := s.Metrics["s.get.latency_nano"]
	want := float64(m.Count) / (float64(info.SendWindow) / 1e9)
	if math.Abs(m.RatePerS-want) > 0.01*want || s.SendWindowS < 0.9 || s.SendWindowS > 1.1 || s.DrainS <= 0 {
		t.Fatalf("summary rate %v (want %v over the send window), send_window_s %v drain_s %v duration_s %v", m.RatePerS, want, s.SendWindowS, s.DrainS, s.DurationS)
	}
	b, err := LoadBundle(sum.BundleDir)
	if err != nil {
		t.Fatal(err)
	}
	if b.Duration != time.Duration(info.SendWindow) {
		t.Fatalf("compare reads %v, want the send window %v", b.Duration, time.Duration(info.SendWindow))
	}
}

func TestSendEnd(t *testing.T) {
	if got := sendEnd(15, 10, 0); got != 10 {
		t.Fatalf("past the hard end: %d", got)
	}
	if got := sendEnd(7, 10, 0); got != 7 {
		t.Fatalf("natural finish: %d", got)
	}
	if got := sendEnd(7, 10, 8); got != 8 {
		t.Fatalf("before start: %d", got)
	}
}
