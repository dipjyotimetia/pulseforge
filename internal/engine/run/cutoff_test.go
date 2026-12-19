package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/interp"
)

// Requests the hard end cuts off after they were sent count: in ops.total
// as failed ops of class cut_off, so error-rate thresholds see them, with
// a latency censored at the cut. A target that hung 1 request in 25 used
// to pass with 0% errors: the hung requests vanished from every count.
func TestCutOffRequestsAreCounted(t *testing.T) {
	var received, answered atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if received.Add(1)%25 == 0 {
			<-r.Context().Done() // hang until the client gives up
			return
		}
		answered.Add(1)
	}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: cut\nseed: 1\nhardEnd: 1500ms\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:40/s\n    gracefulStop: 300ms\n    steps:\n"+
		"      - {name: get, op: http, kind: get, url: '"+srv.URL+"/x'}\n"+
		"thresholds:\n  - {step: s/get, error_rate: \"<1%\"}\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}, Gates: sloTestGates()})
	if err != nil {
		t.Fatal(err)
	}
	c := sum.Counters
	cut := c["ops.failed."+interp.CutOffClass]
	if cut == 0 || sum.Interrupted == 0 {
		t.Fatalf("cut_off %d interrupted %d, want the hung requests counted", cut, sum.Interrupted)
	}
	if got, want := c["ops.total"], uint64(received.Load()); got != want {
		t.Fatalf("ops.total %d, the target received %d", got, want)
	}
	if c["s.get.latency_nano.total"] != c["ops.total"] || c["s.get.latency_nano.errors"] != cut {
		t.Fatalf("step total %d errors %d, want %d and %d", c["s.get.latency_nano.total"], c["s.get.latency_nano.errors"], c["ops.total"], cut)
	}
	if sum.ExitCode != 1 {
		t.Fatalf("exit %d: the error-rate threshold must see the cut-off requests", sum.ExitCode)
	}
	// Censored latency: the hung requests were in flight for at least the
	// graceful stop, so the max is at least that long.
	if h := sum.Histograms["s.get.latency_nano"]; h == nil || time.Duration(h.Max()) < 300*time.Millisecond {
		t.Fatalf("latency max %v, want the censored hung requests (>= 300ms)", time.Duration(h.Max()))
	}
	if sum.Failed != 0 {
		t.Fatalf("failed journeys %d: a cut-off journey is interrupted, not failed", sum.Failed)
	}
}

// Without a graceful stop, every request in flight at the hard end is cut
// however healthy the target is. Those are counted apart (ops.cut_off),
// not as cut_off errors, so an error-rate threshold does not fail a target
// that answered every request, and their censored latencies stay out of
// the latency series.
func TestNoGraceCutOffsAreNotErrors(t *testing.T) {
	var answered atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(30 * time.Millisecond):
			answered.Add(1)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: cut\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: vus:20\n    steps:\n"+
		"      - {name: get, op: http, kind: get, url: '"+srv.URL+"/x'}\n"+
		"thresholds:\n  - {step: s/get, error_rate: \"<0.5%\"}\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}, Gates: sloTestGates(), GracefulStop: -1})
	if err != nil {
		t.Fatal(err)
	}
	c := sum.Counters
	if c["ops.failed"] != 0 || c["ops.failed."+interp.CutOffClass] != 0 {
		t.Fatalf("failed %d cut_off %d: a request cut with no graceful stop is not an error", c["ops.failed"], c["ops.failed."+interp.CutOffClass])
	}
	if c[CutOffEdgeKey] == 0 {
		t.Fatal("the requests in flight at the hard end are reported apart (ops.cut_off)")
	}
	if got := c["ops.total"]; got != uint64(answered.Load()) && got+1 != uint64(answered.Load()) {
		// A request answered as the cut landed may be either side.
		t.Fatalf("ops.total %d, the target answered %d", got, answered.Load())
	}
	if h := sum.Histograms["s.get.latency_nano"]; h == nil || time.Duration(h.Min()) < 25*time.Millisecond {
		t.Fatalf("latency min %v: censored samples must stay out of the latency series", time.Duration(h.Min()))
	}
	if sum.ExitCode != 0 {
		t.Fatalf("exit %d: %+v", sum.ExitCode, sum.Report)
	}
}
