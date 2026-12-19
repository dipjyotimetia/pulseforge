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
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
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
	// A request the target answered as the cut landed may not have
	// reached the client: it is then one of the cut-off ones.
	if got, n := c["ops.total"], uint64(answered.Load()); got > n || got+c[CutOffEdgeKey] < n {
		t.Fatalf("ops.total %d cut off %d, the target answered %d", got, c[CutOffEdgeKey], n)
	}
	if h := sum.Histograms["s.get.latency_nano"]; h == nil || time.Duration(h.Min()) < 25*time.Millisecond {
		t.Fatalf("latency min %v: censored samples must stay out of the latency series", time.Duration(h.Min()))
	}
	if sum.ExitCode != 0 {
		t.Fatalf("exit %d: %+v", sum.ExitCode, sum.Report)
	}
}

// Journeys cut while pausing are an edge effect of where the hard end
// fell: they count in the run-wide interrupted rate, not in the final
// window's, which counts only journeys cut with a request left hanging.
func TestFinalWindowCountsOnlyHungJourneys(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: cut\nseed: 1\nhardEnd: 3s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:10/s\n    gracefulStop: 200ms\n    steps:\n"+
		"      - {name: a, op: http, kind: get, url: '"+srv.URL+"/a'}\n"+
		"      - pause: 1s\n"+
		"      - {name: b, op: http, kind: get, url: '"+srv.URL+"/b'}\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}, Gates: sloTestGates(), OpTimeout: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	c := sum.Counters
	if sum.Interrupted == 0 || c["started.final_window"] == 0 {
		t.Fatalf("interrupted %d window %d: want journeys cut while pausing", sum.Interrupted, c["started.final_window"])
	}
	if n := c["interrupted.final_window"]; n != 0 {
		t.Fatalf("interrupted.final_window %d: journeys cut while pausing left nothing hanging", n)
	}
	if c["ops.failed"] != 0 {
		t.Fatalf("ops.failed %d on a healthy target", c["ops.failed"])
	}
}

// A long journey's requests are recorded as they complete, not when the
// journey ends: two users looping far past the run's length used to show
// no requests until the hard end cut them, then every request at once.
func TestLongJourneyOpsRecordedLive(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: loop\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: vus:2\n    steps:\n"+
		"      - name: many\n        loop:\n          count: 1000000\n          steps:\n"+
		"            - {name: get, op: http, kind: get, url: '"+srv.URL+"/x'}\n"+
		"            - pause: 5ms\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"},
		Gates: sloTestGates(), Interval: 500 * time.Millisecond, GracefulStop: -1})
	if err != nil {
		t.Fatal(err)
	}
	ivs, err := iev.ReadIntervals(filepath.Join(sum.BundleDir, "intervals"), nil)
	if err != nil {
		t.Fatal(err)
	}
	withOps := 0
	for _, iv := range ivs {
		if iv.Counters["ops.total"] > 0 {
			withOps++
		}
	}
	if withOps < 3 {
		t.Fatalf("%d of %d intervals have requests: they must be recorded as they complete", withOps, len(ivs))
	}
	if sum.Counters["ops.total"] < 100 {
		t.Fatalf("ops.total %d", sum.Counters["ops.total"])
	}
}
