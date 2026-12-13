package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// A distributed worker gets an absolute hard end from its controller. It
// used to cut every journey still in flight at that instant, so the slow
// requests of the last moments were counted as interrupted and left out of
// the latency histograms, while the verdict still passed. With
// GraceAfterHardEnd the hard end stops new arrivals and journeys in flight
// get the graceful stop, as in a standalone run.
func TestDistributedWorkerGetsGracefulStop(t *testing.T) {
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		if n.Add(1)%10 == 0 {
			time.Sleep(400 * time.Millisecond)
		}
	}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, budgetPlan(t, srv.URL, "constant:100/s", "2s"))
	run := func(grace bool) Summary {
		t.Helper()
		n.Store(0)
		now := time.Now()
		sum, err := Execute(context.Background(), Config{
			Plan:              plan,
			OutDir:            filepath.Join(t.TempDir(), "o"),
			AllowHosts:        []string{"127.0.0.1"},
			Executors:         64,
			HardEnd:           2 * time.Second,
			StartUnixNano:     now.UnixNano(),
			HardEndUnix:       now.Add(2 * time.Second).UnixNano(),
			GraceAfterHardEnd: grace,
			GracefulStop:      2 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		return sum
	}
	if sum := run(false); sum.Interrupted == 0 {
		t.Logf("without grace no journey was cut (timing); interrupted=%d", sum.Interrupted)
	}
	sum := run(true)
	if sum.Interrupted != 0 {
		t.Fatalf("with GraceAfterHardEnd %d journeys were cut at the hard end, want 0 (completed %d)", sum.Interrupted, sum.Completed)
	}
	if sum.Completed < 150 {
		t.Fatalf("completed %d journeys, want about 200", sum.Completed)
	}
}

// The plan's graceful stop is what the controller waits out after the hard
// end; an absolute plan hard end leaves no room for one.
func TestPlanGracefulStop(t *testing.T) {
	plan := compileYAML(t, budgetPlan(t, "http://127.0.0.1:1", "constant:1/s", "2s"))
	if got := PlanGracefulStop(plan); got != DefaultGracefulStop {
		t.Fatalf("default plan graceful stop %s, want %s", got, DefaultGracefulStop)
	}
	plan.Header.HardEndUnixNano = time.Now().Add(time.Hour).UnixNano()
	if got := PlanGracefulStop(plan); got != 0 {
		t.Fatalf("absolute hard end: graceful stop %s, want 0", got)
	}
}
