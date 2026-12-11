package scheduler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// Regression: a bare break inside the arrival loop's select did not leave
// the loop, so after ctx was cancelled the rest of the schedule was spun
// through at once and every remaining arrival counted as attempted.
func TestRunStopsWhenContextIsCancelled(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	begin := time.Now()
	rep, err := Run(ctx, Config{
		Rate: 10, Duration: 5 * time.Second, Workers: 1, MaxInflight: 4,
		Arrival: "constant", Mode: "http", URL: srv.URL, Deadline: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Attempted != 0 {
		t.Fatalf("attempted %d arrivals after cancel, want 0", rep.Attempted)
	}
	if took := time.Since(begin); took > 2*time.Second {
		t.Fatalf("Run took %s after its context was cancelled; want it to stop at once", took)
	}
}
