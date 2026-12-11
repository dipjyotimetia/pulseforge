package controller

import (
	"context"
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
)

// Watch streams "until the run ends". An aborted or failed run has ended
// but never gets a verdict, so the stream must close on those phases
// rather than wait for verdict_ready until the viewer's own deadline.
func TestWatchEndsForAbortedRun(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1})
	if err := m.Open(operator(), testPlan("demo", int64(time.Minute), 1)); err != nil {
		t.Fatal(err)
	}
	if err := m.Abort(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	sends := 0
	_ = m.watch(ctx, 50*time.Millisecond, func(*workerv0.RunStatus) error { sends++; return nil })
	if ctx.Err() != nil {
		t.Fatalf("watch of an aborted run did not end on its own (ran until the caller's deadline; %d status sent)", sends)
	}
}

func TestWatchEndsForFailedRun(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1})
	if err := m.Open(operator(), testPlan("demo", int64(time.Minute), 1)); err != nil {
		t.Fatal(err)
	}
	if err := m.Fail(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_ = m.watch(ctx, 50*time.Millisecond, func(*workerv0.RunStatus) error { return nil })
	if ctx.Err() != nil {
		t.Fatal("watch of a failed run did not end on its own")
	}
}
