package controller

import (
	"regexp"
	"strings"
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
)

// The status API carries live fleet aggregates from the workers'
// heartbeats: counts from every worker, rates only from fresh ones.
func TestStatusFleetProgress(t *testing.T) {
	m := New(Options{Secret: testSecret})
	now := time.Now()
	m.workers["a"] = &workerState{slot: -1, lastHeartbeat: now, progress: progressUpdate(run.Progress{
		Requests: 1000, Errors: 10, InFlight: 4, VUs: 2, Missed: 1,
		WindowRequests: 100, WindowErrors: 2, Window: time.Second, WindowP95: 30 * time.Millisecond,
	})}
	m.workers["b"] = &workerState{slot: -1, lastHeartbeat: now, progress: progressUpdate(run.Progress{
		Requests: 500, Errors: 0, InFlight: 1,
		WindowRequests: 100, Window: 2 * time.Second, WindowP95: 80 * time.Millisecond,
	})}
	// A worker whose heartbeats stopped: its totals count, its rate does not.
	m.workers["c"] = &workerState{slot: -1, lastHeartbeat: now.Add(-time.Minute), progress: progressUpdate(run.Progress{
		Requests: 50, WindowRequests: 1000, Window: time.Second, InFlight: 9, WindowP95: time.Second,
	})}
	m.workers["d"] = &workerState{slot: -1, lastHeartbeat: now}
	st := m.Status(now)
	f := st.GetFleet()
	if f.GetReportingWorkers() != 3 || f.GetRequests() != 1550 || f.GetErrors() != 10 || f.GetMissed() != 1 {
		t.Fatalf("fleet totals %+v", f)
	}
	if f.GetRequestsPerSecond() != 150 || f.GetErrorsPerSecond() != 2 {
		t.Fatalf("fleet rates %v/s, %v errors/s; want 150 and 2", f.GetRequestsPerSecond(), f.GetErrorsPerSecond())
	}
	if f.GetInFlight() != 5 || f.GetVus() != 2 || f.GetP95MaxNano() != int64(80*time.Millisecond) {
		t.Fatalf("fleet live %+v", f)
	}
	var got *workerv0.WorkerStatus
	for _, w := range st.GetWorkers() {
		if w.GetWorkerId() == "a" {
			got = w
		}
	}
	if got.GetProgress().GetCompletedOps() != 1000 {
		t.Fatalf("worker a progress %+v", got.GetProgress())
	}
}

// The dashboard is self-contained: no CDN or other external resource.
func TestDashboardSelfContained(t *testing.T) {
	if regexp.MustCompile(`(src|href)\s*=\s*["']?https?://|@import|<link`).MatchString(dashboardHTML) {
		t.Fatal("dashboard loads an external resource")
	}
	for _, want := range []string{`id="c-rps"`, `id="c-p95"`, "st.fleet", "requestsPerSecond"} {
		if !strings.Contains(dashboardHTML, want) {
			t.Errorf("dashboard lacks %s", want)
		}
	}
}
