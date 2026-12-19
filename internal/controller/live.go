package controller

import (
	"math"
	"time"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
)

// progressStale is how old a worker's last heartbeat may be for its
// last-window rates to count in the fleet's live rates.
const progressStale = 5 * time.Second

// progressUpdate converts a run's live progress for a heartbeat.
func progressUpdate(p run.Progress) *workerv0.ProgressUpdate {
	clamp := func(v int64) uint32 { return uint32(min(max(v, 0), math.MaxUint32)) }
	return &workerv0.ProgressUpdate{
		CompletedOps:  p.Requests,
		Errors:        p.Errors,
		Missed:        p.Missed,
		InFlight:      clamp(p.InFlight),
		Vus:           clamp(p.VUs),
		WindowOps:     p.WindowRequests,
		WindowErrors:  p.WindowErrors,
		WindowNano:    int64(p.Window),
		WindowP95Nano: int64(p.WindowP95),
	}
}

// fleetProgressLocked sums the workers' latest progress. Counts so far
// include every worker that reported; the live rates, in-flight and p95
// only those whose heartbeat is fresh. The caller holds m.mu.
func (m *Manager) fleetProgressLocked(now time.Time) *workerv0.FleetProgress {
	f := &workerv0.FleetProgress{}
	for _, w := range m.workers {
		p := w.progress
		if p == nil {
			continue
		}
		f.ReportingWorkers++
		f.Requests += p.GetCompletedOps()
		f.Errors += p.GetErrors()
		f.Missed += p.GetMissed()
		if hb := w.lastHeartbeat.UnixNano(); !w.lastHeartbeat.IsZero() && hb > f.UpdatedUnixNano {
			f.UpdatedUnixNano = hb
		}
		if w.evicted || now.Sub(w.lastHeartbeat) > progressStale {
			continue
		}
		f.InFlight += p.GetInFlight()
		f.Vus += p.GetVus()
		if win := time.Duration(p.GetWindowNano()); win > 0 {
			f.RequestsPerSecond += float64(p.GetWindowOps()) / win.Seconds()
			f.ErrorsPerSecond += float64(p.GetWindowErrors()) / win.Seconds()
		}
		f.P95MaxNano = max(f.P95MaxNano, p.GetWindowP95Nano())
	}
	f.P50Nano, f.P95Nano, f.P99Nano, f.LatencySamples = m.liveLat.percentiles(now)
	f.LatencyWindowNano = int64(liveLatencyWindow)
	f.Steps = m.fleetStepsLocked(now)
	return f
}
