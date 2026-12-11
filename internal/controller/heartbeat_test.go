package controller

import (
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/engine/export"
)

// Heartbeats report the run's in-flight ops and a CPU utilisation in range
// (both were always zero before).
func TestHeartbeatReportsInFlightAndCPU(t *testing.T) {
	live := export.NewRegistry("r", "w1")
	s := &workerSession{live: live, cpu: export.NewCPUSampler()}
	live.AddInFlight(7)
	x := 0
	for i := 0; i < 20_000_000; i++ {
		x += i
	}
	hb := s.heartbeat().GetHeartbeat()
	if hb.GetInFlightOps() != 7 {
		t.Fatalf("in_flight_ops %d, want 7", hb.GetInFlightOps())
	}
	if u := hb.GetCpuUtilization(); u < 0 || u > 1 {
		t.Fatalf("cpu_utilization %g out of range (%d)", u, x)
	}
	live.AddInFlight(-7)
	if n := s.heartbeat().GetHeartbeat().GetInFlightOps(); n != 0 {
		t.Fatalf("in_flight_ops %d after drain", n)
	}
	// A session without a run reports zeros, not a panic.
	empty := (&workerSession{}).heartbeat().GetHeartbeat()
	if empty.GetInFlightOps() != 0 || empty.GetCpuUtilization() != 0 {
		t.Fatalf("empty heartbeat %+v", empty)
	}
}
