package controller

import (
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
)

// ackFor is the run state a heartbeat ack would repeat for worker sub.
func ackFor(t *testing.T, m *Manager, sub string) *workerv0.HeartbeatAck {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	w := m.workers[sub]
	if w == nil {
		t.Fatalf("no worker %q", sub)
	}
	ack := &workerv0.HeartbeatAck{}
	m.desiredStateLocked(w, ack)
	return ack
}

// Regression: every terminal state repeats Stop in heartbeat acks, so a
// worker whose Abort or StopWorker frame was lost on a broken stream still
// stops its load within one heartbeat. Before, only aborted and failed
// runs did; an interrupted run kept repeating Start.
func TestHeartbeatAckRepeatsStop(t *testing.T) {
	tests := []struct {
		name string
		end  func(t *testing.T, f *fleet, token uint64)
	}{
		{"interrupted", func(t *testing.T, f *fleet, _ uint64) {
			if err := f.m.Interrupt(operator(), "demo"); err != nil {
				t.Fatal(err)
			}
		}},
		{"completed", func(t *testing.T, f *fleet, token uint64) {
			if up := f.upload("a", token, fakeBundle{counters: map[string]uint64{"scheduled": 1}}); !up.GetAccepted() {
				t.Fatal("upload refused")
			}
			if err := f.m.Finish(operator(), "demo"); err != nil {
				t.Fatal(err)
			}
		}},
		{"aborted", func(t *testing.T, f *fleet, _ uint64) {
			if err := f.m.Abort(operator(), "demo"); err != nil {
				t.Fatal(err)
			}
		}},
		{"failed", func(t *testing.T, f *fleet, _ uint64) {
			if err := f.m.Fail(operator(), "demo"); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFleet(t, testPlan("demo", int64(time.Minute), 1), 1)
			reg, err := f.register("a")
			if err != nil {
				t.Fatal(err)
			}
			if err := f.m.Start(operator(), "demo"); err != nil {
				t.Fatal(err)
			}
			if ack := ackFor(t, f.m, "a"); ack.GetStop() || ack.GetStart() == nil {
				t.Fatalf("running: stop %v start %v", ack.GetStop(), ack.GetStart())
			}
			tc.end(t, f, reg.GetFencingToken())
			ack := ackFor(t, f.m, "a")
			if !ack.GetStop() || ack.GetStart() != nil {
				t.Fatalf("%s: stop %v start %v, want stop and no start", tc.name, ack.GetStop(), ack.GetStart())
			}
		})
	}
}
