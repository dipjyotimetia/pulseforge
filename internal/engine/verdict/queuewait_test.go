package verdict

import (
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

func queueWaitHist(t *testing.T, n int, v int64) *hdr.Histogram {
	t.Helper()
	h := iev.NewLatencyHistogram()
	for range n {
		if err := h.RecordValue(v); err != nil {
			t.Fatal(err)
		}
	}
	return h
}

// An open-loop run whose executors cannot keep up queues arrivals rather
// than dropping them: nothing is missed, but the target sees less than
// the planned rate. The default p99_queue_wait gate makes it invalid.
func TestQueueWaitGateMakesSaturatedPoolInvalid(t *testing.T) {
	counters := map[string]uint64{"scheduled": 1000, "dispatched": 1000}
	saturated := Evaluate(Input{
		Counters:   counters,
		Histograms: map[string]*hdr.Histogram{QueueWaitSeries: queueWaitHist(t, 1000, 3_000_000_000)},
		Gates:      DefaultGates(),
	})
	if saturated.ExitCode != 2 || !saturated.Invalid {
		t.Fatalf("queued 3 s at p99: exit %d, want 2 (invalid)", saturated.ExitCode)
	}
	var found bool
	for i := range saturated.Validity {
		v := &saturated.Validity[i]
		if v.Signal == "p99_queue_wait" {
			found = true
			if v.Passed || v.Observed < 2_900_000_000 || v.Limit != QueueWaitLimit {
				t.Fatalf("p99_queue_wait record %+v", v.String())
			}
		}
	}
	if !found {
		t.Fatal("no p99_queue_wait record")
	}

	healthy := Evaluate(Input{
		Counters:   counters,
		Histograms: map[string]*hdr.Histogram{QueueWaitSeries: queueWaitHist(t, 1000, 50_000)},
		Gates:      DefaultGates(),
	})
	if healthy.ExitCode != 0 {
		t.Fatalf("queue wait 50 µs: exit %d %+v", healthy.ExitCode, healthy.Validity)
	}
	// Closed-loop runs have no queue: the gate passes on nothing.
	if r := Evaluate(Input{Counters: map[string]uint64{}, Gates: DefaultGates()}); r.ExitCode != 0 {
		t.Fatalf("no queue: exit %d", r.ExitCode)
	}
	if !KnownSignal("p99_queue_wait") {
		t.Fatal("p99_queue_wait must be a known signal so --gate can override it")
	}
	if g := CIGates()["p99_queue_wait"]; g.Limit != CIQueueWaitLimit {
		t.Fatalf("CI gate %+v", g)
	}
}

// Below MinLagSamples one blip over the limit is tolerated, two are not,
// as for scheduler lag.
func TestQueueWaitSmallSampleAllowance(t *testing.T) {
	h := queueWaitHist(t, 20, 10_000)
	_ = h.RecordValue(50_000_000)
	r := Evaluate(Input{Histograms: map[string]*hdr.Histogram{QueueWaitSeries: h}, Gates: DefaultGates()})
	if r.ExitCode != 0 {
		t.Fatalf("one blip: exit %d", r.ExitCode)
	}
	_ = h.RecordValue(50_000_000)
	r = Evaluate(Input{Histograms: map[string]*hdr.Histogram{QueueWaitSeries: h}, Gates: DefaultGates()})
	if r.ExitCode != 2 {
		t.Fatalf("two blips: exit %d", r.ExitCode)
	}
}

// With a graceful stop the engine records the journeys started in the
// run's final window (op timeout plus graceful stop before the hard end):
// only those can still be in flight at the cut, so the rate is judged
// over them. A long run's earlier journeys used to dilute it.
func TestInterruptedRateOverFinalWindow(t *testing.T) {
	long := map[string]uint64{"started": 100_000, "interrupted": 300, StartedFinalWindow: 2_000, InterruptedFinalWindow: 300}
	r := Evaluate(Input{Counters: long, Gates: DefaultGates()})
	if r.ExitCode != 2 {
		t.Fatalf("300 of the last 2,000 journeys cut off: exit %d, want 2", r.ExitCode)
	}
	// Bundles without the window keep the run-wide rate.
	delete(long, StartedFinalWindow)
	delete(long, InterruptedFinalWindow)
	if r := Evaluate(Input{Counters: long, Gates: DefaultGates()}); r.ExitCode != 0 {
		t.Fatalf("no window recorded: exit %d, want 0 (0.3%%)", r.ExitCode)
	}
	// Journeys cut while pausing or between ops (an edge effect) are
	// not in the window's numerator: they count run-wide only, so a
	// healthy run of long journeys passes on its run-wide 4%.
	edge := map[string]uint64{"started": 400, "interrupted": 16, StartedFinalWindow: 124, InterruptedFinalWindow: 0}
	if r := Evaluate(Input{Counters: edge, Gates: DefaultGates()}); r.ExitCode != 0 || r.Validity[3].Observed != 0.04 {
		t.Fatalf("edge cuts only: exit %d observed %v, want 0 and the run-wide 4%%", r.ExitCode, r.Validity)
	}
	edge["interrupted"] = 40
	if r := Evaluate(Input{Counters: edge, Gates: DefaultGates()}); r.ExitCode != 2 {
		t.Fatalf("10%% run-wide: exit %d, want 2 (the run-wide rule still applies)", r.ExitCode)
	}
	// A short run's window holds every journey: same as before.
	short := map[string]uint64{"started": 100, "interrupted": 4, StartedFinalWindow: 100, InterruptedFinalWindow: 4}
	if r := Evaluate(Input{Counters: short, Gates: DefaultGates()}); r.ExitCode != 0 {
		t.Fatalf("4%%: exit %d", r.ExitCode)
	}
}
