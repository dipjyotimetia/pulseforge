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
	if g := CIGates()["p99_queue_wait"]; g.Limit != 10_000_000 {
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
