package record

import (
	"sync"
	"testing"
)

func TestUpdateBatchesUnderOneLock(t *testing.T) {
	r := New()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				r.Update(func(tx Tx) {
					tx.Add("ops.total", 1)
					tx.Observe("s.get.latency_nano", 1_000_000)
					tx.NoteLag(1000)
					tx.NoteMiss("queue_full")
				})
			}
		}()
	}
	wg.Wait()
	c := r.Counters()
	if c["ops.total"] != 8000 || c[counterLagSamples] != 8000 || c["missed_arrival.queue_full"] != 8000 {
		t.Fatalf("counters %v", c)
	}
	if h := r.Histograms()["s.get.latency_nano"]; h == nil || h.TotalCount() != 8000 {
		t.Fatal("histogram samples lost")
	}
	snap := r.Snapshot(0, 1)
	if snap.GetCounters().GetValues()["ops.total"] != 8000 {
		t.Fatal("interval counters not updated")
	}
}

func BenchmarkJourneyUpdates(b *testing.B) {
	r := New()
	b.Run("per-call", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			r.Add("ops.total", 1)
			r.Add("s.get.latency_nano.total", 1)
			r.Add("s.get.latency_nano", 1)
			r.Observe("s.get.latency_nano", 1_000_000)
			r.Add("completed", 1)
		}
	})
	b.Run("batched", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			r.Update(func(tx Tx) {
				tx.Add("ops.total", 1)
				tx.Add("s.get.latency_nano.total", 1)
				tx.Add("s.get.latency_nano", 1)
				tx.Observe("s.get.latency_nano", 1_000_000)
				tx.Add("completed", 1)
			})
		}
	})
}
