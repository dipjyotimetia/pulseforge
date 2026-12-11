package controller

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
)

// Merging a fleet's intervals decodes one time bucket at a time. Holding
// every bucket's decoded histograms (~200 KB each) took 1.8 GB for two
// workers, 120 intervals and 40 series, and grew with run length.
func TestMergeIntervalsBoundedMemory(t *testing.T) {
	const workers, intervals, series = 2, 60, 30
	h := iev.NewLatencyHistogram()
	for i := 0; i < 1000; i++ {
		h.RecordValue(int64(1_000_000 + i*1000))
	}
	parts := make([]IntervalPart, workers)
	for w := range parts {
		for i := 0; i < intervals; i++ {
			s := &evidencev0.IntervalSnapshot{StartUnixNano: int64(i) * int64(10*time.Second), EndUnixNano: int64(i+1) * int64(10*time.Second), Counters: &evidencev0.Counters{Values: map[string]uint64{"ops.total": 1}}}
			for k := 0; k < series; k++ {
				m, _ := iev.ToProto(fmt.Sprintf("s%d", k), h)
				s.Histograms = append(s.Histograms, m)
			}
			parts[w].Snapshots = append(parts[w].Snapshots, s)
		}
		parts[w].Worker = fmt.Sprint(w)
	}
	// Collect often while measuring: with the default GOGC the heap may hold
	// up to the live size again in garbage before a cycle runs, and on a
	// loaded machine the pacer lags, which made this bound flaky.
	defer debug.SetGCPercent(debug.SetGCPercent(10))
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	var peak uint64
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		for {
			select {
			case <-stop:
				return
			default:
			}
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			peak = max(peak, m.HeapInuse)
			time.Sleep(5 * time.Millisecond)
		}
	}()
	t0 := time.Now()
	out, err := MergeIntervals(parts, 0)
	close(stop)
	<-sampled
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != intervals {
		t.Fatalf("%d buckets, want %d", len(out), intervals)
	}
	// All buckets decoded at once would be 60 x 30 x ~200 KB = ~350 MB.
	if grew := int64(peak) - int64(before.HeapInuse); grew > 100<<20 {
		t.Fatalf("merge grew the heap by %d MB (took %s): it holds more than one bucket decoded", grew>>20, time.Since(t0))
	}
}
