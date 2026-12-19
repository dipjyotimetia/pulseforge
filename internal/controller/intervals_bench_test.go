package controller

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// benchParts builds workers x intervals one-second snapshots, each with
// series histograms of ~500 latencies spread over 1-500 ms (a realistic
// interval: a few hundred populated HDR buckets).
func benchParts(tb testing.TB, workers, intervals, series int) []IntervalPart {
	tb.Helper()
	rng := rand.New(rand.NewPCG(1, 2))
	parts := make([]IntervalPart, workers)
	for w := range parts {
		parts[w].Worker = fmt.Sprintf("w%03d", w)
		for i := range intervals {
			s := &evidencev0.IntervalSnapshot{
				StartUnixNano: int64(i) * int64(time.Second),
				EndUnixNano:   int64(i+1) * int64(time.Second),
				Counters:      &evidencev0.Counters{Values: map[string]uint64{"ops.total": 500, "in_flight": 3}},
			}
			for k := range series {
				h := iev.NewLatencyHistogram()
				for range 500 {
					_ = h.RecordValue(int64(1_000_000 + rng.IntN(500_000_000)))
				}
				m, err := iev.ToProto(fmt.Sprintf("s%02d.latency_nano", k), h)
				if err != nil {
					tb.Fatal(err)
				}
				s.Histograms = append(s.Histograms, m)
			}
			parts[w].Snapshots = append(parts[w].Snapshots, s)
		}
	}
	return parts
}

var (
	benchOnce sync.Once
	benchData []IntervalPart
)

// BenchmarkMergeIntervals merges 50 workers x 4 buckets x 10 series: 2,000
// interval histograms per op.
func BenchmarkMergeIntervals(b *testing.B) {
	benchOnce.Do(func() { benchData = benchParts(b, 50, 4, 10) })
	parts := benchData
	runtime.GC()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := MergeIntervals(parts, 0); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N)/2000, "µs/hist")
}
