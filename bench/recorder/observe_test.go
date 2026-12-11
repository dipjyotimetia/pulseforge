package recorder

import (
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/engine/record"
)

// BenchmarkObserveAndAdd measures the steady-state recorder hot path
// (one latency sample and one counter increment).
func BenchmarkObserveAndAdd(b *testing.B) {
	r := record.New()
	const series = "op.latency_nano"
	r.Observe(series, 1_000_000)
	r.Add("ops.completed", 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Observe(series, 1_000_000)
		r.Add("ops.completed", 1)
	}
}
