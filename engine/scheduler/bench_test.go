package scheduler

import (
	"testing"
	"time"
)

func benchAccount(b *testing.B, model, policy string) {
	b.Helper()
	plan := planWith(model, policy)
	cfg := Config{EndMono: int64(time.Second), MaxArrivals: 1 << 30, ExecutorCount: 4, QueueCap: 1024}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Account(plan, cfg, nil); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkAccountConstant tallies one second of a 100k/s constant arrival
// rate: the admission loop without a clock.
func BenchmarkAccountConstant(b *testing.B) { benchAccount(b, "constant:100000/s", "Drop") }

// BenchmarkAccountPoisson is the same for Poisson arrivals.
func BenchmarkAccountPoisson(b *testing.B) { benchAccount(b, "poisson:100000/s", "Queue") }

// BenchmarkAccountStages is the same for a staged ramp.
func BenchmarkAccountStages(b *testing.B) {
	benchAccount(b, "stages:0/s,500ms:100000/s,500ms:100000/s", "Drop")
}
