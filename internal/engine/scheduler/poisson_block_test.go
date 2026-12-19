package scheduler

import (
	"math"
	"testing"
	"time"
)

// arrivalKey is what a replacement must reproduce: the scenario, index and
// intended time, not the tracker's dense position.
type arrivalKey struct {
	scenario uint32
	index    uint64
	intended int64
}

func keysOf(ds []Dispatch, from int64) []arrivalKey {
	var out []arrivalKey
	for _, d := range ds {
		if d.Arrival.IntendedMono >= from {
			out = append(out, arrivalKey{d.Arrival.Scenario, d.Arrival.Index, d.Arrival.IntendedMono})
		}
	}
	return out
}

// TestPoissonBlocksSelected checks when a sharded Poisson stream is drawn
// in time blocks: with a known window and a limit that does not bind, and
// not with an explicit cap below the need, an open window, or one shard.
func TestPoissonBlocksSelected(t *testing.T) {
	p := planWith("poisson:1000/s", "Drop")
	window := 10 * time.Second
	_, budget, err := ExpectedArrivals(p, window, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		cfg  Config
		want bool
	}{
		{"default budget", Config{MaxArrivals: budget, StartMono: 1, EndMono: 1 + int64(window), ShardCount: 4, ShardID: 2}, true},
		{"explicit cap", Config{MaxArrivals: 4000, StartMono: 1, EndMono: 1 + int64(window), ShardCount: 4, ShardID: 2}, false},
		{"open window", Config{MaxArrivals: budget, ShardCount: 4, ShardID: 2}, false},
		{"one shard", Config{MaxArrivals: budget, StartMono: 1, EndMono: 1 + int64(window)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gens, err := compile(p, tc.cfg)
			if err != nil {
				t.Fatal(err)
			}
			if got := gens[0].blocks != nil; got != tc.want {
				t.Fatalf("blocks = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestPoissonBlocksLateJoiner checks ADR-029's addendum: a replacement
// that joins mid-run (SkipBeforeMono) schedules exactly the arrivals the
// shard's own stream has from that point on, with the same indexes and
// intended times, and neither run reports duplicate or missing indexes.
func TestPoissonBlocksLateJoiner(t *testing.T) {
	const shards = 4
	p := planWith("poisson:1000/s", "Drop")
	window := 10 * time.Second
	_, budget, err := ExpectedArrivals(p, window, nil)
	if err != nil {
		t.Fatal(err)
	}
	base := Config{Seed: 11, MaxArrivals: budget, ExecutorCount: 64, QueueCap: 1 << 16, StartMono: 50, EndMono: 50 + int64(window), ShardCount: shards}
	for shard := range uint32(shards) {
		cfg := base
		cfg.ShardID = shard
		full, _, err := Simulate(p, cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		// Not on a block boundary: the joiner starts inside a block.
		skip := base.StartMono + int64(6300*time.Millisecond) + 12345
		joiner := cfg
		joiner.SkipBeforeMono = skip
		late, _, err := Simulate(p, joiner, nil)
		if err != nil {
			t.Fatal(err)
		}
		want, got := keysOf(full, skip), keysOf(late, 0)
		if len(want) == 0 || len(got) != len(want) {
			t.Fatalf("shard %d: joiner scheduled %d, stream has %d from the skip", shard, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("shard %d arrival %d: joiner %+v, stream %+v", shard, i, got[i], want[i])
			}
		}
		for _, c := range []Config{cfg, joiner} {
			acc, err := Account(p, c, nil)
			if err != nil {
				t.Fatal(err)
			}
			if acc.Duplicate != 0 || acc.MissingIndex != 0 {
				t.Fatalf("shard %d skip %d: duplicate %d missing %d", shard, c.SkipBeforeMono, acc.Duplicate, acc.MissingIndex)
			}
		}
	}
}

// TestPoissonBlocksSeekIsConstant checks that a joiner near the end of a
// long, fast window starts at its block instead of drawing the stream
// since the start: a 24h window at 1M/s over 100 shards is 864M arrivals
// per shard, which the walk could not draw within the test's budget.
func TestPoissonBlocksSeekIsConstant(t *testing.T) {
	p := planWith("poisson:1000000/s", "Drop")
	window := 24 * time.Hour
	_, budget, err := ExpectedArrivals(p, window, nil)
	if err != nil {
		t.Fatal(err)
	}
	end := int64(window)
	cfg := Config{Seed: 3, MaxArrivals: budget, StartMono: 0, EndMono: end, SkipBeforeMono: end - int64(time.Second), ShardCount: 100, ShardID: 37}
	gens, err := compile(p, cfg)
	if err != nil {
		t.Fatal(err)
	}
	g := gens[0]
	if g.blocks == nil {
		t.Fatal("not in block mode")
	}
	start := time.Now()
	var n int
	prev := cfg.SkipBeforeMono
	seen := map[uint64]bool{}
	for {
		a, ok := g.next()
		if !ok {
			break
		}
		if a.IntendedMono >= end {
			continue // the one arrival past the end
		}
		if a.IntendedMono < prev || a.Index%100 != 37 || seen[a.Index] {
			t.Fatalf("arrival %+v out of order, off shard or repeated", a)
		}
		seen[a.Index] = true
		prev = a.IntendedMono
		n++
	}
	if el := time.Since(start); el > 2*time.Second*raceSlowdown {
		t.Fatalf("seek and last second took %s", el)
	}
	// Mean 10000 in the last second, sd 100.
	if math.Abs(float64(n)-10000) > 6*100 {
		t.Fatalf("last second scheduled %d, want about 10000", n)
	}
}

// TestPoissonBlocksRate checks that drawing in blocks keeps the shard's
// rate: per-second counts over a long window have Poisson mean and
// variance, so restarting at block starts neither adds nor drops arrivals.
func TestPoissonBlocksRate(t *testing.T) {
	const shards = 8
	p := planWith("poisson:16000/s", "Drop") // 2000/s per shard, about 2 blocks/s
	window := 200 * time.Second
	_, budget, err := ExpectedArrivals(p, window, nil)
	if err != nil {
		t.Fatal(err)
	}
	gens, err := compile(p, Config{Seed: 5, MaxArrivals: budget, StartMono: 0, EndMono: int64(window), ShardCount: shards, ShardID: 3})
	if err != nil {
		t.Fatal(err)
	}
	g := gens[0]
	if g.blocks == nil {
		t.Fatal("not in block mode")
	}
	counts := make([]float64, int(window/time.Second))
	for {
		a, ok := g.next()
		if !ok {
			break
		}
		if a.IntendedMono < int64(window) {
			counts[a.IntendedMono/int64(time.Second)]++
		}
	}
	var sum, sq float64
	for _, c := range counts {
		sum += c
	}
	mean := sum / float64(len(counts))
	for _, c := range counts {
		sq += (c - mean) * (c - mean)
	}
	variance := sq / float64(len(counts)-1)
	// Total mean 400000, sd about 632.
	if math.Abs(sum-400000) > 6*632 {
		t.Fatalf("scheduled %v, want about 400000", sum)
	}
	// Dispersion: variance/mean is about 1 for Poisson counts; with 200
	// samples its sd is about 0.1.
	if r := variance / mean; r < 0.5 || r > 1.5 {
		t.Fatalf("variance/mean = %.3f, want about 1", r)
	}
}
