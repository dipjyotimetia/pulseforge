package scheduler

import (
	"math"
	"slices"
	"testing"
	"time"
)

// TestPoissonShardStreams checks ADR-029: each shard of a Poisson scenario
// draws its own stream at rate/N, owns only indexes local*N+shard, keeps
// intended times in order, is deterministic, and the shards together
// schedule the fleet's rate.
func TestPoissonShardStreams(t *testing.T) {
	const shards = 4
	p := planWith("poisson:1000/s", "Drop")
	window := 10 * time.Second
	_, budget, err := ExpectedArrivals(p, window, nil)
	if err != nil {
		t.Fatal(err)
	}
	base := Config{Seed: 7, MaxArrivals: budget, ExecutorCount: 4, QueueCap: 1 << 16, StartMono: 50, EndMono: 50 + int64(window)}
	var total int
	firsts := map[int64]bool{}
	for shard := range uint32(shards) {
		cfg := base
		cfg.ShardCount = shards
		cfg.ShardID = shard
		got, _, err := Simulate(p, cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		again, _, err := Simulate(p, cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !sameArrivals(got, again) {
			t.Fatalf("shard %d stream not deterministic", shard)
		}
		prev := int64(math.MinInt64)
		seen := map[uint64]bool{}
		for _, d := range got {
			a := d.Arrival
			if a.Index%shards != uint64(shard) || seen[a.Index] {
				t.Fatalf("shard %d emitted index %d", shard, a.Index)
			}
			seen[a.Index] = true
			if a.IntendedMono < prev || a.IntendedMono < base.StartMono || a.IntendedMono >= base.EndMono {
				t.Fatalf("shard %d index %d at %d out of order or window", shard, a.Index, a.IntendedMono)
			}
			prev = a.IntendedMono
		}
		// Mean 2500 per shard, sd 50.
		if n := len(got); math.Abs(float64(n)-2500) > 6*50 {
			t.Fatalf("shard %d scheduled %d, want about 2500", shard, n)
		}
		if len(got) > 1 {
			firsts[got[1].Arrival.IntendedMono] = true
		}
		total += len(got)
	}
	if len(firsts) != shards {
		t.Fatalf("shards share a stream: %v", firsts)
	}
	// Fleet mean 10000, sd 100.
	if math.Abs(float64(total)-10000) > 6*100 {
		t.Fatalf("fleet scheduled %d, want about 10000", total)
	}
}

// TestPoissonShardHeadroom checks that the default budget gives every
// shard its own six-sigma headroom instead of 1/N of the fleet's, and that
// an explicit cap below the need is split exactly.
func TestPoissonShardHeadroom(t *testing.T) {
	const shards = 100
	p := planWith("poisson:1000/s", "Drop")
	window := 60 * time.Second
	_, budget, err := ExpectedArrivals(p, window, nil)
	if err != nil {
		t.Fatal(err)
	}
	mean := 60000.0 / shards
	own := uint64(math.Ceil(mean+6*math.Sqrt(mean))) + 1
	for _, tc := range []struct {
		name  string
		cap   uint64
		check func(t *testing.T, limits []uint64)
	}{
		{"default budget", budget, func(t *testing.T, limits []uint64) {
			for s, l := range limits {
				if l < own {
					t.Fatalf("shard %d limit %d below its own headroom %d", s, l, own)
				}
			}
		}},
		{"explicit cap", 30000, func(t *testing.T, limits []uint64) {
			var sum uint64
			for _, l := range limits {
				sum += l
			}
			if sum != 30000 {
				t.Fatalf("explicit cap split into %d", sum)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := make([]uint64, shards)
			for s := range uint32(shards) {
				gens, err := compile(p, Config{Seed: 1, MaxArrivals: tc.cap, StartMono: 1, EndMono: 1 + int64(window), ShardCount: shards, ShardID: s})
				if err != nil {
					t.Fatal(err)
				}
				if !gens[0].perShard {
					t.Fatal("sharded poisson is not per shard")
				}
				limits[s] = gens[0].limit
			}
			tc.check(t, limits)
		})
	}
}

// TestPoissonUnshardedUnchanged pins the standalone stream: ShardCount 0
// and 1 draw the scenario stream exactly as before ADR-029.
func TestPoissonUnshardedUnchanged(t *testing.T) {
	p := planWith("poisson:200/s", "Drop")
	cfg := Config{Seed: 3, MaxArrivals: 50, ExecutorCount: 2, QueueCap: 64, StartMono: 10}
	zero, _, err := Simulate(p, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ShardCount = 1
	one, _, err := Simulate(p, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !sameArrivals(zero, one) || len(zero) != 50 {
		t.Fatalf("shard count 1 changed the stream (%d vs %d)", len(zero), len(one))
	}
	state := deriveState(3, 0)
	at := int64(10)
	for i, d := range zero {
		if i > 0 {
			at = satAdd(at, poissonGap(&state, 200))
		}
		if d.Arrival.Index != uint64(i) || d.Arrival.IntendedMono != at {
			t.Fatalf("index %d at %d, want %d at %d", d.Arrival.Index, d.Arrival.IntendedMono, i, at)
		}
	}
}

func sameArrivals(a, b []Dispatch) bool {
	return slices.EqualFunc(a, b, func(x, y Dispatch) bool { return x.Arrival == y.Arrival })
}
