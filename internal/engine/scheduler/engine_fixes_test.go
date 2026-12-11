package scheduler

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

// A late joiner's skipped prefix is not reported as missing indexes.
func TestSkipBeforeIsNotMissingIndex(t *testing.T) {
	const sec = int64(time.Second)
	for _, shards := range []uint32{1, 3} {
		for id := uint32(0); id < shards; id++ {
			acc, err := Account(planWith("constant:100/s", "Drop"), Config{
				MaxArrivals: 1000, StartMono: 0, EndMono: 2 * sec, SkipBeforeMono: sec,
				ShardID: id, ShardCount: shards, ExecutorCount: 64, QueueCap: 1000,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if acc.MissingIndex != 0 || acc.Duplicate != 0 {
				t.Fatalf("shard %d/%d: missing %d duplicate %d, want 0", id, shards, acc.MissingIndex, acc.Duplicate)
			}
			if acc.Dispatched == 0 {
				t.Fatalf("shard %d/%d dispatched nothing", id, shards)
			}
		}
	}
}

// With OnMiss, Run streams misses and keeps none.
func TestRunOnMissKeepsNothing(t *testing.T) {
	clock := port.NewVirtual(0)
	var n int
	causes := map[Cause]int{}
	misses, err := Run(context.Background(), planWith("constant:1000/s", "Drop"), Config{
		MaxArrivals: 500, ExecutorCount: 1, QueueCap: 1, StartMono: 0, EndMono: int64(time.Second),
		OnMiss: func(m Miss) { n++; causes[m.Cause]++ },
	}, clock, func(Dispatch) {}) // never Done: every later arrival is dropped
	if err != nil {
		t.Fatal(err)
	}
	if misses != nil {
		t.Fatalf("Run kept %d misses with OnMiss set", len(misses))
	}
	if n != 499 || causes[CauseDropPolicy] != 499 {
		t.Fatalf("OnMiss saw %d (%v), want 499 drop_policy", n, causes)
	}
}

// Under Queue, an arrival that waits for the in-flight ceiling is reported.
func TestQueueCeilingWaitIsReported(t *testing.T) {
	plan := planWith("constant:200/s", "Queue")
	plan.Scenarios[0].InFlightCeiling = 1
	var mu sync.Mutex
	waits := 0
	clock := port.NewSystem()
	start := clock.Mono()
	var wg sync.WaitGroup
	_, err := Run(context.Background(), plan, Config{
		MaxArrivals: 20, ExecutorCount: 4, QueueCap: 4, StartMono: start, EndMono: start + int64(200*time.Millisecond),
		OnCeilingWait: func(Arrival) { mu.Lock(); waits++; mu.Unlock() },
	}, clock, func(d Dispatch) {
		wg.Add(1)
		go func() { defer wg.Done(); time.Sleep(20 * time.Millisecond); d.Done() }()
	})
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if waits == 0 {
		t.Fatal("no ceiling wait reported under Queue with a 20ms journey at 200/s and ceiling 1")
	}
}

func TestThinkRangeAndGracefulStop(t *testing.T) {
	v, ok, err := ParseVUs("vus:3,think=1s-3s,gracefulStop=10s")
	if err != nil || !ok || v.Think != time.Second || v.ThinkMax != 3*time.Second {
		t.Fatalf("ParseVUs = %+v %v %v", v, ok, err)
	}
	seen := map[time.Duration]bool{}
	for it := uint64(0); it < 100; it++ {
		d := v.ThinkFor(42, 0, 1, it)
		if d < time.Second || d > 3*time.Second {
			t.Fatalf("think %s outside 1s-3s", d)
		}
		if d != v.ThinkFor(42, 0, 1, it) {
			t.Fatal("ThinkFor is not deterministic")
		}
		seen[d] = true
	}
	if len(seen) < 90 {
		t.Fatalf("only %d distinct think times", len(seen))
	}
	if _, _, err := ParseVUs("vus:3,think=3s-1s"); err == nil {
		t.Fatal("inverted think range accepted")
	}
	if v, _, _ := ParseVUs("vustages:0,10s:5,think=500ms-1s"); v.ThinkMax != time.Second {
		t.Fatalf("vustages think range: %+v", v)
	}
	if v, _, _ := ParseVUs("vus:2,think=1s"); v.ThinkFor(1, 0, 0, 0) != time.Second {
		t.Fatal("fixed think changed")
	}

	d, ok, err := GracefulStop("constant:5/s,weight=2,gracefulStop=10s")
	if err != nil || !ok || d != 10*time.Second {
		t.Fatalf("GracefulStop = %s %v %v", d, ok, err)
	}
	if err := ValidateWorkload("constant:5/s,weight=2,gracefulStop=10s"); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := GracefulStop("constant:5/s"); ok {
		t.Fatal("gracefulStop reported on a workload without it")
	}
	if err := ValidateWorkload("constant:5/s,gracefulStop=-1s"); err == nil {
		t.Fatal("negative gracefulStop accepted")
	}
	if got := WithGracefulStop("vus:2", 5*time.Second); got != "vus:2,gracefulStop=5s" {
		t.Fatalf("WithGracefulStop = %q", got)
	}
}
