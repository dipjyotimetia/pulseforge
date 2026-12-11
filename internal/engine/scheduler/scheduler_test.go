package scheduler

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

func planWith(model, policy string) *planv0.Plan {
	return &planv0.Plan{
		Scenarios: []*planv0.Scenario{{
			WorkloadModel:  model,
			OverloadPolicy: policy,
		}},
	}
}

func planMany(specs ...[2]string) *planv0.Plan {
	sc := make([]*planv0.Scenario, len(specs))
	for i, sp := range specs {
		sc[i] = &planv0.Scenario{WorkloadModel: sp[0], OverloadPolicy: sp[1]}
	}
	return &planv0.Plan{Scenarios: sc}
}

func sumMissed(m map[Cause]uint64) uint64 {
	var n uint64
	for _, v := range m {
		n += v
	}
	return n
}

func TestAccountTenMillion(t *testing.T) {
	cfg := Config{
		Seed:          1,
		QueueCap:      8,
		ExecutorCount: 4,
		MaxArrivals:   10_000_000,
	}
	stall := func(executor int, index uint64) bool {
		return index%100000 == 0
	}
	start := time.Now()
	acc, err := Account(planWith("constant:1000000/s", "Drop"), cfg, stall)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed > 10*time.Second*raceSlowdown {
		t.Fatalf("Account took %s for 10M arrivals", elapsed)
	}
	got := acc.Dispatched + sumMissed(acc.Missed)
	if got != 10_000_000 {
		t.Fatalf("dispatched+missed = %d, want 10000000 (dispatched %d missed %v)", got, acc.Dispatched, acc.Missed)
	}
	if acc.Duplicate != 0 || acc.MissingIndex != 0 {
		t.Fatalf("duplicate %d missing %d", acc.Duplicate, acc.MissingIndex)
	}
	if acc.Abort {
		t.Fatal("abort")
	}
	if acc.Missed[CauseExecutorStalled] == 0 || acc.Missed[CauseDropPolicy] == 0 {
		t.Fatalf("misses = %v", acc.Missed)
	}
}

func TestShardPartition(t *testing.T) {
	const n = 1000
	p := planWith("constant:1000/s", "Drop")
	base := Config{Seed: 9, MaxArrivals: n, ExecutorCount: 4, QueueCap: 64, StartMono: 50}
	unsharded, misses, err := Simulate(p, base, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(misses) != 0 || len(unsharded) != n {
		t.Fatalf("unsharded dispatches %d misses %d", len(unsharded), len(misses))
	}
	seen := make([]int, n)
	for shard := uint32(0); shard < 8; shard++ {
		cfg := base
		cfg.ShardCount = 8
		cfg.ShardID = shard
		got, misses, err := Simulate(p, cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(misses) != 0 {
			t.Fatalf("shard %d misses %d", shard, len(misses))
		}
		for _, d := range got {
			idx := d.Arrival.Index
			if idx >= n || uint32(idx%8) != shard {
				t.Fatalf("shard %d index %d", shard, idx)
			}
			if d.Arrival.IntendedMono != unsharded[idx].Arrival.IntendedMono {
				t.Fatalf("shard %d index %d time %d, unsharded %d", shard, idx, d.Arrival.IntendedMono, unsharded[idx].Arrival.IntendedMono)
			}
			seen[idx]++
		}
	}
	for i, c := range seen {
		if c != 1 {
			t.Fatalf("index %d seen %d times", i, c)
		}
	}

	// Poisson intended times follow the unsharded stream, not the shard id.
	pp := planWith("poisson:1000/s", "Drop")
	all, _, err := Simulate(pp, base, nil)
	if err != nil {
		t.Fatal(err)
	}
	partCfg := base
	partCfg.ShardCount = 4
	partCfg.ShardID = 1
	part, _, err := Simulate(pp, partCfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(part) == 0 {
		t.Fatal("empty shard")
	}
	for _, d := range part {
		if d.Arrival.IntendedMono != all[d.Arrival.Index].Arrival.IntendedMono {
			t.Fatalf("poisson index %d shard time %d unsharded %d", d.Arrival.Index, d.Arrival.IntendedMono, all[d.Arrival.Index].Arrival.IntendedMono)
		}
	}
}

func TestSimulateDeterministic(t *testing.T) {
	p := planMany([2]string{"poisson:800/s", "Drop"}, [2]string{"constant:400/s", "Queue"})
	cfg := Config{Seed: 42, MaxArrivals: 300, StartMono: 1000, ExecutorCount: 3}
	aD, aM, err := Simulate(p, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	bD, bM, err := Simulate(p, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(aD) == 0 || len(aD) != len(bD) || len(aM) != len(bM) {
		t.Fatalf("len dispatch %d/%d miss %d/%d", len(aD), len(bD), len(aM), len(bM))
	}
	for i := range aD {
		if aD[i].Arrival != bD[i].Arrival || aD[i].Executor != bD[i].Executor {
			t.Fatalf("dispatch %d %+v vs %+v", i, aD[i], bD[i])
		}
	}
	for i := range aM {
		if aM[i] != bM[i] {
			t.Fatalf("miss %d %+v vs %+v", i, aM[i], bM[i])
		}
	}
	acc, err := Account(p, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if acc.Duplicate != 0 || acc.MissingIndex != 0 || acc.Abort {
		t.Fatalf("%+v", acc)
	}
	if acc.Dispatched != uint64(len(aD)) {
		t.Fatalf("account dispatched %d simulate %d", acc.Dispatched, len(aD))
	}
}

func TestConstantGaps(t *testing.T) {
	for _, rate := range []int64{100, 10000, 50000} {
		rate := rate
		t.Run(strconv.FormatInt(rate, 10), func(t *testing.T) {
			model := "constant:" + strconv.FormatInt(rate, 10) + "/s"
			ds, misses, err := Simulate(planWith(model, "Drop"), Config{
				MaxArrivals: 1001,
				StartMono:   7,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(misses) != 0 {
				t.Fatalf("misses %d", len(misses))
			}
			if len(ds) < 1001 {
				t.Fatalf("arrivals %d, want at least 1001 so there are 1000 gaps", len(ds))
			}
			want := int64(1_000_000_000) / rate
			if ds[0].Arrival.IntendedMono != 7 {
				t.Fatalf("first %d", ds[0].Arrival.IntendedMono)
			}
			for i := 1; i < len(ds); i++ {
				got := ds[i].Arrival.IntendedMono - ds[i-1].Arrival.IntendedMono
				if got != want {
					t.Fatalf("gap %d = %d, want %d", i, got, want)
				}
			}
		})
	}

	// weight multiplies the rate before the integer gap division.
	ds, _, err := Simulate(planWith("constant:100/s,weight=2", "Drop"), Config{MaxArrivals: 3, StartMono: 0}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(ds) != 3 || ds[1].Arrival.IntendedMono-ds[0].Arrival.IntendedMono != 5_000_000 {
		t.Fatalf("weighted gaps %+v", ds)
	}
}

func TestPoissonGaps(t *testing.T) {
	// Exponential inter-arrivals have variance mean^2 and a heavy tail, so
	// a few thousand draws still move the sample variance by several percent.
	// Truncation to nanoseconds and the floor of 1 ns add a negligible bias
	// beside that sampling noise. Tolerances stay at 15% of the mean for
	// 100/s (at least 2000 gaps) and 5% for 10k/s and 50k/s (at least 20000
	// gaps), and 25% of the exponential variance at every rate. The stream
	// is splitmix64 with a fixed seed; a miss is a generator bug.
	cases := []struct {
		rate    float64
		minGaps int
		n       uint64
		meanTol float64
	}{
		{rate: 100, minGaps: 2000, n: 5001, meanTol: 0.15},
		{rate: 10000, minGaps: 20000, n: 30001, meanTol: 0.05},
		{rate: 50000, minGaps: 20000, n: 30001, meanTol: 0.05},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(strconv.FormatInt(int64(tc.rate), 10), func(t *testing.T) {
			model := "poisson:" + strconv.FormatInt(int64(tc.rate), 10) + "/s"
			ds, misses, err := Simulate(planWith(model, "Drop"), Config{
				Seed:        42,
				MaxArrivals: tc.n,
				StartMono:   0,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(misses) != 0 {
				t.Fatalf("misses %d", len(misses))
			}
			gaps := len(ds) - 1
			if gaps < tc.minGaps {
				t.Fatalf("gaps %d, want at least %d", gaps, tc.minGaps)
			}
			var sum, sumsq float64
			for i := 1; i < len(ds); i++ {
				g := float64(ds[i].Arrival.IntendedMono - ds[i-1].Arrival.IntendedMono)
				sum += g
				sumsq += g * g
			}
			nf := float64(gaps)
			mean := sum / nf
			variance := (sumsq - sum*sum/nf) / (nf - 1)
			wantMean := 1e9 / tc.rate
			wantVar := wantMean * wantMean
			if math.Abs(mean-wantMean)/wantMean > tc.meanTol {
				t.Fatalf("mean gap %g, want %g ±%g%%", mean, wantMean, tc.meanTol*100)
			}
			if math.Abs(variance-wantVar)/wantVar > 0.25 {
				t.Fatalf("variance %g, want %g ±25%%", variance, wantVar)
			}

			again, _, err := Simulate(planWith(model, "Drop"), Config{
				Seed:        42,
				MaxArrivals: tc.n,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			last, prev := again[len(again)-1], ds[len(ds)-1]
			if len(again) != len(ds) || last.Arrival != prev.Arrival || last.Executor != prev.Executor {
				t.Fatal("poisson sequence changed across calls")
			}
		})
	}
}

func TestOverloadPolicies(t *testing.T) {
	cfg := Config{MaxArrivals: 10, QueueCap: 2, ExecutorCount: 1, StartMono: 5}
	stall := func(ex int, index uint64) bool {
		if ex != int(index%uint64(cfg.ExecutorCount)) {
			t.Errorf("executor %d for index %d", ex, index)
		}
		return true
	}

	t.Run("drop", func(t *testing.T) {
		acc, err := Account(planWith("constant:1000/s", "Drop"), cfg, stall)
		if err != nil {
			t.Fatal(err)
		}
		if acc.Abort || acc.Dispatched != 0 {
			t.Fatalf("%+v", acc)
		}
		if acc.Missed[CauseExecutorStalled] != 2 || acc.Missed[CauseDropPolicy] != 8 {
			t.Fatalf("misses %v", acc.Missed)
		}
		if acc.Dispatched+sumMissed(acc.Missed) != 10 {
			t.Fatalf("counted %d", acc.Dispatched+sumMissed(acc.Missed))
		}
	})

	t.Run("queue", func(t *testing.T) {
		acc, err := Account(planWith("constant:1000/s", "Queue"), cfg, stall)
		if err != nil {
			t.Fatal(err)
		}
		if acc.Abort || acc.Dispatched != 0 {
			t.Fatalf("%+v", acc)
		}
		if acc.Missed[CauseExecutorStalled] != 2 || acc.Missed[CauseQueueFull] != 8 {
			t.Fatalf("misses %v", acc.Missed)
		}
	})

	t.Run("abort", func(t *testing.T) {
		acc, err := Account(planWith("constant:1000/s", "Abort"), cfg, stall)
		if err != nil {
			t.Fatal(err)
		}
		if !acc.Abort {
			t.Fatal("expected abort")
		}
		if acc.Dispatched != 0 || acc.Missed[CauseExecutorStalled] != 2 || acc.Missed[CauseQueueFull] != 0 || acc.Missed[CauseDropPolicy] != 0 {
			t.Fatalf("%+v", acc)
		}
		counted := acc.Dispatched + sumMissed(acc.Missed)
		if counted != 2 || counted >= cfg.MaxArrivals {
			t.Fatalf("counted %d, abort should stop before MaxArrivals", counted)
		}
		ds, misses, err := Simulate(planWith("constant:1000/s", "Abort"), cfg, stall)
		if err != nil {
			t.Fatal(err)
		}
		if len(ds) != 0 || len(misses) != 2 {
			t.Fatalf("simulate dispatch %d miss %d", len(ds), len(misses))
		}
	})

	t.Run("nil stall does not occupy a slot", func(t *testing.T) {
		acc, err := Account(planWith("constant:1000/s", "Drop"), cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		if acc.Dispatched != 10 || sumMissed(acc.Missed) != 0 || acc.Abort {
			t.Fatalf("%+v", acc)
		}
	})
}

func TestClosedThinkZero(t *testing.T) {
	const start int64 = 80
	ds, misses, err := Simulate(planWith("closed:5", "Drop"), Config{
		MaxArrivals: 100,
		StartMono:   start,
		Think:       0,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(misses) != 0 || len(ds) != 5 {
		t.Fatalf("dispatch %d miss %d", len(ds), len(misses))
	}
	for i, d := range ds {
		if d.Arrival.Index != uint64(i) || d.Arrival.IntendedMono != start {
			t.Fatalf("arrival %d %+v", i, d.Arrival)
		}
	}

	capped, _, err := Simulate(planWith("closed:100", "Drop"), Config{MaxArrivals: 3, StartMono: start}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(capped) != 3 {
		t.Fatalf("closed capped to MaxArrivals, got %d", len(capped))
	}

	paced, _, err := Simulate(planWith("closed:4", "Drop"), Config{
		MaxArrivals: 10,
		StartMono:   start,
		Think:       5 * time.Millisecond,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(paced) != 4 {
		t.Fatalf("paced %d", len(paced))
	}
	for i, d := range paced {
		want := start + int64(i)*int64(5*time.Millisecond)
		if d.Arrival.IntendedMono != want {
			t.Fatalf("index %d time %d want %d", i, d.Arrival.IntendedMono, want)
		}
	}
}

func TestRampMonotonic(t *testing.T) {
	for _, model := range []string{"ramp:10-500/s", "ramp:500-10/s", "ramp:10-500/s,weight=2"} {
		ds, misses, err := Simulate(planWith(model, "Queue"), Config{MaxArrivals: 400, StartMono: 10}, nil)
		if err != nil {
			t.Fatalf("%s: %v", model, err)
		}
		if len(misses) != 0 || len(ds) != 400 {
			t.Fatalf("%s dispatch %d miss %d", model, len(ds), len(misses))
		}
		prev := ds[0].Arrival.IntendedMono
		if prev != 10 {
			t.Fatalf("%s start %d", model, prev)
		}
		for i := 1; i < len(ds); i++ {
			cur := ds[i].Arrival.IntendedMono
			if cur < prev {
				t.Fatalf("%s decreased at %d: %d then %d", model, i, prev, cur)
			}
			prev = cur
		}
	}
}

func TestMergeOrder(t *testing.T) {
	p := planMany(
		[2]string{"constant:1000/s", "Drop"},
		[2]string{"constant:500/s", "Drop"},
		[2]string{"constant:250/s", "Drop"},
	)
	ds, misses, err := Simulate(p, Config{MaxArrivals: 4, StartMono: 0, ExecutorCount: 4}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(misses) != 0 || len(ds) != 12 {
		t.Fatalf("dispatch %d miss %d", len(ds), len(misses))
	}
	want := []Arrival{
		{0, 0, 0},
		{1, 0, 0},
		{2, 0, 0},
		{0, 1, 1_000_000},
		{0, 2, 2_000_000},
		{1, 1, 2_000_000},
		{0, 3, 3_000_000},
		{1, 2, 4_000_000},
		{2, 1, 4_000_000},
		{1, 3, 6_000_000},
		{2, 2, 8_000_000},
		{2, 3, 12_000_000},
	}
	for i, d := range ds {
		if d.Arrival != want[i] {
			t.Fatalf("pos %d got %+v want %+v", i, d.Arrival, want[i])
		}
		if d.Executor != int(d.Arrival.Index%4) {
			t.Fatalf("executor %d index %d", d.Executor, d.Arrival.Index)
		}
	}
}

func TestPastEnd(t *testing.T) {
	ds, misses, err := Simulate(planWith("constant:1000/s", "Drop"), Config{
		MaxArrivals: 10,
		StartMono:   0,
		EndMono:     2_500_000,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(ds) != 3 || len(misses) != 1 {
		t.Fatalf("dispatch %d miss %+v", len(ds), misses)
	}
	if misses[0].Cause != CausePastEnd || misses[0].Arrival.Index != 3 {
		t.Fatalf("miss %+v", misses[0])
	}
	acc, err := Account(planWith("constant:1000/s", "Drop"), Config{
		MaxArrivals: 10,
		StartMono:   0,
		EndMono:     2_500_000,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if acc.Dispatched != 3 || acc.Missed[CausePastEnd] != 1 || acc.Duplicate != 0 || acc.MissingIndex != 0 {
		t.Fatalf("%+v", acc)
	}
}

func TestRejectsUnknownModelAndPolicy(t *testing.T) {
	cfg := Config{MaxArrivals: 4}
	badModels := []string{"", "nope", "constant:100", "constant:0/s", "constant:-5/s", "poisson:0/s", "ramp:0-10/s", "ramp:10/s", "closed:-1", "closed:1,weight=0"}
	for _, m := range badModels {
		if _, err := Account(planWith(m, "Drop"), cfg, nil); err == nil {
			t.Fatalf("model %q accepted", m)
		}
	}
	for _, pol := range []string{"", "drop", "Reject", "QUEUE"} {
		if _, err := Account(planWith("constant:10/s", pol), cfg, nil); err == nil {
			t.Fatalf("policy %q accepted", pol)
		}
	}
	if _, err := Account(nil, cfg, nil); err == nil {
		t.Fatal("nil plan accepted")
	}
	if _, err := Account(planWith("constant:10/s", "Drop"), Config{MaxArrivals: 1, Think: -time.Nanosecond}, nil); err == nil {
		t.Fatal("negative think accepted")
	}
}

func TestSequenceDetectsDuplicateAndGap(t *testing.T) {
	tr := newSeqTracker(1, Config{})
	tr.observe(0, 0)
	tr.observe(0, 2)
	tr.observe(0, 2)
	if tr.missing != 1 || tr.duplicate != 1 {
		t.Fatalf("missing %d duplicate %d", tr.missing, tr.duplicate)
	}
	sh := newSeqTracker(1, Config{ShardCount: 4, ShardID: 1})
	sh.observe(0, 1)
	sh.observe(0, 5)
	sh.observe(0, 13)
	if sh.missing != 1 || sh.duplicate != 0 {
		t.Fatalf("shard missing %d duplicate %d", sh.missing, sh.duplicate)
	}
}

func TestP99(t *testing.T) {
	if P99(nil) != 0 {
		t.Fatal("empty")
	}
	in := []int64{5, 1, 4, 2, 3}
	if P99(in) != 5 {
		t.Fatalf("p99 = %d", P99(in))
	}
	if in[0] != 5 {
		t.Fatal("P99 mutated the input")
	}
	samples := make([]int64, 100)
	for i := range samples {
		samples[i] = int64(i + 1)
	}
	if got := P99(samples); got != 99 {
		t.Fatalf("p99 of 1..100 = %d, want 99", got)
	}
}

func TestRunVirtual(t *testing.T) {
	p := planWith("constant:1000/s", "Drop")
	clock := port.NewVirtual(5_000)
	cfg := Config{
		Seed:          7,
		QueueCap:      1,
		StartMono:     5_000,
		ExecutorCount: 2,
		MaxArrivals:   25,
	}
	var got []Dispatch
	misses, err := Run(context.Background(), p, cfg, clock, func(d Dispatch) {
		d.Done()
		got = append(got, d)
	})
	if err != nil {
		t.Fatal(err)
	}
	wantD, wantM, err := Simulate(p, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(wantD) || len(got) != 25 {
		t.Fatalf("run %d simulate %d", len(got), len(wantD))
	}
	if len(misses) != len(wantM) {
		t.Fatalf("misses run %d simulate %d", len(misses), len(wantM))
	}
	for i := range got {
		if got[i].Arrival != wantD[i].Arrival || got[i].Executor != wantD[i].Executor {
			t.Fatalf("dispatch %d run %+v simulate %+v", i, got[i].Arrival, wantD[i].Arrival)
		}
	}
}

func TestRunQueueWait(t *testing.T) {
	clock := port.NewVirtual(0)
	cfg := Config{
		QueueCap:      1,
		ExecutorCount: 1,
		StartMono:     0,
		EndMono:       int64(5 * time.Millisecond),
		MaxArrivals:   100,
	}
	var n int
	misses, err := run(context.Background(), planWith("constant:1000/s", "Queue"), cfg, func(int, uint64) bool {
		return true
	}, clock, func(Dispatch) { n++ })
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("dispatched %d, stall should wedge the only slot", n)
	}
	var stalled, blocked, past uint64
	for _, m := range misses {
		switch m.Cause {
		case CauseExecutorStalled:
			stalled++
		case CauseQueueBlocked:
			// Due inside the window, still waiting when it closed.
			if m.Arrival.IntendedMono >= cfg.EndMono {
				t.Fatalf("queue_blocked arrival intended at %d, past the end", m.Arrival.IntendedMono)
			}
			blocked++
		case CausePastEnd:
			if m.Arrival.IntendedMono < cfg.EndMono {
				t.Fatalf("past_end arrival intended at %d, inside the window", m.Arrival.IntendedMono)
			}
			past++
		default:
			t.Fatalf("unexpected %s", m.Cause)
		}
	}
	if stalled != 1 || blocked == 0 {
		t.Fatalf("stalled %d blocked %d past %d misses %+v", stalled, blocked, past, misses)
	}
	if clock.Mono() < cfg.EndMono {
		t.Fatalf("clock %d did not reach end %d", clock.Mono(), cfg.EndMono)
	}
}

func TestRunSystemLag(t *testing.T) {
	// make test-race first runs this test in isolation without instrumentation
	// at the production 2 ms budget. Exercise the same 2,000 dispatches
	// under -race with the package's instrumented wall-clock allowance.
	const budget = 2 * time.Millisecond * raceSlowdown
	var attempts [3]time.Duration
	for i := range attempts {
		got, err := measureSystemLag()
		if err != nil {
			t.Fatal(err)
		}
		attempts[i] = time.Duration(got)
		if attempts[i] < budget {
			return
		}
	}
	t.Fatalf("p99 lag by attempt %v, want < %s", attempts, budget)
}

func measureSystemLag() (int64, error) {
	p := planWith("constant:20000/s", "Drop")
	clock := port.NewSystem()
	start := clock.Mono()
	cfg := Config{
		StartMono:     start,
		EndMono:       start + int64(100*time.Millisecond),
		MaxArrivals:   1_000_000,
		ExecutorCount: 1,
		QueueCap:      1024,
	}
	samples := make([]int64, 0, 4096)
	wall := time.Now()
	misses, err := Run(context.Background(), p, cfg, clock, func(d Dispatch) {
		samples = append(samples, clock.Mono()-d.Arrival.IntendedMono)
		d.Done()
	})
	if err != nil {
		return 0, err
	}
	if time.Since(wall) < 80*time.Millisecond {
		return 0, fmt.Errorf("run took %s, want about 100ms", time.Since(wall))
	}
	if len(samples) != 2000 {
		return 0, fmt.Errorf("dispatched %d, want 2000", len(samples))
	}
	if len(misses) != 1 || misses[0].Cause != CausePastEnd {
		return 0, fmt.Errorf("misses %+v", misses)
	}
	return P99(samples), nil
}

func TestOnlyScenariosSkipsOthers(t *testing.T) {
	p := planMany([2]string{"constant:1000/s", "Drop"}, [2]string{"constant:1000/s", "Queue"})
	cfg := Config{
		MaxArrivals:   10,
		ExecutorCount: 1,
		QueueCap:      8,
		StartMono:     0,
		EndMono:       int64(time.Hour),
		OnlyScenarios: []uint32{1},
	}
	got, _, err := Simulate(p, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) == 0 {
		t.Fatal("expected arrivals for scenario 1")
	}
	for _, d := range got {
		if d.Arrival.Scenario != 1 {
			t.Fatalf("scenario %d", d.Arrival.Scenario)
		}
	}
}

func TestInFlightCeilingStopsIntended(t *testing.T) {
	p := planWith("constant:1000/s", "Abort")
	p.Scenarios[0].InFlightCeiling = 2
	cfg := Config{MaxArrivals: 10, QueueCap: 1024, ExecutorCount: 1, StartMono: 0}
	stall := func(int, uint64) bool { return true }
	acc, err := Account(p, cfg, stall)
	if err != nil {
		t.Fatal(err)
	}
	if !acc.Abort {
		t.Fatal("expected abort when the ceiling is reached")
	}
	if acc.Dispatched != 0 {
		t.Fatalf("dispatched %d", acc.Dispatched)
	}
	if acc.Missed[CauseExecutorStalled] != 2 || acc.Missed[CauseInFlightCeiling] != 1 {
		t.Fatalf("misses %v", acc.Missed)
	}
	// The arrival that hits the ceiling is not given an intended count beyond the stall pair.
	if acc.Dispatched+acc.Missed[CauseExecutorStalled] != 2 {
		t.Fatalf("scheduled %d", acc.Dispatched+acc.Missed[CauseExecutorStalled])
	}
}

func TestRunCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	clock := port.NewVirtual(0)
	misses, err := Run(ctx, planWith("constant:1000/s", "Drop"), Config{MaxArrivals: 10, StartMono: 0}, clock, func(Dispatch) {})
	if err == nil {
		t.Fatal("expected cancellation")
	}
	if len(misses) != 0 {
		t.Fatalf("misses %d", len(misses))
	}
}

// Arrivals intended while paused are skipped with CausePaused, not fired late
// in a burst after resume, and the rest keep their intended times.
func TestRunPausedSkipsWindow(t *testing.T) {
	p := planWith("constant:1000/s", "Drop")
	const origin = 1_000_000
	clock := port.NewVirtual(origin)
	from, to := int64(origin+10_000_000), int64(origin+30_000_000)
	cfg := Config{
		Seed:          3,
		QueueCap:      8,
		StartMono:     origin,
		ExecutorCount: 1,
		MaxArrivals:   100,
		Paused: func() bool {
			m := clock.Mono()
			return m >= from && m < to
		},
	}
	var got []Dispatch
	misses, err := Run(context.Background(), p, cfg, clock, func(d Dispatch) {
		d.Done()
		if lag := clock.Mono() - d.Arrival.IntendedMono; lag > int64(time.Millisecond) {
			t.Errorf("arrival %d fired %dns late", d.Arrival.Index, lag)
		}
		got = append(got, d)
	})
	if err != nil {
		t.Fatal(err)
	}
	paused := 0
	for _, m := range misses {
		if m.Cause != CausePaused {
			t.Fatalf("unexpected miss %+v", m)
		}
		if m.Arrival.IntendedMono < from || m.Arrival.IntendedMono >= to {
			t.Fatalf("skipped arrival outside the pause: %+v", m.Arrival)
		}
		paused++
	}
	if paused < 15 || paused > 22 {
		t.Fatalf("paused %d, want about 20", paused)
	}
	if len(got)+paused != 100 {
		t.Fatalf("dispatched %d + paused %d != 100", len(got), paused)
	}
	for _, d := range got {
		if d.Arrival.IntendedMono > from && d.Arrival.IntendedMono < to {
			t.Fatalf("dispatched inside the pause: %+v", d.Arrival)
		}
	}
}

// A pause that begins while the scheduler waits for a far-off arrival
// stops that arrival from firing mid-pause.
func TestPauseDuringLongWait(t *testing.T) {
	p := planWith("constant:1/s", "Drop")
	const origin = 1_000_000
	clock := port.NewVirtual(origin)
	// Arrival 1 is due at +1s; the pause covers +100ms to +1.5s.
	from, to := int64(origin+100_000_000), int64(origin+1_500_000_000)
	cfg := Config{
		Seed: 3, QueueCap: 8, StartMono: origin, ExecutorCount: 1, MaxArrivals: 3,
		Paused: func() bool {
			m := clock.Mono()
			return m >= from && m < to
		},
	}
	var fired []uint64
	misses, err := Run(context.Background(), p, cfg, clock, func(d Dispatch) {
		d.Done()
		if m := clock.Mono(); m >= from && m < to {
			t.Errorf("arrival %d fired at %d, inside the pause", d.Arrival.Index, m)
		}
		fired = append(fired, d.Arrival.Index)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(misses) != 1 || misses[0].Cause != CausePaused || misses[0].Arrival.Index != 1 {
		t.Fatalf("misses %+v", misses)
	}
	if len(fired) != 2 || fired[0] != 0 || fired[1] != 2 {
		t.Fatalf("fired %v", fired)
	}
}

// On a shard, arrivals spread over every executor lane even when the shard
// count and executor count share a factor.
func TestShardUsesEveryLane(t *testing.T) {
	stallAll := func(int, uint64) bool { return true }
	for _, shards := range []uint32{1, 2, 4} {
		cfg := Config{Seed: 1, QueueCap: 1, ExecutorCount: 4, MaxArrivals: 64, ShardID: 0, ShardCount: shards}
		acc, err := Account(planWith("constant:1000/s", "Drop"), cfg, stallAll)
		if err != nil {
			t.Fatal(err)
		}
		// Each lane takes one stalled arrival before it is full.
		if got := acc.Missed[CauseExecutorStalled]; got != 4 {
			t.Fatalf("%d shards: %d lanes took an arrival, want 4 (%v)", shards, got, acc.Missed)
		}
	}
}

// Rates so low that index*gap passes MaxInt64 must not wrap to a time
// before the start.
func TestExtremeLowRateDoesNotWrap(t *testing.T) {
	for _, w := range []string{"constant:0.00000000001/s", "poisson:0.00000000001/s"} {
		gens, err := compile(planWith(w, "Drop"), Config{Seed: 1, StartMono: 5, MaxArrivals: 4})
		if err != nil {
			t.Fatal(err)
		}
		g := gens[0]
		prev := int64(0)
		for idx := uint64(0); idx < 4; idx++ {
			at := g.intend(idx)
			if at < 5 || at < prev {
				t.Fatalf("%s: index %d at %d (prev %d)", w, idx, at, prev)
			}
			prev = at
		}
	}
}

// With a window, ramp:A-B/s moves the rate over time, not over the budget:
// 10/s to 100/s over 10s schedules about 550 arrivals, the last near 10s.
func TestRampOverWindow(t *testing.T) {
	end := int64(10 * time.Second)
	ds, _, err := Simulate(planWith("ramp:10-100/s", "Queue"), Config{MaxArrivals: 100_000, StartMono: 0, EndMono: end, ExecutorCount: 1024, QueueCap: 100_000}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(ds); n < 540 || n > 560 {
		t.Fatalf("ramp scheduled %d arrivals, want about 550", n)
	}
	last := ds[len(ds)-2].Arrival.IntendedMono
	if last < end-int64(100*time.Millisecond) {
		t.Fatalf("last in-window arrival at %s, want near 10s", time.Duration(last))
	}
	total, per, err := ExpectedArrivals(planWith("ramp:10-100/s", "Queue"), 10*time.Second, nil)
	if err != nil || total != per || total < 550 || total > 552 {
		t.Fatalf("expected %d/%d %v", total, per, err)
	}
}

// A late joiner skips what was already due and continues the profile from
// the current point: a 10->100/s ramp joined halfway runs at about 55/s+.
func TestSkipBeforeContinuesProfile(t *testing.T) {
	end := int64(10 * time.Second)
	half := int64(5 * time.Second)
	ds, misses, err := Simulate(planWith("ramp:10-100/s", "Queue"), Config{MaxArrivals: 100_000, StartMono: 0, EndMono: end, SkipBeforeMono: half, ExecutorCount: 1024, QueueCap: 100_000}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range misses {
		if m.Cause != CausePastEnd {
			t.Fatalf("skipped arrivals reported as %s", m.Cause)
		}
	}
	first := ds[0].Arrival
	if first.IntendedMono < half || first.Index < 100 {
		t.Fatalf("first arrival index %d at %s, want the profile's index near 5s", first.Index, time.Duration(first.IntendedMono))
	}
	// Second half of a 10->100 ramp over 10s: (55+100)/2*5 = about 387.
	if n := len(ds); n < 380 || n > 395 {
		t.Fatalf("%d arrivals in the second half, want about 387", n)
	}
}

// Shards that skip other shards' indexes in one step (constant, stages)
// still produce exactly the unsharded arrivals between them, at the same
// times, for a shard count that does not divide the arrival count.
func TestShardSkipMatchesUnsharded(t *testing.T) {
	for _, model := range []string{"constant:997/s", "stages:0/s,300ms:900/s,700ms:900/s"} {
		p := planWith(model, "Drop")
		base := Config{EndMono: int64(time.Second), MaxArrivals: 1 << 20, ExecutorCount: 4, QueueCap: 1 << 20}
		all, _, err := Simulate(p, base, nil)
		if err != nil {
			t.Fatal(err)
		}
		byIndex := map[uint64]int64{}
		for _, d := range all {
			byIndex[d.Arrival.Index] = d.Arrival.IntendedMono
		}
		got := 0
		for shard := uint32(0); shard < 7; shard++ {
			cfg := base
			cfg.ShardCount, cfg.ShardID = 7, shard
			part, _, err := Simulate(p, cfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, d := range part {
				want, ok := byIndex[d.Arrival.Index]
				if !ok || want != d.Arrival.IntendedMono || uint32(d.Arrival.Index%7) != shard {
					t.Fatalf("%s shard %d index %d at %d, unsharded %d (%v)", model, shard, d.Arrival.Index, d.Arrival.IntendedMono, want, ok)
				}
				got++
			}
		}
		if got != len(all) {
			t.Fatalf("%s: shards produced %d arrivals, unsharded %d", model, got, len(all))
		}
	}
}
