package scheduler

import (
	"math"
	"testing"
	"time"
)

// constant:R/s intends arrival k at floor(k*1e9/R). A truncated gap
// multiplied by k ran fast when R does not divide 1e9: 3/s over 1s offered
// 4 arrivals and 30000/s over 10s offered 300,004.
func TestConstantRateDoesNotRunFast(t *testing.T) {
	const sec = int64(time.Second)
	for _, tc := range []struct {
		model  string
		window int64
		want   uint64
	}{
		{"constant:10/s", sec, 10}, // control: 1e9/10 is exact
		{"constant:3/s", sec, 3},
		{"constant:7/s", sec, 7},
		{"constant:30000/s", 10 * sec, 300_000},
	} {
		plan := planWith(tc.model, "Drop")
		acc, err := Account(plan, Config{
			MaxArrivals: 10_000_000, StartMono: 0, EndMono: tc.window,
			ExecutorCount: 1, QueueCap: 1 << 20,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if acc.Dispatched != tc.want {
			t.Errorf("%s over %s: dispatched %d arrivals, want %d (rate x window)", tc.model, time.Duration(tc.window), acc.Dispatched, tc.want)
		}
		// The arrival budget must cover every in-window arrival.
		budget, _, err := ExpectedArrivals(plan, time.Duration(tc.window), nil)
		if err != nil || budget < acc.Dispatched {
			t.Errorf("%s: ExpectedArrivals %d < dispatched %d (%v)", tc.model, budget, acc.Dispatched, err)
		}
	}
}

// Rates that divide 1e9 keep exact k*gap times; huge indexes saturate.
func TestConstantOffset(t *testing.T) {
	for _, tc := range []struct {
		idx  uint64
		rate float64
		want int64
	}{
		{7, 10, 700_000_000},
		{3, 3, 1_000_000_000},
		{2, 3, 666_666_666},
		{5, 50_000, 100_000},
		{3, 2.5, 1_200_000_000},
		{4, 2e9, 4},
		{math.MaxUint64, 1, math.MaxInt64},
		{math.MaxUint64 / 2, 3, math.MaxInt64},
		{1 << 62, 1e-11, math.MaxInt64},
	} {
		if got := constantOffset(tc.idx, tc.rate); got != tc.want {
			t.Errorf("constantOffset(%d, %v) = %d, want %d", tc.idx, tc.rate, got, tc.want)
		}
	}
}
