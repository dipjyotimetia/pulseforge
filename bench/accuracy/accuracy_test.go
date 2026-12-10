package accuracy

import (
	"context"
	"testing"
	"time"
)

func TestFlagsBrokenGenerator(t *testing.T) {
	ctx := context.Background()
	base, cleanup, err := StartRefserver(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()

	h := NewHarness(base)
	stallBegin := time.Now()
	if err := h.ApplyScript(ctx, []byte(`{"latency":{"kind":"fixed","fixed_ns":500000},"rand_seed":7,"stall_for":"200ms"}`)); err != nil {
		t.Fatal(err)
	}
	stallEnd := stallBegin.Add(200 * time.Millisecond)

	// Overlap generator with the stall window so dropped samples skew percentiles low.
	gen := &Generator{
		URL:         base + "/http/echo",
		Interval:    3 * time.Millisecond,
		Count:       80,
		DropStalled: true,
	}
	gen.SetStallWindow(stallBegin.UnixNano(), stallEnd.UnixNano())
	arrivals, err := gen.Run(ctx, stallBegin.Add(-10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	truth, err := h.FetchTruth(ctx, 500)
	if err != nil {
		t.Fatal(err)
	}

	baseline := measureBaseline(ctx, t, h, 30)
	err = CompareLatency(arrivals, truth, baseline, 8*time.Millisecond.Nanoseconds())
	if err == nil {
		t.Fatal("expected broken generator to fail comparison")
	}
}

func TestAccuracyHealthy(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		script string
		tol    time.Duration
	}{
		{
			name:   "fixed",
			script: `{"latency":{"kind":"fixed","fixed_ns":8000000},"rand_seed":11,"error_rate":0}`,
			tol:    12 * time.Millisecond,
		},
		{
			name:   "bimodal",
			script: `{"latency":{"kind":"bimodal","low_ns":3000000,"high_ns":25000000,"high_weight":0.2},"rand_seed":13}`,
			tol:    15 * time.Millisecond,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			base, cleanup, err := StartRefserver(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanup()

			h := NewHarness(base)
			if err := h.ApplyScript(ctx, []byte(tc.script)); err != nil {
				t.Fatal(err)
			}
			baseline := measureBaseline(ctx, t, h, 25)
			if err := h.ApplyScript(ctx, []byte(tc.script)); err != nil {
				t.Fatal(err)
			}
			before, err := h.FetchTruth(ctx, 10_000)
			if err != nil {
				t.Fatal(err)
			}

			gen := &Generator{
				URL:      base + "/http/echo",
				Interval: 15 * time.Millisecond,
				Count:    60,
			}
			arrivals, err := gen.Run(ctx)
			if err != nil {
				t.Fatal(err)
			}
			after, err := h.FetchTruth(ctx, 10_000)
			if err != nil {
				t.Fatal(err)
			}
			truth := after[len(before):]
			if err := CompareLatency(arrivals, truth, baseline, tc.tol.Nanoseconds()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func measureBaseline(ctx context.Context, t *testing.T, h *Harness, n int) int64 {
	t.Helper()
	if err := h.ApplyScript(ctx, []byte(`{"latency":{"kind":"fixed","fixed_ns":0},"rand_seed":99}`)); err != nil {
		t.Fatal(err)
	}
	gen := &Generator{URL: h.BaseURL + "/http/echo", Interval: 5 * time.Millisecond, Count: n}
	arrivals, err := gen.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(arrivals) == 0 {
		t.Fatal("no baseline samples")
	}
	var sum int64
	for _, a := range arrivals {
		sum += a
	}
	return sum / int64(len(arrivals))
}
