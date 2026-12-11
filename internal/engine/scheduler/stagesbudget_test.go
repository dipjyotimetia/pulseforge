package scheduler

import (
	"testing"
	"time"
)

// ExpectedArrivals counts a staged profile only over the window, like the
// other models: a 200s profile run with a 10s hard end is budgeted for
// what the scheduler offers in 10s, not for all 20000 arrivals.
func TestExpectedArrivalsStagesHonoursWindow(t *testing.T) {
	p := planWith("stages:100/s,200s:100/s", "Drop")
	window := 10 * time.Second
	total, _, err := ExpectedArrivals(p, window, nil)
	if err != nil {
		t.Fatal(err)
	}
	ds, _, err := Simulate(p, Config{MaxArrivals: 1 << 20, EndMono: int64(window), ExecutorCount: 64, QueueCap: 1 << 20}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if total < uint64(len(ds)) || total > uint64(len(ds))+1 {
		t.Fatalf("ExpectedArrivals over %s = %d, scheduler offers %d in that window", window, total, len(ds))
	}
}

func TestExpectedArrivalsStagesCounts(t *testing.T) {
	cases := []struct {
		workload string
		window   time.Duration
		want     uint64
	}{
		// Same +1 convention as constant: 0..1000 at or before 10s.
		{"stages:100/s,200s:100/s", 10 * time.Second, 1001},
		{"constant:100/s", 10 * time.Second, 1001},
		// A window longer than the profile yields the whole profile.
		{"stages:100/s,5s:100/s", 10 * time.Second, 500},
		{"stages:100/s,10s:100/s", 10 * time.Second, 1000},
		// Ramp up 0->100/s over 10s: N(5s) = 125.
		{"stages:0/s,10s:100/s", 5 * time.Second, 126},
		// Second stage: 10s at 100/s, then 10s down to 0; N(15s) = 1000+375.
		{"stages:100/s,10s:100/s,10s:0/s", 15 * time.Second, 1376},
	}
	for _, c := range cases {
		got, _, err := ExpectedArrivals(planWith(c.workload, "Drop"), c.window, nil)
		if err != nil {
			t.Fatalf("%s: %v", c.workload, err)
		}
		if got != c.want {
			t.Errorf("ExpectedArrivals(%s, %s) = %d, want %d", c.workload, c.window, got, c.want)
		}
	}
}
