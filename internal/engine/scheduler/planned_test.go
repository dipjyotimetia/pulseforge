package scheduler

import (
	"math"
	"testing"
	"time"
)

func TestPlannedLoad(t *testing.T) {
	near := func(a, b float64) bool { return math.Abs(a-b) < 1e-6*math.Max(1, math.Abs(b)) }
	cases := []struct {
		wl     string
		hard   time.Duration
		at     time.Duration
		want   float64
		closed bool
	}{
		{"constant:100/s", 10 * time.Second, 5 * time.Second, 500, false},
		{"poisson:50/s", 10 * time.Second, 20 * time.Second, 500, false},
		{"constant:100/s,weight=2", 10 * time.Second, time.Second, 200, false},
		// ramp 10->110/s over 10s: integral to 5s is 50 + 125.
		{"ramp:10-110/s", 10 * time.Second, 5 * time.Second, 175, false},
		{"stages:0/s,10s:100/s,10s:100/s", 20 * time.Second, 15 * time.Second, 500 + 500, false},
		{"vus:10", 10 * time.Second, 4 * time.Second, 40, true},
		{"vus:10,rampUp=10s", 20 * time.Second, 20 * time.Second, 50 + 100, true},
		{"vustages:0,10s:10,10s:0", 30 * time.Second, 30 * time.Second, 100, true},
		{"constant:100/s", 10 * time.Second, -time.Second, 0, false},
	}
	for _, c := range cases {
		got, closed, err := PlannedLoad(c.wl, c.hard, c.at)
		if err != nil {
			t.Fatalf("%s: %v", c.wl, err)
		}
		if closed != c.closed || !near(got, c.want) {
			t.Errorf("%s at %s: got %g closed=%t, want %g closed=%t", c.wl, c.at, got, closed, c.want, c.closed)
		}
	}
}
