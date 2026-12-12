package summary

import (
	"testing"
	"time"
)

// A small but real failure share must not publish as failure_rate 0 or
// pass_rate 1: a CI gate on `failure_rate > 0` or `pass_rate < 1` must see
// one failure in 3,000,000.
func TestRatiosDoNotRoundFailuresAway(t *testing.T) {
	s := Build(Input{
		Run:      "r",
		Duration: 10 * time.Second,
		Counters: map[string]uint64{
			"journeys.s.completed": 2_999_999,
			"journeys.s.failed":    1,
			"checks.ok.total":      3_000_000,
			"checks.ok.pass":       2_999_999,
		},
	})
	sc := s.Scenarios["s"]
	if sc.Failed != 1 || sc.FailureRate == 0 {
		t.Errorf("scenario s: failed %d, failure_rate %v; want a non-zero failure_rate (1/3e6)", sc.Failed, sc.FailureRate)
	}
	if len(s.Checks) != 1 {
		t.Fatalf("checks %+v", s.Checks)
	}
	if c := s.Checks[0]; c.Failed != 1 || c.PassRate == 1 {
		t.Errorf("check ok: failed %d, pass_rate %v; want pass_rate below 1", c.Failed, c.PassRate)
	}
}
