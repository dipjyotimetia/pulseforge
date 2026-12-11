package evidence

import "testing"

func TestIntervalOnly(t *testing.T) {
	for key, want := range map[string]bool{
		"in_flight": true, "vus": true, "active.browse": true, "worker:w1:ops.total": true,
		"ops.total": false, "vu_iterations": false, "journeys.browse.failed": false, "bytes.sent": false,
	} {
		if got := IntervalOnly(key); got != want {
			t.Errorf("IntervalOnly(%q) = %v, want %v", key, got, want)
		}
	}
}
