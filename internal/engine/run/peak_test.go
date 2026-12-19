package run

import (
	"testing"

	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// The interval snapshot records the high-water mark of journeys in flight
// and live users, not only their level at the end of the interval: a
// burst between two readings used to leave "Peak in flight" too low.
func TestSampleGaugesRecordsIntervalPeak(t *testing.T) {
	r := &runner{live: newLiveWindow()}
	for range 50 {
		enter(&r.live.inFlight, &r.live.inFlightPeak)
	}
	for range 45 {
		r.live.inFlight.Add(-1)
	}
	enter(&r.live.vus, &r.live.vusPeak)
	g := r.sampleGauges()
	if g["in_flight"] != 5 || g[iev.InFlightPeak] != 50 || g[iev.VUsPeak] != 1 {
		t.Fatalf("gauges %v, want in_flight 5 with peak 50 and vus peak 1", g)
	}
	// The next interval's peak starts at the level it inherits.
	if g = r.sampleGauges(); g[iev.InFlightPeak] != 5 {
		t.Fatalf("next interval peak %d, want 5", g[iev.InFlightPeak])
	}
}
