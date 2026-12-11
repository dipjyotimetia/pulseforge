package deploy

import (
	"os"
	"regexp"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/engine/export"
)

// ci-check.sh compares Prometheus' journey total with summary.json's
// counters.started. pulseforge_journeys_total also counts outcome="missed"
// (arrivals that never started: queue full, late, cancelled) and
// outcome="paused", which "started" does not, and the default validity gate
// lets a valid run miss up to 0.1% of arrivals. Summing every outcome makes
// the demo's accuracy check fail on a valid run, so the query must select
// only the outcomes that count as started.
func TestCICheckJourneyQueryCountsUnstartedOutcomes(t *testing.T) {
	raw, err := os.ReadFile("demo/ci-check.sh")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`got_jny=\$\(promq "([^"]*(?:\\"[^"]*)*)"\)`).FindSubmatch(raw)
	if m == nil {
		t.Fatal("ci-check.sh: no got_jny query")
	}
	query := string(m[1])

	// What the registry exports for 12 started journeys (10 completed, one
	// failed, one interrupted), one missed arrival and one paused one
	// (export.Outcomes order: completed, failed, interrupted, missed, paused).
	r := export.NewRegistry("run", "w1")
	r.Declare("s")
	for range 10 {
		r.Journey("s", export.OutcomeCompleted)
	}
	r.Journey("s", export.OutcomeFailed)
	r.Journey("s", export.OutcomeInterrupted)
	r.DroppedArrival("s")
	r.Journey("s", export.OutcomeMissed)
	r.Journey("s", export.OutcomePaused)
	started := 12.0
	om := regexp.MustCompile(`outcome=~\\"([^\\"]*)\\"`).FindStringSubmatch(query)
	if om == nil {
		t.Fatalf("ci-check journey query %q has no outcome=~ matcher: it would sum every outcome (missed/paused arrivals never started)", query)
	}
	keep := regexp.MustCompile("^(?:" + om[1] + ")$") // PromQL regex matchers are anchored
	var promSum float64
	for _, f := range r.Gather() {
		if f.Name != export.NameJourneys {
			continue
		}
		for _, s := range f.Samples {
			for _, l := range s.Labels {
				if l.Name == "outcome" && keep.MatchString(l.Value) {
					promSum += s.Value
				}
			}
		}
	}
	if promSum != started {
		t.Fatalf("ci-check journey query %q: Prometheus %v vs summary started %v", query, promSum, started)
	}
}
