package report

import (
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

// One step measured twice (latency_nano, which the compiler gives every op
// step, plus a ttfb_nano metric the plan adds): the engine counts every op
// into both metrics' .total/.errors counters. The scenario table must still
// show the step's 100 requests and 4 errors, not 200 and 8.
func TestScenarioRequestsDoubleCountedWithSecondMeasure(t *testing.T) {
	ev := &Evidence{
		Plan: &planv0.Plan{Metrics: []*planv0.MetricDef{
			{Scenario: "browse", Step: "home", Measure: "latency_nano"},
			{Scenario: "browse", Step: "home", Measure: "ttfb_nano"},
		}},
		Counters: map[string]uint64{
			"ops.total": 100, "ops.failed": 4,
			"browse.home.latency_nano.total": 100, "browse.home.latency_nano.errors": 4,
			"browse.home.ttfb_nano.total": 100, "browse.home.ttfb_nano.errors": 4,
			"journeys.browse.completed": 96, "journeys.browse.failed": 4,
		},
		Histograms: map[string]*hdr.Histogram{
			"browse.home.latency_nano": hist(5e6, 6e6),
			"browse.home.ttfb_nano":    hist(1e6, 2e6),
		},
	}
	steps := stepStats(ev, stepKeys(ev))
	scen := scenarioStats(ev, steps)
	if len(scen) != 1 {
		t.Fatalf("scenarios %+v", scen)
	}
	s := scen[0]
	if s.Requests != 100 || s.Errors != 4 || s.Steps != 1 {
		t.Fatalf("scenario browse: requests %d, errors %d, steps %d; want 100, 4, 1 (one step, ops.total 100)", s.Requests, s.Errors, s.Steps)
	}
}

func TestNoSyntheticLatencyFromOtherMeasures(t *testing.T) {
	ev := &Evidence{Histograms: map[string]*hdr.Histogram{"s.get.service_nano": hist(2e6), "s.get.ttfb_nano": hist(1e6)}}
	series := stepKeys(ev)
	if mergeSteps(ev.Histograms, series) != nil {
		t.Fatal("mixed two distinct measures into request latency")
	}
	panels := distPanels(nil, stepStats(ev, series), nil)
	if len(panels) != 2 || !panels[0].Selected {
		t.Fatal("expected both measured distributions")
	}
}
