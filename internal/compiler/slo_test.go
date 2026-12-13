package compiler

import (
	"bytes"
	"strings"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"github.com/dipjyotimetia/pulseforge/internal/engine/slo"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
)

const sloBase = `name: s
seed: 1
hardEnd: 10s
allowHosts: [api.test]
scenarios:
  - name: checkout
    workload: constant:5/s
    steps:
      - name: pay
        op: http
        kind: post
        url: http://api.test/pay
      - end: true
`

func TestSLOsCompileToThresholds(t *testing.T) {
	plan, diags := compileSrc(t, sloBase+`slos:
  - {name: pay-availability, scenario: checkout, step: pay, sli: availability, objective: 99.9%}
  - {name: pay-latency, scenario: checkout, step: pay, sli: latency, threshold: 300ms, objective: 0.99, window: "2s..", enforce: false}
  - {name: checkout-journeys, scenario: checkout, sli: availability, objective: 99%}
`)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	ths := plan.GetThresholds()
	if len(ths) != 3 {
		t.Fatalf("thresholds %v", ths)
	}
	want := []struct {
		stat   string
		limit  float64
		window string
		key    string
	}{
		{"slo:availability:pay-availability", 0.999, "", "checkout.pay.latency_nano"},
		{"slo-report:latency:300000000:pay-latency", 0.99, "2s..", "checkout.pay.latency_nano"},
		{"slo:availability:checkout-journeys", 0.99, "", "journey_nano:checkout"},
	}
	for i, w := range want {
		th := ths[i]
		if th.GetStatistic() != w.stat || th.GetLimit() != w.limit || th.GetWindow() != w.window || th.GetComparison() != "gte" {
			t.Fatalf("slo %d: %+v, want %+v", i, th, w)
		}
		if !verdict.KnownStatistic(th.GetStatistic()) {
			t.Fatalf("verdict does not know %q", th.GetStatistic())
		}
		m := plan.GetMetrics()[th.GetMetricId()]
		key := m.GetScenario() + "." + m.GetStep() + "." + m.GetMeasure()
		if m.GetMeasure() == verdict.JourneyMeasure {
			key = slo.JourneyPrefix + m.GetScenario()
		}
		if key != w.key {
			t.Fatalf("slo %d reads %s, want %s", i, key, w.key)
		}
	}
}

// A plan without slos: compiles to the same bytes as before the feature.
func TestSLOsLeaveOtherPlansAlone(t *testing.T) {
	a, diags := compileSrc(t, sloBase)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	b, _ := compileSrc(t, sloBase+"slos: []\n")
	da, _ := canonical.Digest(a)
	db, _ := canonical.Digest(b)
	if !bytes.Equal(da[:], db[:]) {
		t.Fatal("an empty slos: block changed the plan digest")
	}
}

func TestSLOsRefused(t *testing.T) {
	for _, tc := range []struct{ slo, want string }{
		{`{name: a, scenario: checkout, step: pay, sli: availability, objective: 100%}`, "below 100%"},
		{`{name: a, scenario: checkout, step: pay, sli: availability, objective: 0}`, "above 0%"},
		{`{name: a, scenario: checkout, step: pay, sli: latency, objective: 99%}`, "needs threshold"},
		{`{name: a, scenario: checkout, step: pay, sli: availability, threshold: 1s, objective: 99%}`, "no threshold"},
		{`{name: a, scenario: checkout, step: nope, sli: availability, objective: 99%}`, "no op step"},
		{`{name: a, scenario: nope, sli: availability, objective: 99%}`, "no scenario"},
		{`{name: a, scenario: checkout, sli: availability, objective: 99%, window: "1s.."}`, "window needs a step"},
		{`{name: "a b", scenario: checkout, sli: availability, objective: 99%}`, "letters, digits"},
		{`{name: a, scenario: checkout, sli: speed, objective: 99%}`, "availability or latency"},
		{`{name: a, scenario: checkout, sli: availability, objective: 99%, extra: 1}`, "extra"},
	} {
		_, diags := compileSrc(t, sloBase+"slos:\n  - "+tc.slo+"\n")
		var msgs []string
		for _, d := range diags {
			msgs = append(msgs, d.Error())
		}
		if !strings.Contains(strings.Join(msgs, "\n"), tc.want) {
			t.Errorf("%s: diagnostics %v, want %q", tc.slo, msgs, tc.want)
		}
	}
	_, diags := compileSrc(t, sloBase+"slos:\n  - {name: a, scenario: checkout, sli: availability, objective: 99%}\n  - {name: a, scenario: checkout, sli: availability, objective: 98%}\n")
	if len(diags) == 0 || !strings.Contains(diags[0].Error(), "twice") {
		t.Fatalf("duplicate name: %v", diags)
	}
}
