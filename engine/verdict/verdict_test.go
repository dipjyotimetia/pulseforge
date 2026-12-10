package verdict

import (
	"bytes"
	"strings"
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
)

func TestDefaultGatesUseScheduledDenominator(t *testing.T) {
	h := iev.NewLatencyHistogram()
	if err := h.RecordValue(1_000_000); err != nil {
		t.Fatal(err)
	}
	pass := Evaluate(Input{
		Counters:   map[string]uint64{"scheduled": 1000, "missed": 1, "in_flight_ceiling_hit": 0},
		Histograms: map[string]*hdr.Histogram{"scheduler_lag_nano": h},
		Gates:      DefaultGates(),
	})
	if pass.ExitCode != 0 {
		t.Fatalf("exit %d %+v", pass.ExitCode, pass.Validity)
	}
	fail := Evaluate(Input{
		Counters: map[string]uint64{"scheduled": 1000, "missed": 2, "in_flight_ceiling_hit": 1},
		Gates:    DefaultGates(),
	})
	if fail.ExitCode != 2 || !fail.Invalid {
		t.Fatalf("exit %d", fail.ExitCode)
	}
}

func TestExitCodesAndReports(t *testing.T) {
	const key = "browse.fetch.latency_nano"
	h := iev.NewLatencyHistogram()
	for i := 0; i < 20; i++ {
		if err := h.RecordValue(5_000_000); err != nil {
			t.Fatal(err)
		}
	}
	p99 := float64(iev.Percentile(h, 99))
	plan := &planv0.Plan{
		Metrics: []*planv0.MetricDef{{
			Scenario: "browse", Step: "fetch", Measure: "latency_nano",
		}},
		Thresholds: []*planv0.Threshold{
			{MetricId: 0, Statistic: "count", Comparison: ">=", Limit: 10},
			{MetricId: 0, Statistic: "p99", Comparison: "<=", Limit: p99},
		},
	}
	hists := map[string]*hdr.Histogram{key: h}

	pass := Evaluate(Input{
		Plan:       plan,
		Counters:   map[string]uint64{key: 10},
		Histograms: hists,
		Gates:      map[string]Gate{"missed_arrival": {Comparison: "lte", Limit: 0}},
	})
	if pass.ExitCode != 0 || pass.Invalid || pass.ObjectiveFail {
		t.Fatalf("pass: exit %d invalid %v objective %v", pass.ExitCode, pass.Invalid, pass.ObjectiveFail)
	}
	if pass.Objectives[0].Comparison != "gte" || pass.Objectives[1].Comparison != "lte" {
		t.Fatalf("comparison not normalised: %q %q", pass.Objectives[0].Comparison, pass.Objectives[1].Comparison)
	}
	if !pass.Objectives[0].Passed || !pass.Objectives[1].Passed {
		t.Fatal("expected both objectives to pass")
	}
	if pass.Objectives[1].Observed != p99 {
		t.Fatalf("p99 observed %v != %v", pass.Objectives[1].Observed, p99)
	}

	obj := Evaluate(Input{
		Plan:     plan,
		Counters: map[string]uint64{key: 1},
		Gates:    map[string]Gate{"missed_arrival": {Comparison: "<=", Limit: 0}},
	})
	if obj.ExitCode != 1 || !obj.ObjectiveFail || obj.Invalid {
		t.Fatalf("objective: exit %d invalid %v objective %v", obj.ExitCode, obj.Invalid, obj.ObjectiveFail)
	}
	if obj.Validity[0].Comparison != "lte" {
		t.Fatalf("validity comparison %q", obj.Validity[0].Comparison)
	}

	inv := Evaluate(Input{
		Plan:     plan,
		Counters: map[string]uint64{key: 1, "missed_arrival": 4},
		Gates:    map[string]Gate{"missed_arrival": {Comparison: "lte", Limit: 0}},
	})
	if inv.ExitCode != 2 || !inv.Invalid || !inv.ObjectiveFail {
		t.Fatalf("invalid should win: exit %d invalid %v objective %v", inv.ExitCode, inv.Invalid, inv.ObjectiveFail)
	}

	bad := Evaluate(Input{
		Plan: &planv0.Plan{
			Metrics:    plan.Metrics,
			Thresholds: []*planv0.Threshold{{MetricId: 0, Statistic: "mean", Comparison: "lte", Limit: 1}},
		},
		Counters: map[string]uint64{key: 1},
	})
	if bad.ExitCode != 3 || bad.Invalid || bad.ObjectiveFail {
		t.Fatalf("tool error: exit %d invalid %v objective %v", bad.ExitCode, bad.Invalid, bad.ObjectiveFail)
	}

	invHTML := string(HTML(inv))
	objHTML := string(HTML(obj))
	if !strings.Contains(invHTML, "verdict: invalid") {
		t.Fatalf("invalid html missing verdict: %s", invHTML)
	}
	if strings.Contains(invHTML, "objective failure") {
		t.Fatal("invalid html uses the objective-failure string")
	}
	if !strings.Contains(objHTML, "verdict: objective failure") {
		t.Fatalf("objective html missing verdict: %s", objHTML)
	}
	if strings.Contains(objHTML, "verdict: invalid") {
		t.Fatal("objective html uses the invalid verdict")
	}
	if !strings.Contains(invHTML, "<!DOCTYPE html>") || !strings.Contains(objHTML, "<style>") {
		t.Fatal("html is not a self-contained document")
	}

	for _, rep := range []Report{pass, obj, inv, bad} {
		a, err := rep.SummaryJSON()
		if err != nil {
			t.Fatal(err)
		}
		b, err := rep.SummaryJSON()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(a, b) {
			t.Fatal("summary is not byte-stable")
		}
		if !bytes.Contains(a, []byte(`"schema_version":"evidence/v0"`)) {
			t.Fatalf("schema: %s", a)
		}
	}
	objJSON, err := obj.SummaryJSON()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(objJSON, []byte(`"exit_code":1`)) || !bytes.Contains(objJSON, []byte(`"objective_fail":true`)) || !bytes.Contains(objJSON, []byte(`"invalid":false`)) {
		t.Fatalf("objective json: %s", objJSON)
	}
	invJSON, err := inv.SummaryJSON()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(invJSON, []byte(`"exit_code":2`)) || !bytes.Contains(invJSON, []byte(`"invalid":true`)) {
		t.Fatalf("invalid json: %s", invJSON)
	}

	escaped := Evaluate(Input{Gates: map[string]Gate{"a<b": {Comparison: "lte", Limit: 0}}})
	js, err := escaped.SummaryJSON()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(js, []byte("a<b")) || bytes.Contains(js, []byte(`\u003c`)) {
		t.Fatalf("html escaped: %s", js)
	}
}
