package slo

import (
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
)

func TestStatisticRoundTrip(t *testing.T) {
	for _, s := range []Spec{
		{Name: "a", SLI: Availability, Enforced: true},
		{Name: "b.c-d_e", SLI: Latency, Threshold: 300 * time.Millisecond, Enforced: true},
		{Name: "r", SLI: Latency, Threshold: time.Second},
	} {
		got, ok := Parse(s.Statistic())
		if !ok || got != s {
			t.Fatalf("%q parsed to %+v %v, want %+v", s.Statistic(), got, ok, s)
		}
	}
	for _, bad := range []string{"p99", "slo:", "slo:latency:x:a", "slo:latency:0:a", "slo:speed:a", "slo:availability:a b", "slo:latency:5"} {
		if _, ok := Parse(bad); ok {
			t.Fatalf("%q parsed", bad)
		}
	}
}

func hist(vals ...int64) *hdr.Histogram {
	h := iev.NewLatencyHistogram()
	for _, v := range vals {
		_ = h.RecordValue(v)
	}
	return h
}

func TestCountIsConservative(t *testing.T) {
	ms := int64(time.Millisecond)
	src := Source{
		Counters: map[string]uint64{"s.p.latency_nano.total": 10, "s.p.latency_nano.errors": 2,
			"journeys.s.completed": 8, "journeys.s.failed": 2, "journeys.s.interrupted": 5},
		Histograms: map[string]*hdr.Histogram{
			"s.p.latency_nano": hist(1*ms, 2*ms, 3*ms, 4*ms, 5*ms, 6*ms, 7*ms, 400*ms, 500*ms, 600*ms),
			"journey_nano:s":   hist(1*ms, 1*ms, 1*ms, 1*ms, 1*ms, 1*ms, 1*ms, 1*ms, 900*ms, 900*ms),
		},
	}
	avail := Spec{Name: "a", SLI: Availability}
	if g, v := Count(avail, "s.p.latency_nano", src); g != 8 || v != 10 {
		t.Fatalf("step availability %d/%d, want 8/10", g, v)
	}
	// 7 samples under 300ms, but 2 ops failed and may be among them: 5.
	lat := Spec{Name: "l", SLI: Latency, Threshold: 300 * time.Millisecond}
	if g, v := Count(lat, "s.p.latency_nano", src); g != 5 || v != 10 {
		t.Fatalf("step latency %d/%d, want 5/10", g, v)
	}
	// Interrupted journeys are not valid events.
	if g, v := Count(avail, JourneyPrefix+"s", src); g != 8 || v != 10 {
		t.Fatalf("journey availability %d/%d, want 8/10", g, v)
	}
	if g, v := Count(lat, JourneyPrefix+"s", src); g != 6 || v != 10 {
		t.Fatalf("journey latency %d/%d, want 6/10", g, v)
	}
	// A sample in the bucket that straddles the threshold is not counted.
	if n := WithinCount(hist(300*ms), 300*time.Millisecond-1); n != 0 {
		t.Fatalf("straddling sample counted: %d", n)
	}
}

// A run that is healthy, then fails hard for a while, spends its budget at
// a measurable moment and fires the fast-burn alert; a steady 1x burn
// spends exactly the budget and fires nothing.
func TestEvaluateBudgetAndBurn(t *testing.T) {
	start := time.Unix(1000, 0)
	mk := func(bad []uint64) []iev.Interval {
		var out []iev.Interval
		for i, b := range bad {
			out = append(out, iev.Interval{
				Start: start.Add(time.Duration(i) * time.Second), End: start.Add(time.Duration(i+1) * time.Second),
				Counters: map[string]uint64{"s.p.latency_nano.total": 100, "s.p.latency_nano.errors": b},
			})
		}
		return out
	}
	totals := func(ivs []iev.Interval) Source {
		c := map[string]uint64{}
		for _, iv := range ivs {
			for k, v := range iv.Counters {
				c[k] += v
			}
		}
		return Source{Counters: c}
	}
	spec := Spec{Name: "avail", SLI: Availability, Enforced: true}
	rec := []evidencev0.ObjectiveRecord{{MetricKey: "s.p.latency_nano", Statistic: spec.Statistic(), Limit: 0.99}}

	bad := make([]uint64, 120)
	for i := 60; i < 70; i++ {
		bad[i] = 50 // a 10s outage at half errors
	}
	ivs := mk(bad)
	res := Evaluate(rec, totals(ivs), ivs)
	if len(res) != 1 {
		t.Fatalf("results %+v", res)
	}
	r := res[0]
	// 500 bad of 12000 against a 1% budget of 120: 4.17x overspent.
	if r.Met || r.Bad != 500 || r.ErrorBudget != 120 || r.BudgetRemaining > -3 || r.BudgetExhaustedAtS == nil || *r.BudgetExhaustedAtS != 63 {
		t.Fatalf("outage run %+v (exhausted at %v)", r, r.BudgetExhaustedAtS)
	}
	var fast AlertResult
	for _, a := range r.Alerts {
		if a.Name == "fast" {
			fast = a
		}
	}
	if !fast.Fired || fast.LongS != 3 || fast.ShortS != 1 || fast.Peak < 14.4 {
		t.Fatalf("fast alert %+v", fast)
	}

	// A 3s burst at 20x spends half the budget: the SLO is met, and the
	// fast alert fires, as a production page would. Alerts must be able to
	// fire before the budget is gone, or they add nothing to the verdict.
	burst := make([]uint64, 120)
	for i := 30; i < 33; i++ {
		burst[i] = 20
	}
	ivs = mk(burst)
	r = Evaluate(rec, totals(ivs), ivs)[0]
	fired := false
	for _, a := range r.Alerts {
		fired = fired || (a.Name == "fast" && a.Fired)
	}
	if !r.Met || !fired {
		t.Fatalf("burst run met %v, fast fired %v: %+v", r.Met, fired, r.Alerts)
	}

	steady := make([]uint64, 120)
	for i := range steady {
		steady[i] = 1
	}
	ivs = mk(steady)
	r = Evaluate(rec, totals(ivs), ivs)[0]
	if !r.Met || r.BudgetRemaining != 0 || r.BurnRate != 1 {
		t.Fatalf("steady 1x run %+v", r)
	}
	for _, a := range r.Alerts {
		if a.Fired {
			t.Fatalf("a 1x burn fired %+v", a)
		}
	}
	if r.BudgetExhaustedAtS != nil {
		t.Fatalf("a 1x burn exhausted the budget at %v", *r.BudgetExhaustedAtS)
	}
}

// A latency SLO reads the run's exact count of ops that succeeded within
// the threshold. The histogram holds failed ops too: a slow failure was
// once subtracted from the in-threshold count a second time, so 990 fast
// successes and 10 slow timeouts read 98% instead of 99%.
func TestLatencyCountsSlowFailuresOnce(t *testing.T) {
	spec := Spec{Name: "pay", SLI: Latency, Threshold: 300 * time.Millisecond, Enforced: true}
	series := "shop.pay.latency_nano"
	vals := make([]int64, 0, 1000)
	for range 990 {
		vals = append(vals, int64(50*time.Millisecond))
	}
	for range 10 {
		vals = append(vals, int64(30*time.Second))
	}
	src := Source{
		Counters: map[string]uint64{
			series + ".total": 1000, series + ".errors": 10,
			GoodKey(series, spec.Threshold): 990,
		},
		Histograms: map[string]*hdr.Histogram{series: hist(vals...)},
	}
	if good, valid := Count(spec, series, src); good != 990 || valid != 1000 {
		t.Fatalf("good %d valid %d, want 990 of 1000", good, valid)
	}
}

// Failed journeys of a scenario with an SLO are left to its error budget;
// those of a scenario without one still fail the run.
func TestUncoveredFailures(t *testing.T) {
	plan := &planv0.Plan{
		Metrics: []*planv0.MetricDef{{Scenario: "shop", Step: "pay", Measure: "latency_nano"}, {Scenario: "admin", Step: "x", Measure: "latency_nano"}},
		Thresholds: []*planv0.Threshold{
			{MetricId: 0, Statistic: Spec{Name: "pay", SLI: Availability}.Statistic()},
			{MetricId: 1, Statistic: "p99"},
		},
	}
	c := map[string]uint64{"journeys.shop.failed": 3, "journeys.admin.failed": 2}
	if n := UncoveredFailures(plan, c, 5); n != 2 {
		t.Fatalf("uncovered %d, want admin's 2", n)
	}
	plan.Thresholds = plan.Thresholds[1:]
	if n := UncoveredFailures(plan, c, 5); n != 5 {
		t.Fatalf("no SLOs: uncovered %d, want all 5", n)
	}
}
