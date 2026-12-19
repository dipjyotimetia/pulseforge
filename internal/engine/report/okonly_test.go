package report

import (
	"bytes"
	"strings"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
)

// A step with errors also shows its successful requests' percentiles,
// from the ok: series, next to the all-requests ones; a step where none
// succeeded says so.
func TestTextShowsSucceededOnlyLatency(t *testing.T) {
	const key = "s.get.latency_nano"
	ms := int64(time.Millisecond)
	ev := &Evidence{
		RunID:    "r",
		Counters: map[string]uint64{"ops.total": 4, "ops.failed": 2, key + ".total": 4, key + ".errors": 2},
		Histograms: map[string]*hdr.Histogram{
			key:                   hist(ms, ms, 100*ms, 100*ms),
			record.OKPrefix + key: hist(100*ms, 100*ms),
		},
	}
	var buf bytes.Buffer
	if err := WriteText(ev, &buf, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	var line string
	for l := range strings.SplitSeq(buf.String(), "\n") {
		if strings.Contains(l, "succeeded only") {
			line = l
		}
	}
	if !strings.Contains(line, "100 ms") {
		t.Fatalf("no succeeded-only row with the successes' 100 ms:\n%s", buf.String())
	}

	ev.Counters[key+".errors"] = 4
	delete(ev.Histograms, record.OKPrefix+key)
	buf.Reset()
	if err := WriteText(ev, &buf, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "succeeded only: none") {
		t.Fatalf("all failed: no 'succeeded only: none' row:\n%s", buf.String())
	}
}

// Rates are over the send window when the evidence records one, not over
// the collection window that includes the graceful drain.
func TestTextRatesOverSendWindow(t *testing.T) {
	start := time.Unix(1000, 0)
	ev := &Evidence{
		RunID: "r", Start: start, End: start.Add(10 * time.Second),
		SendWindow: 8 * time.Second, Drain: 2 * time.Second,
		Counters:   map[string]uint64{"ops.total": 80},
		Histograms: map[string]*hdr.Histogram{},
	}
	var buf bytes.Buffer
	if err := WriteText(ev, &buf, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "10/s mean") || !strings.Contains(out, "drain") {
		t.Fatalf("want 80 requests over the 8 s send window (10/s) and the drain shown:\n%s", out)
	}
}

// A step of the plan that never ran (every journey failed before it) is
// still listed, with no requests, in the summary and the HTML report, and
// counts among the scenario's steps.
func TestStepThatNeverRanIsListed(t *testing.T) {
	ms := int64(time.Millisecond)
	ev := &Evidence{
		RunID: "r",
		Plan: &planv0.Plan{Metrics: []*planv0.MetricDef{
			{Scenario: "shop", Step: "login", Measure: "latency_nano"},
			{Scenario: "shop", Step: "missing", Measure: "latency_nano"},
			{Scenario: "shop", Step: "after", Measure: "latency_nano"},
		}},
		Counters: map[string]uint64{"ops.total": 2, "ops.failed": 1, "shop.login.latency_nano.total": 1, "shop.missing.latency_nano.total": 1, "shop.missing.latency_nano.errors": 1},
		Histograms: map[string]*hdr.Histogram{
			"shop.login.latency_nano":   hist(ms),
			"shop.missing.latency_nano": hist(ms),
		},
	}
	var buf bytes.Buffer
	if err := WriteText(ev, &buf, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "shop / after · no requests") {
		t.Fatalf("the step that never ran is missing:\n%s", buf.String())
	}
	if got := scenarioStats(ev, stepStats(ev, stepKeys(ev))); len(got) != 1 || got[0].Steps != 3 {
		t.Fatalf("scenario steps %+v, want 3", got)
	}
}
