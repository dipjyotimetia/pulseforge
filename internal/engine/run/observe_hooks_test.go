package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/export"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
)

// A run exports journey durations, soft checks by name and result, and the
// run's identity and start time.
func TestRunExportsJourneysChecksAndRunInfo(t *testing.T) {
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1)%2 == 0 {
			_, _ = w.Write([]byte(`{"state":"bad"}`))
			return
		}
		_, _ = w.Write([]byte(`{"state":"ok"}`))
	}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: hooks\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:10/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/x\n        timeout: 1s\n"+
		"        captures: [{type: json_pointer, rule: /state, slot: 0}]\n"+
		"        checks:\n          - {name: state ok, expr: 'slot0 == \"ok\"'}\n"+
		"      - end: true\n"+
		"metrics:\n  - {scenario: s, step: get, measure: latency_nano}\n")
	var status strings.Builder
	before := time.Now()
	sum, err := Execute(context.Background(), Config{
		Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), RunID: "hooks-run",
		Gates: map[string]verdict.Gate{}, MetricsListen: "127.0.0.1:0",
		Status:  &lockedWriter{w: &status},
		Observe: Observe{MetricsLinger: time.Hour, Version: "v9.9.9"},
	})
	if err != nil {
		t.Fatal(err)
	}
	addr := regexp.MustCompile(`metrics: http://(\S+)/metrics`).FindStringSubmatch(status.String())
	if addr == nil {
		t.Fatalf("no metrics address in %q", status.String())
	}
	fams := scrape(t, addr[1])

	tests := []struct {
		name  string
		match map[string]string
		want  float64
	}{
		{"checks passed", map[string]string{"scenario": "s", "check": "state ok", "result": export.CheckPass}, -1},
		{"checks failed", map[string]string{"scenario": "s", "check": "state ok", "result": export.CheckFail}, -1},
		{"all checks", map[string]string{"check": "state ok"}, float64(sum.Completed + sum.Failed)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := sumCounter(fams[export.NameChecks], tt.match)
			if tt.want < 0 && got == 0 {
				t.Fatalf("no %v checks", tt.match)
			}
			if tt.want >= 0 && got != tt.want {
				t.Fatalf("%v checks %g, want %g", tt.match, got, tt.want)
			}
		})
	}

	var count uint64
	for _, m := range fams[export.NameJourneyDur].GetMetric() {
		count += m.GetHistogram().GetSampleCount()
		if m.GetHistogram().GetSampleSum() <= 0 {
			t.Errorf("journey duration sum %g", m.GetHistogram().GetSampleSum())
		}
	}
	if count == 0 || count != sum.Completed+sum.Failed {
		t.Fatalf("journey duration count %d, completed+failed %d", count, sum.Completed+sum.Failed)
	}

	info := fams[export.NameRunInfo].GetMetric()
	if len(info) != 1 {
		t.Fatalf("run info %v", info)
	}
	got := map[string]string{}
	for _, l := range info[0].GetLabel() {
		got[l.GetName()] = l.GetValue()
	}
	if got["plan"] != "hooks" || got["version"] != "v9.9.9" || got["run"] != "hooks-run" {
		t.Fatalf("run info labels %v", got)
	}
	start := fams[export.NameRunStart].GetMetric()[0].GetGauge().GetValue()
	if s := time.Unix(0, int64(start*1e9)); s.Before(before.Add(-time.Second)) || s.After(time.Now()) {
		t.Fatalf("run start %v, test began %v", s, before)
	}
}

// Check names are declared per scenario from the plan's soft check steps.
func TestScenarioChecksFromPlan(t *testing.T) {
	tests := []struct {
		name string
		yaml string
		want [][]string
	}{
		{
			name: "two scenarios",
			yaml: "name: c\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
				"  - name: a\n    workload: constant:1/s\n    steps:\n" +
				"      - name: get\n        op: http\n        kind: get\n        url: http://127.0.0.1:1/x\n" +
				"        checks:\n          - {name: one, expr: 'true'}\n          - {name: two, expr: 'true'}\n" +
				"      - end: true\n" +
				"  - name: b\n    workload: constant:1/s\n    steps:\n" +
				"      - name: get\n        op: http\n        kind: get\n        url: http://127.0.0.1:1/y\n" +
				"        checks:\n          - {name: three, expr: 'true'}\n" +
				"      - end: true\n",
			want: [][]string{{"one", "two"}, {"three"}},
		},
		{
			name: "no checks",
			yaml: "name: c\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
				"  - name: a\n    workload: constant:1/s\n    steps:\n" +
				"      - name: get\n        op: http\n        kind: get\n        url: http://127.0.0.1:1/x\n" +
				"      - end: true\n",
			want: [][]string{nil},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := scenarioChecks(compileYAML(t, tt.yaml))
			if len(got) != len(tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
			for i := range got {
				if strings.Join(got[i], ",") != strings.Join(tt.want[i], ",") {
					t.Fatalf("scenario %d: got %v, want %v", i, got[i], tt.want[i])
				}
			}
		})
	}
}
