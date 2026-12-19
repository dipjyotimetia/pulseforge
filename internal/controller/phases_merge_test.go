package controller

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/engine/report"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	runsummary "github.com/dipjyotimetia/typhon/internal/engine/summary"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// Two workers' real run bundles merge into fleet evidence whose phase
// histograms (phase_nano:*) hold every worker's samples and whose
// per-scenario byte counters (bytes.<scenario>.*) are the workers' sums;
// the merged directory reads back through the summary and report loaders.
func TestFleetMergesPhasesAndScenarioBytes(t *testing.T) {
	if testing.Short() {
		t.Skip("runs two engine runs")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = w.Write([]byte(strings.Repeat("x", 64)))
	}))
	defer srv.Close()
	dir := t.TempDir()
	src := "name: fleetphases\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: browse\n    workload: constant:20/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n" +
		"metrics:\n  - {scenario: browse, step: get, measure: latency_nano}\n"
	planPath := filepath.Join(dir, "plan.yaml")
	if err := os.WriteFile(planPath, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{planPath}, compiler.Options{})
	if err != nil {
		t.Fatalf("compile: %v %v", err, diags)
	}

	m := New(Options{Secret: testSecret, Dir: filepath.Join(dir, "ctl"), ExpectedWorkers: 2})
	op := operator()
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	runID := plan.GetHeader().GetName()
	sum, _ := canonical.Digest(plan)
	if err := m.Start(op, runID); err != nil {
		t.Fatal(err)
	}

	workers := map[string]map[string]uint64{}    // worker -> counters
	workerHists := map[string]map[string]int64{} // worker -> series -> count
	for i, sub := range []string{"w0", "w1"} {
		tok := IssueToken(testSecret, RoleWorker, sub)
		resp, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{
			RunId: runID, WorkerInstanceId: sub, PlanContentDigest: sum[:],
		})
		if err != nil {
			t.Fatal(err)
		}
		res, err := run.Execute(context.Background(), run.Config{
			Plan: plan, OutDir: filepath.Join(dir, sub), RunID: runID,
			ShardID: uint32(i), ShardCount: 2, Gates: map[string]verdict.Gate{},
		})
		if err != nil {
			t.Fatal(err)
		}
		workers[sub] = res.Counters
		// The worker's every series, per-step phases included, as it
		// uploads them: from its bundle (Summary.Histograms leaves the
		// per-step phases out).
		wev, err := report.Load(res.BundleDir)
		if err != nil {
			t.Fatal(err)
		}
		workerHists[sub] = map[string]int64{}
		for k, h := range wev.Histograms {
			workerHists[sub][k] = h.TotalCount()
		}
		for k, h := range wev.Phases {
			workerHists[sub][k] = h.TotalCount()
		}
		body, err := zipDir(res.BundleDir)
		if err != nil {
			t.Fatal(err)
		}
		up, err := m.UploadEvidence(incomingAuth(tok), &workerv0.UploadEvidenceRequest{
			RunId: runID, WorkerId: sub, FencingToken: resp.GetFencingToken(),
			Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: body},
		})
		if err != nil || !up.GetAccepted() {
			t.Fatalf("upload %s %+v %v", sub, up, err)
		}
	}
	if err := m.Finish(op, runID); err != nil {
		t.Fatal(err)
	}
	merged := m.MergedDir()

	// Per-scenario bytes are the workers' sums, and add up to the run-wide
	// counters.
	raw, err := os.ReadFile(filepath.Join(merged, "counters.json"))
	if err != nil {
		t.Fatal(err)
	}
	var counters map[string]uint64
	if err := json.Unmarshal(raw, &counters); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"bytes.sent", "bytes.received", "bytes.browse.sent", "bytes.browse.received"} {
		want := workers["w0"][k] + workers["w1"][k]
		if want == 0 || counters[k] != want {
			t.Errorf("merged %s = %d, want %d (> 0)", k, counters[k], want)
		}
	}
	if counters["bytes.browse.sent"] != counters["bytes.sent"] || counters["bytes.browse.received"] != counters["bytes.received"] {
		t.Errorf("one scenario's bytes differ from the run's: %v", counters)
	}

	// Every phase series of either worker is merged, sample for sample.
	phaseSeries := map[string]bool{}
	for _, hs := range workerHists {
		for k := range hs {
			if strings.HasPrefix(k, "phase_nano:") {
				phaseSeries[k] = true
			}
		}
	}
	if len(phaseSeries) == 0 {
		t.Fatal("the HTTP adapter reported no phases")
	}
	var sawStep bool
	for k := range phaseSeries {
		sawStep = sawStep || strings.HasSuffix(k, ":browse.get")
		b, err := os.ReadFile(filepath.Join(merged, "histograms", k+".pb"))
		if err != nil {
			t.Fatalf("merged %s: %v", k, err)
		}
		var msg evidencev0.Histogram
		if err := proto.Unmarshal(b, &msg); err != nil {
			t.Fatal(err)
		}
		h, err := iev.Decompress(msg.GetHdrCompressed())
		if err != nil {
			t.Fatal(err)
		}
		if want := workerHists["w0"][k] + workerHists["w1"][k]; h.TotalCount() != want {
			t.Errorf("merged %s count %d, want %d", k, h.TotalCount(), want)
		}
	}
	if !sawStep {
		t.Errorf("no per-step phase series in %v", phaseSeries)
	}

	// The merged directory reads back through the summary and the report.
	s, err := runsummary.Read(filepath.Join(merged, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	for k := range phaseSeries {
		if _, ok := s.Metrics[k]; !ok {
			t.Errorf("merged summary lacks %s", k)
		}
	}
	ev, err := report.Load(merged)
	if err != nil {
		t.Fatalf("report load: %v", err)
	}
	if err := report.WriteText(ev, io.Discard, report.TextOptions{}); err != nil {
		t.Fatalf("report text: %v", err)
	}
}
