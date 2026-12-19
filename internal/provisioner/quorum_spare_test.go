package provisioner

import (
	"strconv"
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

// --min-workers reaches the controller and sizes the worker pods for the
// quorum; --spare-workers adds pods, all with worker --spare. Neither is
// allowed for a strict execution.
func TestRenderQuorumAndSpares(t *testing.T) {
	plan := &planv0.Plan{Header: &planv0.Header{HardEndUnixNano: int64(time.Minute)}, Scenarios: []*planv0.Scenario{{InFlightCeiling: 400, WorkloadModel: "constant:2000/s"}}}
	files := []ScenarioFile{{Name: "s.yaml", Content: []byte("name: run-1\n")}}
	in := RenderInput{Image: "img", RunID: "run-1", Workers: 4, Plan: plan, Scenarios: files, InsecurePlaintext: true}
	base := findDoc(t, renderDocs(t, in), "Job", "typhon-run-1-worker")
	in.MinWorkers, in.SpareWorkers = 2, 1
	docs := renderDocs(t, in)
	c := findDoc(t, docs, "Job", "typhon-run-1-controller")
	w := findDoc(t, docs, "Job", "typhon-run-1-worker")
	ctrl := strings.Join(c.Spec.Template.Spec.Containers[0].Args, " ")
	worker := strings.Join(w.Spec.Template.Spec.Containers[0].Args, " ")
	if !strings.Contains(ctrl, "--workers 4") || !strings.Contains(ctrl, "--min-workers 2") || !strings.HasSuffix(ctrl, "s.yaml") {
		t.Fatalf("controller args %s", ctrl)
	}
	if !strings.Contains(worker, "--spare") || !strings.HasSuffix(worker, "s.yaml") {
		t.Fatalf("worker args %s", worker)
	}
	if *w.Spec.Parallelism != 5 || *w.Spec.Completions != 5 {
		t.Fatalf("worker job parallelism %d completions %d, want 5 (4 slots + 1 spare)", *w.Spec.Parallelism, *w.Spec.Completions)
	}
	if strings.Contains(strings.Join(base.Spec.Template.Spec.Containers[0].Args, " "), "--spare") {
		t.Fatal("--spare without spare workers")
	}
	q, err := Calibrate(plan, 2)
	if err != nil {
		t.Fatal(err)
	}
	full, _ := Calibrate(plan, 4)
	if q.CPUMillis <= full.CPUMillis {
		t.Fatalf("quorum sizing %d not above the 4-way %d", q.CPUMillis, full.CPUMillis)
	}
	res := w.Spec.Template.Spec.Containers[0].Resources
	if got := res.Requests.CPU; got != strconv.Itoa(q.CPUMillis)+"m" {
		t.Fatalf("worker cpu request %q, want the 2-way size %dm", got, q.CPUMillis)
	}
	for _, bad := range []RenderInput{
		{Image: "img", RunID: "run-1", Workers: 2, MinWorkers: 3, Plan: plan, Scenarios: files, InsecurePlaintext: true},
		{Image: "img", RunID: "run-1", Workers: 2, SpareWorkers: -1, Plan: plan, Scenarios: files, InsecurePlaintext: true},
		{Image: "img", RunID: "run-1", Workers: 2, SpareWorkers: 1, ExecutionID: "exec-1", Plan: plan, Scenarios: files, InsecurePlaintext: true},
		{Image: "img", RunID: "run-1", Workers: 2, MinWorkers: 1, ExecutionID: "exec-1", Plan: plan, Scenarios: files, InsecurePlaintext: true},
	} {
		if _, err := Render(bad); err == nil || (bad.ExecutionID != "" && !strings.Contains(err.Error(), "strict")) {
			t.Fatalf("rendered %+v", bad)
		}
	}
}
