package provisioner

import (
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

const pinned = "ghcr.io/example/pulseforge@sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func strictInput(id string) RenderInput {
	return RenderInput{
		Image:             pinned,
		RunID:             "demo",
		ExecutionID:       id,
		Workers:           2,
		Plan:              &planv0.Plan{Header: &planv0.Header{Name: "demo", HardEndUnixNano: int64(time.Minute)}, Scenarios: []*planv0.Scenario{{InFlightCeiling: 1}}},
		Scenarios:         []ScenarioFile{{Name: "s.yaml", Content: []byte("name: demo\n")}},
		EvidenceSize:      "1Gi",
		InsecurePlaintext: true,
	}
}

// A strict render names and labels every object by the execution id, so
// two executions of one scenario share a namespace without touching each
// other; it passes the id to the controller and every worker and keeps
// the evidence claim out of the compute cleanup.
func TestRenderStrictExecution(t *testing.T) {
	m, err := RenderManifest(strictInput("xabc"))
	if err != nil {
		t.Fatal(err)
	}
	docs := renderDocs(t, strictInput("xabc"))
	for _, d := range docs {
		if d.Metadata.Labels.RunID != "xabc" || !strings.Contains(d.Metadata.Name, "-xabc-") {
			t.Fatalf("%s %s is not scoped to the execution: labels %+v", d.Kind, d.Metadata.Name, d.Metadata.Labels)
		}
	}
	ctrl := findDoc(t, docs, "Job", "pulseforge-xabc-controller").Spec.Template.Spec.Containers[0]
	if !hasArgs(ctrl.Args, "--execution-id", "xabc") || !hasArgs(ctrl.Args, "--image", pinned) {
		t.Fatalf("controller args %v", ctrl.Args)
	}
	worker := findDoc(t, docs, "Job", "pulseforge-xabc-worker").Spec.Template.Spec.Containers[0]
	if !hasArgs(worker.Args, "--execution-id", "xabc") {
		t.Fatalf("worker args %v", worker.Args)
	}
	findDoc(t, docs, "PersistentVolumeClaim", "pulseforge-xabc-evidence")
	if strings.Contains(m.Cleanup, "persistentvolumeclaim") || !strings.Contains(m.Cleanup, "pulseforge/run-id=xabc") {
		t.Fatalf("compute cleanup %q must spare the evidence claim and select only this execution", m.Cleanup)
	}
	if !strings.Contains(m.Purge, "persistentvolumeclaim") || !strings.Contains(m.Purge, "pulseforge-xabc-evidence") {
		t.Fatalf("purge %q", m.Purge)
	}
	if m.ExecutionID != "xabc" || !strings.Contains(string(m.YAML), "kubectl create -f") || strings.Contains(string(m.YAML), "kubectl apply") {
		t.Fatalf("a strict manifest is submitted create-only:\n%s", m.YAML[:400])
	}
	other := renderDocs(t, strictInput("xdef"))
	for _, d := range other {
		if strings.Contains(d.Metadata.Name, "xabc") {
			t.Fatalf("execution xdef renders %s", d.Metadata.Name)
		}
	}
}

func TestRenderStrictRefuses(t *testing.T) {
	for name, edit := range map[string]func(*RenderInput){
		"unpinned image": func(in *RenderInput) { in.Image = "ghcr.io/example/pulseforge:1" },
		"bad id":         func(in *RenderInput) { in.ExecutionID = "Bad_ID" },
		"shared claim":   func(in *RenderInput) { in.EvidenceClaim = "shared"; in.EvidenceSize = "" },
		"no claim":       func(in *RenderInput) { in.EvidenceSize = "" },
		"correlator":     func(in *RenderInput) { in.Correlator = true },
	} {
		in := strictInput("xabc")
		edit(&in)
		if _, err := RenderManifest(in); err == nil {
			t.Errorf("%s: strict render accepted", name)
		}
	}
}

func hasArgs(args []string, flag, value string) bool {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == flag && args[i+1] == value {
			return true
		}
	}
	return false
}
