package provisioner

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

const pinned = "ghcr.io/example/typhon@sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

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
	ctrl := findDoc(t, docs, "Job", "typhon-xabc-controller").Spec.Template.Spec.Containers[0]
	if !hasArgs(ctrl.Args, "--execution-id", "xabc") || !hasArgs(ctrl.Args, "--image", pinned) {
		t.Fatalf("controller args %v", ctrl.Args)
	}
	worker := findDoc(t, docs, "Job", "typhon-xabc-worker").Spec.Template.Spec.Containers[0]
	if !hasArgs(worker.Args, "--execution-id", "xabc") {
		t.Fatalf("worker args %v", worker.Args)
	}
	findDoc(t, docs, "PersistentVolumeClaim", "typhon-xabc-evidence")
	if strings.Contains(m.Cleanup, "persistentvolumeclaim") || !strings.Contains(m.Cleanup, "typhon/run-id=xabc") {
		t.Fatalf("compute cleanup %q must spare the evidence claim and select only this execution", m.Cleanup)
	}
	if !strings.Contains(m.Purge, "persistentvolumeclaim") || !strings.Contains(m.Purge, "typhon-xabc-evidence") {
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
		"unpinned image": func(in *RenderInput) { in.Image = "ghcr.io/example/typhon:1" },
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

// Issue #31 slice 2: a strict worker Job never retries a pod, not even one
// lost to a node drain. The controller refuses a started slot to a newcomer
// and stops the run on a worker loss, so a retried pod would only be
// refused. The legacy Job keeps its retries and the disruption exception.
func TestRenderStrictWorkersNeverRetry(t *testing.T) {
	strict := findDoc(t, renderDocs(t, strictInput("xabc")), "Job", "typhon-xabc-worker").Spec
	if strict.BackoffLimit == nil || *strict.BackoffLimit != 0 || strict.PodFailurePolicy != nil {
		t.Fatalf("strict worker Job backoffLimit %v, podFailurePolicy %+v; want 0 and none", strict.BackoffLimit, strict.PodFailurePolicy)
	}
	legacyIn := strictInput("")
	legacyIn.Image = "typhon:dev"
	legacyIn.EvidenceSize = ""
	legacy := findDoc(t, renderDocs(t, legacyIn), "Job", "typhon-demo-worker").Spec
	if legacy.BackoffLimit == nil || *legacy.BackoffLimit != 2 || legacy.PodFailurePolicy == nil {
		t.Fatalf("legacy worker Job backoffLimit %v, podFailurePolicy %+v; want 2 and the disruption rule", legacy.BackoffLimit, legacy.PodFailurePolicy)
	}
}

// A plan that starts a sidecar ships adapters.lock with it, so workers can
// check the binary's pin.
func TestSupportFilesShipAdapterLock(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "plan.yaml")
	lock := filepath.Join(dir, "adapters.lock")
	for _, f := range []string{base, lock} {
		if err := os.WriteFile(f, []byte("{}"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	plan := &planv0.Plan{Capabilities: []*planv0.Capability{{Adapter: "http"}, {Adapter: "db", Options: map[string]string{"pf.sidecar.command": `["/opt/pf/sql"]`}}}}
	files, err := SupportFiles([]string{base}, nil, plan)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].Name != lock {
		t.Fatalf("support files %v, want the lock", files)
	}
	if files, _ := SupportFiles([]string{base}, nil, &planv0.Plan{}); len(files) != 0 {
		t.Fatalf("a plan without sidecars shipped %v", files)
	}
}

func TestJobDeadlineSaturates(t *testing.T) {
	if got := jobDeadlineSeconds(time.Minute, 30*time.Second); got != 90 {
		t.Fatalf("deadline %d, want 90", got)
	}
	if got := jobDeadlineSeconds(time.Duration(1<<62), time.Duration(1<<62), time.Minute); got <= 0 {
		t.Fatalf("deadline %d wrapped negative", got)
	}
}

// --resume: the controller runs with --resume and its Job may start a new
// pod after a crash, but never retries a verdict exit code.
func TestRenderStrictControllerResume(t *testing.T) {
	in := strictInput("xres")
	in.ControllerResume = true
	docs := renderDocs(t, in)
	job := findDoc(t, docs, "Job", "typhon-xres-controller")
	if !slices.Contains(job.Spec.Template.Spec.Containers[0].Args, "--resume") || *job.Spec.BackoffLimit != 3 || job.Spec.PodFailurePolicy == nil {
		t.Fatalf("controller job %+v", job.Spec)
	}
	rules := job.Spec.PodFailurePolicy.Rules
	if len(rules) != 2 || rules[1].OnExitCodes == nil || rules[1].Action != "FailJob" {
		t.Fatalf("failure rules %+v", rules)
	}
	plain := strictInput("xres")
	plain.ExecutionID = ""
	plain.ControllerResume = true
	if _, err := RenderManifest(plain); err == nil {
		t.Fatal("resume without a strict execution rendered")
	}
}
