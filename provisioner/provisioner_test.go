package provisioner

import (
	"bytes"
	"errors"
	"io"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/goccy/go-yaml"
)

func TestCalibrateCeilings(t *testing.T) {
	plan := &planv0.Plan{
		Scenarios: []*planv0.Scenario{
			{InFlightCeiling: 2},
			{InFlightCeiling: 4},
		},
	}
	got, err := Calibrate(plan, 3)
	if err != nil {
		t.Fatal(err)
	}
	if got.CPUMillis != 550 || got.MemoryMi != 192 || got.Replicas != 3 {
		t.Fatalf("resources %+v", got)
	}
	zero, err := Calibrate(plan, 0)
	if err != nil {
		t.Fatal(err)
	}
	if zero.Replicas != 1 {
		t.Fatalf("replicas %d", zero.Replicas)
	}
	if _, err := Calibrate(nil, 1); err == nil {
		t.Fatal("expected nil plan error")
	}
}

func TestCalibrateClamp(t *testing.T) {
	empty, err := Calibrate(&planv0.Plan{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if empty.CPUMillis != 250 || empty.MemoryMi != 128 {
		t.Fatalf("floor %+v", empty)
	}
	hot := &planv0.Plan{Scenarios: []*planv0.Scenario{{InFlightCeiling: 1000}}}
	for i := 0; i < 99; i++ {
		hot.Scenarios = append(hot.Scenarios, &planv0.Scenario{})
	}
	capped, err := Calibrate(hot, 1)
	if err != nil {
		t.Fatal(err)
	}
	if capped.CPUMillis != 4000 || capped.MemoryMi != 2048 {
		t.Fatalf("cap %+v", capped)
	}
}

func TestRender(t *testing.T) {
	plan := &planv0.Plan{
		Scenarios: []*planv0.Scenario{
			{InFlightCeiling: 2},
			{InFlightCeiling: 4},
		},
	}
	if _, err := Render(RenderInput{Plan: plan, Workers: 2, RunID: "run-1"}); err == nil {
		t.Fatal("expected empty image error")
	}
	out, err := Render(RenderInput{
		Image:   "ghcr.io/example/pulseforge:1",
		RunID:   "run-1",
		Workers: 2,
		Plan:    plan,
	})
	if err != nil {
		t.Fatal(err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(out))
	var docs []deployment
	for {
		var doc deployment
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode: %v\n%s", err, out)
		}
		docs = append(docs, doc)
	}
	if len(docs) != 3 {
		t.Fatalf("docs %d\n%s", len(docs), out)
	}
	seen := map[labels]bool{}
	for _, doc := range docs {
		if seen[doc.Spec.Selector.MatchLabels] {
			t.Fatalf("overlapping selector %+v", doc.Spec.Selector.MatchLabels)
		}
		seen[doc.Spec.Selector.MatchLabels] = true
	}
	wantCmd := []string{"controller", "worker", "correlator"}
	wantName := []string{"pulseforge-controller", "pulseforge-worker", "pulseforge-correlator"}
	wantRep := []int{1, 2, 1}
	for i, doc := range docs {
		if doc.APIVersion != "apps/v1" || doc.Kind != "Deployment" {
			t.Fatalf("doc %d kind %s %s", i, doc.APIVersion, doc.Kind)
		}
		if doc.Metadata.Name != wantName[i] || doc.Metadata.Namespace != "pulseforge" {
			t.Fatalf("meta %+v", doc.Metadata)
		}
		if doc.Metadata.Labels.App != "pulseforge" || doc.Metadata.Labels.RunID != "run-1" {
			t.Fatalf("labels %+v", doc.Metadata.Labels)
		}
		if doc.Spec.Template.Metadata.Labels.RunID != "run-1" {
			t.Fatalf("pod labels %+v", doc.Spec.Template.Metadata.Labels)
		}
		if doc.Spec.Selector.MatchLabels.Component != wantCmd[i] || doc.Spec.Template.Metadata.Labels.Component != wantCmd[i] {
			t.Fatalf("component labels %+v %+v", doc.Spec.Selector.MatchLabels, doc.Spec.Template.Metadata.Labels)
		}
		if doc.Spec.Replicas != wantRep[i] {
			t.Fatalf("replicas %d want %d", doc.Spec.Replicas, wantRep[i])
		}
		if len(doc.Spec.Template.Spec.Containers) != 1 {
			t.Fatalf("containers %+v", doc.Spec.Template.Spec.Containers)
		}
		c := doc.Spec.Template.Spec.Containers[0]
		if c.Image != "ghcr.io/example/pulseforge:1" {
			t.Fatalf("image %s", c.Image)
		}
		if len(c.Command) != 1 || c.Command[0] != wantCmd[i] {
			t.Fatalf("command %v", c.Command)
		}
		if c.Resources.Requests.CPU != "550m" || c.Resources.Requests.Memory != "192Mi" {
			t.Fatalf("requests %+v", c.Resources.Requests)
		}
	}
}
