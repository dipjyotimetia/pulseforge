// Package provisioner estimates replica resources from a plan and renders
// Kubernetes Deployments for one distributed run. It does not talk to a cluster.
package provisioner

import (
	"bytes"
	"errors"
	"fmt"
	"strings"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/goccy/go-yaml"
)

// Resources is the per-replica request and the worker replica count.
type Resources struct {
	CPUMillis int
	MemoryMi  int
	Replicas  int
}

// RenderInput is one manifest render.
type RenderInput struct {
	Image     string
	Namespace string
	RunID     string
	Workers   int
	Plan      *planv0.Plan
}

// Calibrate estimates CPU, memory, and worker replicas from the plan.
// A nil plan returns an error. workers below 1 is one replica.
func Calibrate(plan *planv0.Plan, workers int) (Resources, error) {
	if plan == nil {
		return Resources{}, errors.New("provisioner: nil plan")
	}
	var sum int64
	for _, sc := range plan.GetScenarios() {
		if sc == nil {
			continue
		}
		sum += int64(sc.GetInFlightCeiling())
	}
	cpu := int64(250) + 50*sum
	mem := int64(128) + 32*int64(len(plan.GetScenarios()))
	replicas := workers
	if replicas < 1 {
		replicas = 1
	}
	return Resources{
		CPUMillis: clamp(cpu, 250, 4000),
		MemoryMi:  clamp(mem, 128, 2048),
		Replicas:  replicas,
	}, nil
}

func clamp(v, lo, hi int64) int {
	if v < lo {
		v = lo
	}
	if v > hi {
		v = hi
	}
	return int(v)
}

// Render writes three apps/v1 Deployments: controller, worker, correlator.
// Image is required. An empty namespace is pulseforge.
func Render(in RenderInput) ([]byte, error) {
	if strings.TrimSpace(in.Image) == "" {
		return nil, errors.New("provisioner: image is required")
	}
	res, err := Calibrate(in.Plan, in.Workers)
	if err != nil {
		return nil, err
	}
	ns, err := dnsLabel(in.Namespace, "pulseforge")
	if err != nil {
		return nil, err
	}
	runID, err := dnsLabel(in.RunID, "run")
	if err != nil {
		return nil, err
	}
	cpu := fmt.Sprintf("%dm", res.CPUMillis)
	mem := fmt.Sprintf("%dMi", res.MemoryMi)
	docs := []deployment{
		makeDeploy("pulseforge-controller", "controller", 1, ns, runID, in.Image, cpu, mem),
		makeDeploy("pulseforge-worker", "worker", res.Replicas, ns, runID, in.Image, cpu, mem),
		makeDeploy("pulseforge-correlator", "correlator", 1, ns, runID, in.Image, cpu, mem),
	}
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	for _, doc := range docs {
		if err := enc.Encode(doc); err != nil {
			return nil, err
		}
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

type deployment struct {
	APIVersion string     `yaml:"apiVersion"`
	Kind       string     `yaml:"kind"`
	Metadata   objectMeta `yaml:"metadata"`
	Spec       deploySpec `yaml:"spec"`
}

type objectMeta struct {
	Name      string `yaml:"name"`
	Namespace string `yaml:"namespace"`
	Labels    labels `yaml:"labels"`
}

type labels struct {
	App       string `yaml:"app.kubernetes.io/name"`
	Component string `yaml:"app.kubernetes.io/component"`
	RunID     string `yaml:"pulseforge/run-id"`
}

type deploySpec struct {
	Replicas int         `yaml:"replicas"`
	Selector selector    `yaml:"selector"`
	Template podTemplate `yaml:"template"`
}

type selector struct {
	MatchLabels labels `yaml:"matchLabels"`
}

type podTemplate struct {
	Metadata podMeta `yaml:"metadata"`
	Spec     podSpec `yaml:"spec"`
}

type podMeta struct {
	Namespace string `yaml:"namespace,omitempty"`
	Labels    labels `yaml:"labels"`
}

type podSpec struct {
	Containers []container `yaml:"containers"`
}

type container struct {
	Name      string       `yaml:"name"`
	Image     string       `yaml:"image"`
	Command   []string     `yaml:"command"`
	Resources resourceReqs `yaml:"resources"`
}

type resourceReqs struct {
	Requests requests `yaml:"requests"`
}

type requests struct {
	CPU    string `yaml:"cpu"`
	Memory string `yaml:"memory"`
}

func dnsLabel(raw, fallback string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		s = fallback
	}
	var b strings.Builder
	prevDash := false
	for _, r := range s {
		ok := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')
		if ok {
			b.WriteRune(r)
			prevDash = false
			continue
		}
		if !prevDash {
			b.WriteByte('-')
			prevDash = true
		}
	}
	out := strings.Trim(b.String(), "-")
	if len(out) > 63 {
		out = strings.Trim(out[:63], "-")
	}
	if out == "" {
		return "", fmt.Errorf("provisioner: %q is not a legal Kubernetes label", raw)
	}
	return out, nil
}

func makeDeploy(name, command string, replicas int, namespace, runID, image, cpu, memory string) deployment {
	// The component label keeps the three Deployments' selectors disjoint.
	// Without it every Deployment selects every pod of the run and their
	// ReplicaSets fight over the same pods.
	lbl := labels{App: "pulseforge", Component: command, RunID: runID}
	return deployment{
		APIVersion: "apps/v1",
		Kind:       "Deployment",
		Metadata: objectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    lbl,
		},
		Spec: deploySpec{
			Replicas: replicas,
			Selector: selector{MatchLabels: lbl},
			Template: podTemplate{
				Metadata: podMeta{Labels: lbl},
				Spec: podSpec{
					Containers: []container{{
						Name:      name,
						Image:     image,
						Command:   []string{command},
						Resources: resourceReqs{Requests: requests{CPU: cpu, Memory: memory}},
					}},
				},
			},
		},
	}
}
