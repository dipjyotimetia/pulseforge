package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/compiler"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
	"github.com/dipjyotimetia/pulseforge/internal/engine/scheduler"
	"github.com/goccy/go-yaml"
)

const highLoadScenario = `name: bigrun
seed: 1
hardEnd: 2m
allowHosts: ["127.0.0.1"]
scenarios:
  - name: ping
    workload: constant:100/s
    overload: Drop
    slots: 1
    inFlight: 4
    steps:
      - name: get
        op: http
        kind: get
        url: "http://127.0.0.1:8088/control/health"
        timeout: 2s
      - end: true
`

// provisionContainers renders `pulseforge provision` and returns each Job
// container's args by container name.
func provisionContainers(t *testing.T, extra ...string) (map[string][]string, string) {
	t.Helper()
	dir := t.TempDir()
	scenario := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte(highLoadScenario), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	args := append([]string{"provision", "--image", "pulseforge:dev", "--workers", "4", "--correlator"}, extra...)
	args = append(args, scenario)
	if code := execute(context.Background(), args, &out, &errOut); code != 0 {
		t.Fatalf("provision exit %d: %s", code, errOut.String())
	}
	got := map[string][]string{}
	for doc := range strings.SplitSeq(out.String(), "\n---") {
		var obj struct {
			Kind string `yaml:"kind"`
			Spec struct {
				Template struct {
					Spec struct {
						Containers []struct {
							Name string   `yaml:"name"`
							Args []string `yaml:"args"`
						} `yaml:"containers"`
					} `yaml:"spec"`
				} `yaml:"template"`
			} `yaml:"spec"`
		}
		if err := yaml.Unmarshal([]byte(doc), &obj); err != nil || obj.Kind != "Job" {
			continue
		}
		for _, c := range obj.Spec.Template.Spec.Containers {
			got[c.Name] = c.Args
		}
	}
	if len(got) < 3 {
		t.Fatalf("found containers %v", got)
	}
	return got, scenario
}

// Every argument list provision renders parses with the flags of the
// command it names.
func TestProvisionArgsParse(t *testing.T) {
	for _, extra := range [][]string{
		{"--allow-high-load"},
		{"--insecure-plaintext", "--pod-log-format", "text", "--linger", "90s", "--max-arrivals", "20000", "--allow-high-load"},
	} {
		containers, _ := provisionContainers(t, extra...)
		for name, args := range containers {
			cmd, rest, err := newRoot().Find(args)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if err := cmd.ParseFlags(rest); err != nil {
				t.Fatalf("%s args %q rejected by `%s`: %v", name, args, cmd.Name(), err)
			}
		}
	}
}

// A plan that schedules more than the 10,000-arrival safety cap can be
// rendered so that it runs: --allow-high-load goes onto the controller and
// the workers, --max-arrivals onto the controller (which lifts the
// workers' cap through StartScenario). Without either, provision warns
// that every worker pod would refuse its shard.
func TestProvisionedHighLoadPlanCanRun(t *testing.T) {
	dir := t.TempDir()
	scenario := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte(highLoadScenario), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, _, err := compiler.Compile([]string{scenario}, compiler.Options{})
	if err != nil {
		t.Fatal(err)
	}
	total, _, err := scheduler.ExpectedArrivals(plan, 2*time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	if total <= run.SafetyCap {
		t.Fatalf("scenario schedules %d arrivals; the test needs more than %d", total, run.SafetyCap)
	}
	var out, errOut bytes.Buffer
	code := execute(context.Background(), []string{"provision", "--image", "pulseforge:dev", "--workers", "4", scenario}, &out, &errOut)
	if code != 0 || !strings.Contains(errOut.String(), "WARNING: the profile schedules about") || !strings.Contains(errOut.String(), "--allow-high-load") {
		t.Fatalf("plan schedules %d arrivals (> %d cap) and nothing lifts the cap: provision exit %d (%s), want a warning naming --allow-high-load",
			total, run.SafetyCap, code, errOut.String())
	}
	errOut.Reset()
	code = execute(context.Background(), []string{"provision", "--image", "pulseforge:dev", "--max-arrivals", "20000", scenario}, &out, &errOut)
	if code != 3 || !strings.Contains(errOut.String(), "--allow-high-load") {
		t.Fatalf("--max-arrivals above the cap without --allow-high-load: exit %d (%s), want 3", code, errOut.String())
	}

	has := func(args []string, flags ...string) bool {
		for i := range args {
			if slices.Equal(args[i:min(i+len(flags), len(args))], flags) {
				return true
			}
		}
		return false
	}
	containers, _ := provisionContainers(t, "--allow-high-load")
	if ctrl, worker := containers["controller"], containers["worker"]; !has(ctrl, "--allow-high-load") || !has(worker, "--allow-high-load") {
		t.Fatalf("--allow-high-load not rendered: controller %q worker %q", ctrl, worker)
	}
	containers, _ = provisionContainers(t, "--max-arrivals", "500")
	if ctrl := containers["controller"]; !has(ctrl, "--max-arrivals", "500") {
		t.Fatalf("--max-arrivals not rendered onto the controller: %q", ctrl)
	}
}
