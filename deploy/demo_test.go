package deploy

import (
	"bytes"
	"encoding/json"
	"os"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/compiler"
	"github.com/dipjyotimetia/pulseforge/internal/mockserver"
)

// The demo stack in demo/ runs the mock server, Kafka, a load generator,
// Prometheus, Grafana and Jaeger. These tests keep its files consistent
// with each other and with the code they configure.

type demoCompose struct {
	Services map[string]struct {
		Image   string   `yaml:"image"`
		Command []string `yaml:"command"`
		Ports   []string `yaml:"ports"`
		Volumes []string `yaml:"volumes"`
	} `yaml:"services"`
}

func TestDemoComposeMounts(t *testing.T) {
	var c demoCompose
	readYAML(t, "demo/docker-compose.yaml", &c)
	for _, want := range []string{"mocks", "kafka", "kafka-init", "loadgen", "prometheus", "grafana", "jaeger"} {
		if _, ok := c.Services[want]; !ok {
			t.Errorf("demo compose has no %s service", want)
		}
	}
	for name, s := range c.Services {
		for _, v := range s.Volumes {
			src, _, _ := strings.Cut(v, ":")
			if !strings.HasPrefix(src, ".") {
				continue
			}
			if _, err := os.Stat(path.Join("demo", src)); err != nil {
				t.Errorf("%s mounts %s, which does not exist", name, src)
			}
		}
	}
	// Prometheus scrapes loadgen:9464 inside the network and also
	// host.docker.internal:9464 for runs on the host: publishing the
	// loadgen port would scrape the run twice and double every sum.
	if ports := c.Services["loadgen"].Ports; len(ports) > 0 {
		t.Errorf("loadgen publishes %v: Prometheus would scrape it twice", ports)
	}
}

func TestDemoPlanCompiles(t *testing.T) {
	_, diags, err := compiler.Compile([]string{"demo/plans/shop.yaml"}, compiler.Options{})
	for _, d := range diags {
		t.Log(d.Error())
	}
	if err != nil {
		t.Fatal(err)
	}
	var src struct {
		Scenarios []struct {
			Name  string `yaml:"name"`
			Steps []struct {
				Name string `yaml:"name"`
				Op   string `yaml:"op"`
			} `yaml:"steps"`
		} `yaml:"scenarios"`
	}
	readYAML(t, "demo/plans/shop.yaml", &src)
	steps := map[string]bool{}
	for _, sc := range src.Scenarios {
		for _, st := range sc.Steps {
			if st.Name != "" && st.Op != "" {
				steps[sc.Name+"."+st.Name] = true
			}
		}
	}
	maps, err := mockserver.LoadMappings("demo/truth-map.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range maps {
		if !slices.Contains(mockserver.EndpointNames, m.Endpoint) {
			t.Errorf("truth-map: unknown endpoint %s", m.Endpoint)
		}
		for _, s := range m.Steps {
			if !steps[s] {
				t.Errorf("truth-map: %s maps step %s, which plans/shop.yaml does not have", m.Endpoint, s)
			}
		}
	}
}

func TestDemoMockConfig(t *testing.T) {
	if _, err := mockserver.LoadConfig("demo/mock-config.yaml"); err != nil {
		t.Fatal(err)
	}
}

// TestDemoDashboardMetrics checks the client-vs-server dashboard: its
// pulseforge_mock_* series are ones the mock server writes, and the rest
// pass the same checks as the main dashboard.
func TestDemoDashboardMetrics(t *testing.T) {
	raw, err := os.ReadFile("demo/mock-truth-dashboard.json")
	if err != nil {
		t.Fatal(err)
	}
	var d dashboard
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	srv, err := mockserver.New(mockserver.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	srv.Stats().WritePrometheus(&buf)
	mockSeries := map[string]bool{}
	for _, line := range strings.Split(buf.String(), "\n") {
		if name, _, ok := strings.Cut(line, "{"); ok && !strings.HasPrefix(line, "#") {
			mockSeries[name] = true
		}
	}
	e := gatherRegistry(t)
	exprs := dashboardExprs(d)
	if len(exprs) == 0 {
		t.Fatal("no queries")
	}
	for where, expr := range exprs {
		if strings.Contains(expr, "pulseforge_mock_") {
			for _, name := range metricRe.FindAllString(expr, -1) {
				if !mockSeries[name] {
					t.Errorf("%s: %s is not written by the mock server", where, name)
				}
			}
			continue
		}
		for _, msg := range e.typeErrors(expr) {
			t.Errorf("%s: %s\n\t%s", where, msg, expr)
		}
	}
}

// The CI override (demo/ci.yaml, run by .github/workflows/demo-accuracy.yml)
// must run the same command as the demo, only shorter and with a short
// metrics linger, so CI checks what people run.
func TestDemoCIOverrideMatchesDemo(t *testing.T) {
	var base, ci demoCompose
	readYAML(t, "demo/docker-compose.yaml", &base)
	readYAML(t, "demo/ci.yaml", &ci)
	strip := func(cmd []string) []string {
		var out []string
		for _, a := range cmd {
			if strings.HasPrefix(a, "--duration=") || strings.HasPrefix(a, "--metrics-linger=") {
				continue
			}
			out = append(out, a)
		}
		return out
	}
	got, want := strip(ci.Services["loadgen"].Command), strip(base.Services["loadgen"].Command)
	if !slices.Equal(got, want) {
		t.Errorf("ci.yaml loadgen command\n  %v\nwant the demo's\n  %v", got, want)
	}
	if !slices.ContainsFunc(ci.Services["loadgen"].Command, func(a string) bool { return strings.HasPrefix(a, "--duration=") }) {
		t.Error("ci.yaml does not shorten the run")
	}
	if _, err := os.Stat("demo/ci-check.sh"); err != nil {
		t.Error(err)
	}
}
