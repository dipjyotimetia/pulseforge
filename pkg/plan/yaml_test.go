package plan_test

import (
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/pkg/plan"
)

// fullPlan uses every fluent method once.
func fullPlan() *plan.Plan {
	p := plan.NewPlan("full").Seed(3).HardEnd(30*time.Second).
		AllowHosts("api.test").
		Secret("secret://env/TOKEN").
		DataSource("users.csv", "csv", "unique").
		DataSource("range:1-9", "generator", "")
	s := p.Scenario("s").Workload("vus:2,think=1s").Overload("Queue").Slots(2).InFlight(8)
	s.Set("seed", 1, `"x"`)
	s.HTTP("get", "GET", "https://api.test/a/{{1}}").
		Header("X-B", "2").Header("X-A", "{{secret.TOKEN}}").
		Timeout(time.Second).ExpectStatus(200, "3xx").ContinueOnError().
		CaptureHeader("X-Id", 0).Capture("regex", `id=(\d+)`, 1).
		Check("ok", `slot0 != ""`)
	s.HTTP("opts", "options", "https://api.test/b").Body("")
	s.Check("soft", "true")
	s.Pause(time.Second)
	s.PauseRange(time.Second, 2*time.Second)
	s.Assert("", `slot1 != ""`)
	p.Metric("s", "get", "")
	p.Metric("s", "get", "ttfb_nano")
	p.WindowThreshold("s", "get", "p95", "lte", "500ms", "10s..")
	p.ChecksThreshold("ok", "gte", "99%")
	return p
}

const fullYAML = `name: "full"
seed: 3
hardEnd: "30s"
allowHosts:
  - "api.test"
secrets:
  - "secret://env/TOKEN"
dataSources:
  - {location: "users.csv", format: "csv", selection: "unique"}
  - {location: "range:1-9", format: "generator"}
scenarios:
  - name: "s"
    workload: "vus:2,think=1s"
    overload: "Queue"
    slots: 2
    inFlight: 8
    steps:
      - name: "seed"
        set: {slot: 1, expr: "\"x\""}
      - name: "get"
        op: http
        kind: get
        url: "https://api.test/a/{{1}}"
        headers:
          "X-A": "{{secret.TOKEN}}"
          "X-B": "2"
        timeout: "1s"
        expectStatus: ["200", "3xx"]
        onError: continue
        captures:
          - {type: "header", rule: "X-Id", slot: 0}
          - {type: "regex", rule: "id=(\\d+)", slot: 1}
        checks:
          - {name: "ok", expr: "slot0 != \"\""}
      - name: "opts"
        op: http
        kind: request
        method: "OPTIONS"
        url: "https://api.test/b"
        body: ""
      - name: "soft"
        check: "true"
      - pause: "1s"
      - pause: "1s-2s"
      - assert: "slot1 != \"\""
      - end: true
metrics:
  - {scenario: "s", step: "get", measure: "latency_nano"}
  - {scenario: "s", step: "get", measure: "ttfb_nano"}
thresholds:
  - {metric: 0, statistic: "p95", comparison: "lte", limit: "500ms", window: "10s.."}
  - {metric: "checks.ok", statistic: "rate", comparison: "gte", limit: "99%"}
`

func TestYAMLEveryMethod(t *testing.T) {
	got, err := fullPlan().YAML()
	if err != nil {
		t.Fatal(err)
	}
	if got != fullYAML {
		t.Fatalf("YAML changed:\n%s", got)
	}
}

func TestFluentRequiredFields(t *testing.T) {
	tests := []struct {
		name string
		p    *plan.Plan
		want string
	}{
		{"nil plan", nil, "plan: name is required"},
		{"empty name", plan.NewPlan(""), "plan: name is required"},
		{"no scenario", plan.NewPlan("x"), "plan: add at least one scenario"},
		{"bad hard end", plan.NewPlan("x").HardEnd(0), "plan: hard end must be positive"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := tt.p.YAML(); err == nil || err.Error() != tt.want {
				t.Fatalf("YAML: got %v, want %q", err, tt.want)
			}
			if _, err := tt.p.Build(); err == nil || err.Error() != tt.want {
				t.Fatalf("Build: got %v, want %q", err, tt.want)
			}
		})
	}
	bad := plan.NewPlan("x")
	bad.Scenario("s").Workload("bogus").HTTP("a", "GET", "http://h/")
	if _, err := bad.Build(); err == nil || !strings.Contains(err.Error(), `scenarios[0].workload: unknown workload "bogus"`) {
		t.Fatalf("diagnostics: %v", err)
	}
}

func TestBuilder(t *testing.T) {
	p, err := plan.New("b").Scenario("constant:1/s", "Drop", 4).
		Step(planv0.Opcode_OP, "get").Step(planv0.Opcode_END, "").
		Expr("1 + 1", "int").Build()
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Steps) != 2 || len(p.Expressions) != 1 || len(p.Scenarios) != 1 || len(p.Header.ContentDigest) != 32 {
		t.Fatalf("plan %v", p)
	}
	if _, err := plan.New("b").Scenario("a", "b", 0).Scenario("c", "d", 0).Build(); err == nil {
		t.Fatal("second scenario accepted")
	}
	if _, err := plan.New("").Build(); err == nil {
		t.Fatal("empty name accepted")
	}
	var nilB *plan.Builder
	if nilB.Scenario("a", "b", 0) != nil || nilB.Step(planv0.Opcode_END, "") != nil || nilB.Expr("1", "int") != nil {
		t.Fatal("nil builder methods should return nil")
	}
	if _, err := nilB.Build(); err == nil {
		t.Fatal("nil builder built")
	}
}
