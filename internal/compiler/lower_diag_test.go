package compiler

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// compileDiagDoc compiles one scenario document from a temp file.
func compileDiagDoc(t *testing.T, doc string) ([]Diagnostic, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "s.yaml")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	_, diags, err := Compile([]string{path}, Options{})
	return diags, err
}

// scenarioDoc wraps step YAML (indented for a steps: list) and extra
// scenario keys into a one-scenario plan.
func scenarioDoc(scenarioKeys, steps string) string {
	return "name: t\nhardEnd: 1s\nscenarios:\n  - name: s\n    slots: 2\n" + scenarioKeys + "    steps:\n" + steps
}

const okStep = "      - op: http\n        kind: get\n        url: http://h/\n"

const endStep = "      - end: true\n"

// measuredDoc declares metric 0 on its one step, for threshold cases.
var measuredDoc = scenarioDoc("", "      - name: g\n        "+okStep[len("      - "):]) +
	"metrics: [{scenario: s, step: g, measure: latency_nano}]\n"

func TestLowerDiagnostics(t *testing.T) {
	tests := []struct {
		name  string
		doc   string
		code  string
		field string
		msg   string
	}{
		// Scenario settings.
		{"stages and workload", scenarioDoc("    workload: constant:1/s\n    stages:\n      - {duration: 1s, target: 5/s}\n", okStep),
			"PF016", "scenarios[0].stages", "set either workload or stages"},
		{"startRate without stages", scenarioDoc("    startRate: 1/s\n", okStep),
			"PF016", "scenarios[0].startRate", "startRate needs stages"},
		{"stages not a sequence", scenarioDoc("    stages: 5\n", okStep),
			"PF009", "scenarios[0].stages", "stages must be a non-empty sequence"},
		{"stage not a mapping", scenarioDoc("    stages: [x]\n", okStep),
			"PF009", "scenarios[0].stages[0]", "stage must be a mapping"},
		{"stage missing target", scenarioDoc("    stages:\n      - {duration: 1s}\n", okStep),
			"PF009", "scenarios[0].stages[0]", "stage needs duration and target"},
		{"stage target not a string", scenarioDoc("    stages:\n      - {duration: 1s, target: [1]}\n", okStep),
			"PF009", "scenarios[0].stages[0]", "must be strings like 30s and 100/s"},
		{"startRate not a string", scenarioDoc("    startRate: [1]\n    stages:\n      - {duration: 1s, target: 5/s}\n", okStep),
			"PF009", "scenarios[0].startRate", "startRate must be a rate"},
		{"stage bad rate", scenarioDoc("    stages:\n      - {duration: 1s, target: fast}\n", okStep),
			"PF016", "scenarios[0].stages", "must end in /s"},
		{"overload not a string", scenarioDoc("    overload: [x]\n", okStep),
			"PF016", "scenarios[0].overload", `unknown overload ""`},
		{"workload not a string", scenarioDoc("    workload: [x]\n", okStep),
			"PF016", "scenarios[0].workload", `unknown workload ""`},
		{"gracefulStop bare number", scenarioDoc("    gracefulStop: 30\n", okStep),
			"PF009", "scenarios[0].gracefulStop", "gracefulStop must be a duration"},
		{"inFlight negative", scenarioDoc("    inFlight: -1\n", okStep),
			"PF009", "scenarios[0].inFlight", "inFlight must be a non-negative integer"},
		{"phases not a sequence", scenarioDoc("    phases: x\n", okStep),
			"PF009", "scenarios[0].phases", "phases must be a sequence"},
		{"entry not a string", scenarioDoc("    entry: [x]\n", okStep),
			"PF009", "scenarios[0].entry", "entry must be a step name"},
		{"steps not a sequence", "name: t\nscenarios:\n  - name: s\n    steps: x\n",
			"PF009", "scenarios[0].steps", "steps must be a sequence"},
		{"scenario not a mapping", "name: t\nscenarios:\n  - x\n",
			"PF009", "scenarios[0]", "scenario must be a mapping"},
		{"scenario name not a string", "name: t\nscenarios:\n  - name: [x]\n    steps:\n" + okStep,
			"PF009", "scenarios[0].name", "scenario name must be a string"},

		// Users blocks.
		{"users not a mapping", scenarioDoc("    users: 5\n", okStep),
			"PF009", "scenarios[0].users", "users must be a mapping"},
		{"users with workload", scenarioDoc("    workload: constant:1/s\n    users: {count: 2}\n", okStep),
			"PF016", "scenarios[0].users", "set one of workload, stages or users"},
		{"users count and stages", scenarioDoc("    users: {count: 2, stages: [{duration: 1s, target: 2}]}\n", okStep),
			"PF016", "scenarios[0].users.count", "set either count or stages"},
		{"users rampUp with stages", scenarioDoc("    users: {rampUp: 1s, stages: [{duration: 1s, target: 2}]}\n", okStep),
			"PF016", "scenarios[0].users.rampUp", "rampUp goes with count"},
		{"users start not a count", scenarioDoc("    users: {start: x, stages: [{duration: 1s, target: 2}]}\n", okStep),
			"PF009", "scenarios[0].users.start", "start must be a user count"},
		{"users empty stages", scenarioDoc("    users: {stages: []}\n", okStep),
			"PF009", "scenarios[0].users.stages", "stages must be a non-empty sequence"},
		{"users stage not a mapping", scenarioDoc("    users: {stages: [x]}\n", okStep),
			"PF009", "scenarios[0].users.stages[0]", "stage must be a mapping"},
		{"users stage bad target", scenarioDoc("    users: {stages: [{duration: 1s, target: x}]}\n", okStep),
			"PF009", "scenarios[0].users.stages[0]", "stage needs a duration like 30s and a target user count"},
		{"users never active", scenarioDoc("    users: {stages: [{duration: 1s, target: 0}]}\n", okStep),
			"PF016", "scenarios[0].users", "never has a user"},
		{"users no count", scenarioDoc("    users: {think: 1s}\n", okStep),
			"PF009", "scenarios[0].users.count", "users needs a positive count, or stages"},
		{"users start with count", scenarioDoc("    users: {count: 2, start: 1}\n", okStep),
			"PF016", "scenarios[0].users.start", "start goes with stages"},
		{"users think not a string", scenarioDoc("    users: {count: 2, think: [1]}\n", okStep),
			"PF009", "scenarios[0].users.think", "think must be a duration like 30s"},
		{"users bad rampUp", scenarioDoc("    users: {count: 2, rampUp: soon}\n", okStep),
			"PF016", "scenarios[0].users.rampUp", `rampUp "soon" must be a duration like 30s`},

		// Step shapes and ops.
		{"step not a mapping", scenarioDoc("", "      - x\n"),
			"PF009", "scenarios[0].steps[0]", "unknown step shape"},
		{"unknown field on verb", scenarioDoc("", "      - pause: 1s\n        url: x\n"),
			"PF009", "scenarios[0].steps[0].url", `unknown field "url"`},
		{"unknown field on op", scenarioDoc("", okStep+"        retries: 3\n"),
			"PF009", "scenarios[0].steps[0].retries", `unknown field "retries"`},
		{"step name not a string", scenarioDoc("", "      - name: [x]\n        pause: 1s\n"),
			"PF009", "scenarios[0].steps[0].name", "step name must be a string"},
		{"op not a string", scenarioDoc("", "      - op: [x]\n"),
			"PF009", "scenarios[0].steps[0].op", "op must be a string"},
		{"onError bad", scenarioDoc("", okStep+"        onError: retry\n"),
			"PF009", "scenarios[0].steps[0].onError", "onError must be fail or continue"},
		{"kind not a string", scenarioDoc("", "      - op: http\n        kind: [x]\n"),
			"PF009", "scenarios[0].steps[0].kind", "kind must be a string"},
		{"url not a string", scenarioDoc("", "      - op: http\n        kind: get\n        url: [x]\n"),
			"PF009", "scenarios[0].steps[0].url", "url must be a string"},
		{"method conflicts with kind", scenarioDoc("", okStep+"        method: POST\n"),
			"PF009", "scenarios[0].steps[0].method", "method POST conflicts with kind get"},
		{"method empty", scenarioDoc("", "      - op: http\n        kind: request\n        url: http://h/\n        method: \"\"\n"),
			"PF009", "scenarios[0].steps[0].method", "method must be a non-empty string"},
		{"headers not a mapping", scenarioDoc("", okStep+"        headers: [x]\n"),
			"PF009", "scenarios[0].steps[0].headers", "headers must be a mapping"},
		{"header value not a string", scenarioDoc("", okStep+"        headers: {X: [1]}\n"),
			"PF009", "scenarios[0].steps[0].headers.X", "header value must be a string"},
		{"body not a string", scenarioDoc("", okStep+"        body: [x]\n"),
			"PF009", "scenarios[0].steps[0].body", "body must be a string"},
		{"timeout invalid", scenarioDoc("", okStep+"        timeout: soon\n"),
			"PF009", "scenarios[0].steps[0].timeout", "invalid timeout"},
		{"expectStatus empty", scenarioDoc("", okStep+"        expectStatus: []\n"),
			"PF009", "scenarios[0].steps[0].expectStatus", "expectStatus must list at least one status"},
		{"expectStatus out of range", scenarioDoc("", okStep+"        expectStatus: 600\n"),
			"PF009", "scenarios[0].steps[0].expectStatus", "codes 100-599 or classes like 2xx"},
		{"expectStatus bad class", scenarioDoc("", okStep+"        expectStatus: [200, 6xx]\n"),
			"PF009", "scenarios[0].steps[0].expectStatus[1]", "codes 100-599 or classes like 2xx"},

		// Captures.
		{"captures not a sequence", scenarioDoc("", okStep+"        captures: x\n"),
			"PF009", "scenarios[0].steps[0].captures", "captures must be a sequence"},
		{"capture not a mapping", scenarioDoc("", okStep+"        captures: [x]\n"),
			"PF009", "scenarios[0].steps[0].captures[0]", "capture must be a mapping"},
		{"capture unknown key", scenarioDoc("", okStep+"        captures: [{type: body, rule: x, slot: 0, into: y}]\n"),
			"PF009", "scenarios[0].steps[0].captures[0].into", `unknown field "into"`},
		{"capture missing slot", scenarioDoc("", okStep+"        captures: [{type: body, rule: x}]\n"),
			"PF009", "scenarios[0].steps[0].captures[0]", "capture requires type, rule, and one of as (a variable name) or slot"},
		{"capture slot not an integer", scenarioDoc("", okStep+"        captures: [{type: body, rule: x, slot: a}]\n"),
			"PF009", "scenarios[0].steps[0].captures[0]", "slot an integer"},
		{"capture slot out of range", scenarioDoc("", okStep+"        captures: [{type: body, rule: x, slot: 2}]\n"),
			"PF018", "scenarios[0].steps[0].captures[0].slot", "slot index 2 >= slots 2"},
		{"capture pointer without slash", scenarioDoc("", okStep+"        captures: [{type: json_pointer, rule: token, slot: 0}]\n"),
			"PF009", "scenarios[0].steps[0].captures[0].rule", "json_pointer rule must start with /"},
		{"capture bad regex", scenarioDoc("", okStep+"        captures: [{type: regex, rule: \"(\", slot: 0}]\n"),
			"PF009", "scenarios[0].steps[0].captures[0].rule", "invalid regex"},
		{"capture unknown type", scenarioDoc("", okStep+"        captures: [{type: xpath, rule: x, slot: 0}]\n"),
			"PF009", "scenarios[0].steps[0].captures[0].type", `unknown capture type "xpath"`},

		// Top-level blocks.
		{"capabilities not a sequence", "capabilities: x\n" + scenarioDoc("", okStep)[len("name: t\n"):],
			"PF009", "capabilities", "capabilities must be a sequence"},
		{"capability adapter not a string", "capabilities: [{adapter: [x]}]\n" + scenarioDoc("", okStep)[len("name: t\n"):],
			"PF009", "capabilities[0].adapter", "adapter must be a string"},
		{"capability kinds not a sequence", "capabilities: [{adapter: http, operationKinds: x}]\n" + scenarioDoc("", okStep)[len("name: t\n"):],
			"PF009", "capabilities[0].operationKinds", "operationKinds must be a sequence"},
		{"capability kind not a string", "capabilities: [{adapter: http, operationKinds: [[x]]}]\n" + scenarioDoc("", okStep)[len("name: t\n"):],
			"PF009", "capabilities[0].operationKinds[0]", "operation kind must be a string"},
		{"thresholds not a sequence", scenarioDoc("", okStep) + "thresholds: x\n",
			"PF009", "thresholds", "thresholds must be a sequence"},
		{"threshold not a mapping", scenarioDoc("", okStep) + "thresholds: [x]\n",
			"PF009", "thresholds[0]", "threshold must be a mapping"},
		{"threshold without metric", scenarioDoc("", okStep) + "thresholds: [{statistic: p99}]\n",
			"PF009", "thresholds[0].metric", "threshold requires step (scenario/step) or metric"},
		{"threshold metric bad type", scenarioDoc("", okStep) + "thresholds: [{metric: latency}]\n",
			"PF009", "thresholds[0].metric", `metric must be an integer, "checks" or "checks.<name>"`},
		{"threshold unknown statistic", measuredDoc + "thresholds: [{metric: 0, statistic: p42, comparison: lte, limit: 1s}]\n",
			"PF009", "thresholds[0].statistic", `unknown statistic "p42"`},
		{"threshold unknown comparison", measuredDoc + "thresholds: [{metric: 0, statistic: p99, comparison: eq, limit: 1s}]\n",
			"PF009", "thresholds[0].comparison", `unknown comparison "eq"`},
		{"threshold without limit", measuredDoc + "thresholds: [{metric: 0, statistic: p99, comparison: lte}]\n",
			"PF009", "thresholds[0].limit", "threshold requires limit"},
		{"threshold time limit without unit", measuredDoc + "thresholds: [{metric: 0, statistic: p99, comparison: lte, limit: 250}]\n",
			"PF009", "thresholds[0].limit", "p99 limit 250 needs a unit"},
		{"threshold statistic not a string", measuredDoc + "thresholds: [{metric: 0, statistic: [x], comparison: lte, limit: 1s}]\n",
			"PF009", "thresholds[0].statistic", "statistic must be a string"},
		{"dataSources not a sequence", scenarioDoc("", okStep) + "dataSources: x\n",
			"PF009", "dataSources", "dataSources must be a sequence"},
		{"data source not a mapping", scenarioDoc("", okStep) + "dataSources: [x]\n",
			"PF009", "dataSources[0]", "data source must be a mapping"},
		{"data source unknown format", scenarioDoc("", okStep) + "dataSources: [{location: a, format: xml}]\n",
			"PF009", "dataSources[0].format", `unknown format "xml"`},
		{"data source unknown selection", scenarioDoc("", okStep) + "dataSources: [{location: a, format: csv, selection: lottery}]\n",
			"PF009", "dataSources[0].selection", `unknown selection "lottery"`},
		{"data source unknown partition", scenarioDoc("", okStep) + "dataSources: [{location: a, format: csv, partition: host}]\n",
			"PF009", "dataSources[0].partition", `unknown partition "host"`},
		{"data source unique shared", scenarioDoc("", okStep) + "dataSources: [{location: a, format: csv, selection: unique, partition: shared}]\n",
			"PF009", "dataSources[0].partition", "selection unique cannot use partition shared"},
		{"secrets not a sequence", "secrets: x\n" + scenarioDoc("", okStep)[len("name: t\n"):],
			"PF009", "secrets", "secrets must be a sequence"},
		{"secret unknown provider", "secrets: [\"secret://vault/x\"]\n" + scenarioDoc("", okStep)[len("name: t\n"):],
			"PF011", "secrets[0]", `unknown secret provider "vault"`},
		{"secret declared twice", "secrets: [\"secret://env/x\", \"secret://file/x\"]\n" + scenarioDoc("", okStep)[len("name: t\n"):],
			"PF011", "secrets[1]", `secret name "x" is declared twice`},
		{"hooks not a mapping", scenarioDoc("", okStep) + "hooks: x\n",
			"PF009", "hooks", "hooks must be a mapping"},
		{"hook list not a sequence", scenarioDoc("", okStep) + "hooks: {setup: x}\n",
			"PF009", "hooks.setup", "setup must be a sequence"},
		{"hook command not a string", scenarioDoc("", okStep) + "hooks: {teardown: [[x]]}\n",
			"PF009", "hooks.teardown[0]", "hook command must be a string"},
		{"allowHosts not a sequence", scenarioDoc("", okStep) + "allowHosts: x\n",
			"PF009", "allowHosts", "allowHosts must be a sequence"},
		{"name not a string", "name: [x]\nscenarios:\n  - name: s\n    steps:\n" + okStep,
			"PF009", "name", "name must be a string"},
		{"labelCardinality negative", "labelCardinality: -1\n" + scenarioDoc("", okStep)[len("name: t\n"):],
			"PF009", "labelCardinality", "labelCardinality must be a non-negative integer"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			diags, err := compileDiagDoc(t, tt.doc)
			if err == nil {
				t.Fatal("compiled without a diagnostic")
			}
			for _, d := range diags {
				if d.Code == tt.code && d.Field == tt.field && strings.Contains(d.Message, tt.msg) {
					return
				}
			}
			t.Fatalf("want %s %s %q; got %v", tt.code, tt.field, tt.msg, diags)
		})
	}
}

func TestLowerAcceptsVariants(t *testing.T) {
	tests := []struct {
		name     string
		doc      string
		workload string
	}{
		{"stages", scenarioDoc("    startRate: 2/s\n    stages:\n      - {duration: 1s, target: 5/s}\n", okStep+endStep), "stages:2/s,1s:5/s"},
		{"stages with gracefulStop", scenarioDoc("    gracefulStop: 5s\n    stages:\n      - {duration: 1s, target: 5/s}\n", okStep+endStep), "stages:0/s,1s:5/s,gracefulStop=5s"},
		{"users count", scenarioDoc("    users: {count: 3, think: 1s, rampUp: 2s}\n", okStep+endStep), "vus:3,think=1s,rampUp=2s"},
		{"users stages", scenarioDoc("    users: {start: 1, think: 1s-2s, stages: [{duration: 1s, target: 4}]}\n", okStep+endStep), "vustages:1,1s:4,think=1s-2s"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "s.yaml")
			if err := os.WriteFile(path, []byte(tt.doc), 0o600); err != nil {
				t.Fatal(err)
			}
			plan, diags, err := Compile([]string{path}, Options{})
			if err != nil {
				t.Fatalf("%v %v", err, diags)
			}
			if got := plan.Scenarios[0].WorkloadModel; got != tt.workload {
				t.Fatalf("workload %q, want %q", got, tt.workload)
			}
		})
	}
}

func TestOpLowering(t *testing.T) {
	doc := scenarioDoc("    workload: constant:1/s\n", "      - name: g\n        op: http\n        kind: request\n        method: patch\n        url: http://h/{{0}}\n"+
		"        onError: continue\n        expectStatus: [200, 4xx]\n        timeout: 2s\n"+
		"        captures:\n          - {type: header, rule: X-Id, slot: 0}\n          - {type: jsonpointer, rule: /id, slot: 1}\n"+endStep)
	path := filepath.Join(t.TempDir(), "s.yaml")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := Compile([]string{path}, Options{})
	if err != nil {
		t.Fatalf("%v %v", err, diags)
	}
	st := plan.Steps[0]
	if st.FailureClass != 0 || st.TimeoutNano != 2e9 || len(st.CaptureIds) != 2 || st.Kind != "request" {
		t.Fatalf("step %v", st)
	}
	var text strings.Builder
	for _, seg := range plan.Templates[st.TemplateId].Segments {
		text.Write(seg.GetLiteral())
	}
	if got := text.String(); !strings.Contains(got, `"method":"PATCH"`) || !strings.Contains(got, `"expect_status":["200","4xx"]`) {
		t.Fatalf("template literals %q", got)
	}
}
