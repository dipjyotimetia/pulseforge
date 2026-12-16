package compiler

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"google.golang.org/protobuf/proto"
)

func compileText(t *testing.T, dir, name, text string) (*planv0.Plan, []Diagnostic) {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := Compile([]string{p}, Options{})
	if err != nil && len(diags) == 0 {
		t.Fatal(err)
	}
	return plan, diags
}

// Named variables, if blocks, implicit end and step-named thresholds are
// authoring sugar: they must lower to exactly the plan the slot-numbered
// YAML gives.
func TestNamesLowerToSlots(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "users.csv"), []byte("user,pass\na,1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	named := `name: n
hardEnd: 5s
allowHosts: [api.test]
dataSources:
  - {location: users.csv, format: csv}
scenarios:
  - name: shop
    workload: constant:1/s
    steps:
      - name: login
        op: http
        kind: post
        url: https://api.test/login/{{user}}
        body: '{"p": "{{pass}}"}'
        captures:
          - {type: json_pointer, rule: /token, as: token}
      - set: {var: tries, expr: 'token + user'}
      - if: 'size(token) > 3'
        then:
          - name: item
            op: http
            kind: get
            url: https://api.test/items?t={{token}}
        else:
          - pause: 1s
thresholds:
  - {step: shop/login, p99: "<250ms"}
  - {step: item, error_rate: "<=1%"}
`
	slots := `name: n
hardEnd: 5s
allowHosts: [api.test]
dataSources:
  - {location: users.csv, format: csv}
scenarios:
  - name: shop
    workload: constant:1/s
    slots: 4
    steps:
      - name: login
        op: http
        kind: post
        url: https://api.test/login/{{0}}
        body: '{"p": "{{1}}"}'
        captures:
          - {type: json_pointer, rule: /token, slot: 2}
      - set: {slot: 3, expr: 'slot2 + slot0'}
      - jumpIf: {expr: '!(size(slot2) > 3)', target: other}
      - name: item
        op: http
        kind: get
        url: https://api.test/items?t={{2}}
      - jump: after
      - name: other
        pause: 1s
      - name: after
        end: true
metrics:
  - {scenario: shop, step: login}
  - {scenario: shop, step: item}
thresholds:
  - {metric: 0, statistic: p99, comparison: lt, limit: 250ms}
  - {metric: 1, statistic: error_rate, comparison: lte, limit: "1%"}
`
	a, da := compileText(t, dir, "named.yaml", named)
	b, db := compileText(t, dir, "slots.yaml", slots)
	if len(da) > 0 || len(db) > 0 {
		t.Fatalf("diagnostics: named %v, slots %v", da, db)
	}
	for _, p := range []*planv0.Plan{a, b} {
		p.SourceMap = nil
		p.Header.ContentDigest = nil
	}
	if !proto.Equal(a, b) {
		t.Fatalf("named plan differs from slot plan:\nnamed: %v\nslots: %v", a, b)
	}
}

func TestNameDiagnostics(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name, steps, want string
	}{
		{"undeclared", "      - {name: g, op: http, kind: get, url: 'https://api.test/{{nope}}'}\n", `undefined variable "nope"`},
		{"reserved", "      - set: {var: seed, value: x}\n", "not a valid variable name"},
		{"set var and slot", "      - set: {var: a, slot: 0, value: x}\n", "var or slot, not both"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			doc := "name: n\nhardEnd: 5s\nallowHosts: [api.test]\nscenarios:\n  - name: s\n    workload: constant:1/s\n    steps:\n" + tc.steps
			_, diags := compileText(t, dir, "s.yaml", doc)
			var all []string
			for _, d := range diags {
				all = append(all, d.Error())
			}
			if !strings.Contains(strings.Join(all, "\n"), tc.want) {
				t.Fatalf("want %q in %v", tc.want, all)
			}
		})
	}
}

func TestMultipartEmbedsFile(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("hi"), 0o600); err != nil {
		t.Fatal(err)
	}
	doc := "name: n\nhardEnd: 5s\nallowHosts: [api.test]\nscenarios:\n  - name: s\n    workload: constant:1/s\n    steps:\n      - name: up\n        op: http\n        kind: post\n        url: https://api.test/up\n        multipart:\n          title: x\n          doc: {file: a.txt, contentType: text/plain}\n"
	plan, diags := compileText(t, dir, "s.yaml", doc)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	var lit strings.Builder
	for _, sg := range plan.Templates[plan.Steps[0].TemplateId].Segments {
		lit.Write(sg.GetLiteral())
	}
	if !strings.Contains(lit.String(), `"doc":{"filename":"a.txt","content_type":"text/plain","data":"aGk="}`) {
		t.Fatalf("template = %s", lit.String())
	}
	_, diags = compileText(t, dir, "bad.yaml", strings.Replace(doc, "file: a.txt", "file: ../etc/passwd", 1))
	if len(diags) == 0 {
		t.Fatal("a path outside the scenario directory was accepted")
	}
}
