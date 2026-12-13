package compiler

import (
	"encoding/json"
	"os"
	"slices"
	"testing"
)

// The published JSON schema had drifted from the compiler: it refused
// stages, users, expectStatus and checks, which the compiler accepts, so an
// editor using it flagged valid scenarios (deploy/demo/plans/shop.yaml among
// them). This keeps the key sets of the schema and the compiler equal.
func TestScenarioSchemaMatchesCompilerKeys(t *testing.T) {
	raw, err := os.ReadFile("../../contracts/schemas/scenario.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	type node struct {
		Properties map[string]json.RawMessage `json:"properties"`
		OneOf      []node                     `json:"oneOf"`
		Required   []string                   `json:"required"`
	}
	var doc struct {
		node
		Defs map[string]node `json:"$defs"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	keys := func(m map[string]json.RawMessage) []string {
		var out []string
		for k := range m {
			out = append(out, k)
		}
		slices.Sort(out)
		return out
	}
	want := func(m map[string]bool) []string {
		var out []string
		for k := range m {
			out = append(out, k)
		}
		slices.Sort(out)
		return out
	}
	check := func(what string, got []string, compiler map[string]bool) {
		t.Helper()
		if w := want(compiler); !slices.Equal(got, w) {
			t.Errorf("%s: schema has %v, compiler accepts %v", what, got, w)
		}
	}
	check("document", keys(doc.Properties), topLevelKeys)
	check("scenario", keys(doc.Defs["scenario"].Properties), scenarioKeys)

	// Each step verb is one oneOf branch; the op branch also lists opExtra.
	verbs := map[string]bool{}
	for _, br := range doc.Defs["step"].OneOf {
		if len(br.Required) != 1 {
			t.Fatalf("step branch requires %v, want one verb", br.Required)
		}
		verb := br.Required[0]
		verbs[verb] = true
		if verb == "op" {
			var extra []string
			for _, k := range keys(br.Properties) {
				if k != "op" {
					extra = append(extra, k)
				}
			}
			check("op step", extra, opExtra)
		}
	}
	var got []string
	for v := range verbs {
		got = append(got, v)
	}
	slices.Sort(got)
	check("step verbs", got, stepVerbs)
}
