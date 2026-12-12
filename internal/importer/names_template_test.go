package importer

import (
	"strings"
	"testing"
)

// A repeated name is suffixed with the first free name_N, so samplers named
// "login", "login", "login_2" (all legal JMeter / Postman names) do not
// produce two steps named login_2 and a plan that fails to compile.
func TestUniqueStepNameCollision(t *testing.T) {
	reqs := []Request{
		{Name: "login", Method: "GET", URL: "https://api.test/a"},
		{Name: "login", Method: "GET", URL: "https://api.test/b"},
		{Name: "login_2", Method: "GET", URL: "https://api.test/c"},
	}
	y := Doc{Name: "n", Scenarios: []Scenario{{Name: "s", Requests: reqs}}}.YAML()
	mustValidate(t, y)
}

// A slot reference directly after a recorded "{" must not render as
// "{{{0}}", which the template parser reads as the substitution "{0".
func TestSlotAfterBrace(t *testing.T) {
	reqs := []Request{
		{Method: "GET", URL: "https://api.test/login", Captures: []Capture{{Type: "json_pointer", Rule: "/body/id", Slot: 0}}},
		{Method: "POST", URL: "https://api.test/x", Body: "{" + SlotRef(0) + "}"},
	}
	y := Doc{Name: "n", Scenarios: []Scenario{{Name: "s", Requests: reqs}}}.YAML()
	mustValidate(t, y)
}

func TestUniqueNameSkipsTakenSuffixes(t *testing.T) {
	used := map[string]int{}
	var got []string
	for _, n := range []string{"a", "a_2", "a", "a", "a_2"} {
		got = append(got, uniqueName(used, n))
	}
	if want := "a a_2 a_3 a_4 a_2_2"; strings.Join(got, " ") != want {
		t.Fatalf("names %q, want %q", got, want)
	}
}

func TestTemplateTextBraceBeforeSlot(t *testing.T) {
	for in, want := range map[string]string{
		"{" + SlotRef(0) + "}":   `{{"{"}}{{0}}}`,
		"{{" + SlotRef(1):        `{{"{{"}}{{1}}`,
		"{{{" + SlotRef(2):       `{{"{{"}}{{"{"}}{{2}}`,
		"x" + SlotRef(3) + "{y}": `x{{3}}{y}`,
	} {
		if got := templateText(in); got != want {
			t.Errorf("templateText(%q) = %q, want %q", in, got, want)
		}
	}
}

// Recorded names become evidence series "<scenario>.<step>.<measure>",
// which may not hold '/' or exceed the compiler's length limit. Long names
// are capped and stay unique after capping.
func TestImportedNamesFitEvidenceSeries(t *testing.T) {
	long := strings.Repeat("GET /api/products/", 20)
	reqs := []Request{
		{Name: long + "a", Method: "GET", URL: "https://api.test/a", Asserts: []Assert{{Name: long, Expr: "true"}}},
		{Name: long + "b", Method: "GET", URL: "https://api.test/b"},
		{Name: "GET /api/products", Method: "GET", URL: "https://api.test/c"},
	}
	y := Doc{Name: "n", Scenarios: []Scenario{{Name: long, Requests: reqs}}}.YAML()
	mustValidate(t, y)
	if strings.Contains(y, "/api/products/GET") {
		t.Fatalf("names were not sanitised:\n%s", y)
	}
}
