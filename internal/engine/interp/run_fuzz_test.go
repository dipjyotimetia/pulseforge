package interp

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/compiler"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

var yamlBlock = regexp.MustCompile("(?s)```yaml\n(.*?)```")

func planSeeds(tb testing.TB) []string {
	var out []string
	for _, dir := range []string{"../../compiler/testdata/valid", "../../compiler/testdata/invalid"} {
		ents, _ := os.ReadDir(dir)
		for _, e := range ents {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".yaml") {
				continue
			}
			if b, err := os.ReadFile(filepath.Join(dir, e.Name())); err == nil {
				out = append(out, string(b))
			}
		}
	}
	if b, err := os.ReadFile("../../../docs/guide.md"); err == nil {
		for _, m := range yamlBlock.FindAllStringSubmatch(string(b), -1) {
			out = append(out, m[1])
		}
	}
	return out
}

func compileYAML(t *testing.T, src string) (*planv0.Plan, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "plan.yaml")
	if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, _, err := compiler.Compile([]string{path}, compiler.Options{})
	return plan, err
}

// structuralReasons are failures only a malformed plan can cause: the
// compiler must never emit a plan that reaches them.
var structuralReasons = map[string]bool{detailRange: true, detailTxn: true}

// FuzzCompileThenExecute compiles scenario YAML and runs every scenario's
// journey against an adapter that always succeeds, on a virtual clock. A
// plan the compiler accepts must not fail for a structural reason, panic,
// or hang.
func FuzzCompileThenExecute(f *testing.F) {
	for _, s := range planSeeds(f) {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, src string) {
		plan, err := compileYAML(t, src)
		if err != nil || plan == nil {
			return
		}
		for i := range plan.GetScenarios() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			start := time.Now()
			res, err := Execute(ctx, Request{
				Plan:     plan,
				Scenario: uint32(i),
				Adapter:  okPort{},
				Clock:    port.NewVirtual(0),
				Secrets:  map[string]string{},
			})
			cancel()
			if err != nil {
				t.Fatalf("scenario %d: execute error %v\n%s", i, err, src)
			}
			if time.Since(start) > 4*time.Second {
				t.Fatalf("scenario %d: journey ran %v\n%s", i, time.Since(start), src)
			}
			if res.Status == StatusFailed && structuralReasons[res.Reason] {
				t.Fatalf("scenario %d: compiled plan fails at runtime with %q at pc %d\n%s", i, res.Reason, res.FailPC, src)
			}
		}
	})
}

// FuzzApplyCapture runs capture rules against arbitrary outcome payloads.
// Captures must not panic or hang.
func FuzzApplyCapture(f *testing.F) {
	f.Add("json_pointer", "/token", []byte(`{"status":200,"headers":{"X-A":"1"},"body":"{\"token\":\"abc\",\"n\":12345678901234567890}"}`))
	f.Add("header", "x-a", []byte(`{"status":200,"headers":{"X-A":["1","2"]},"body":""}`))
	f.Add("regex", `id=(\d+)`, []byte(`{"body":"id=42"}`))
	f.Add("body", "", []byte(`plain`))
	f.Add("json_pointer", "/a~1b/0", []byte(`{"a/b":[1,2]}`))
	f.Fuzz(func(t *testing.T, ruleType, rule string, raw []byte) {
		_, _ = applyCapture(&planv0.Capture{RuleType: ruleType, Rule: rule}, raw)
	})
}
