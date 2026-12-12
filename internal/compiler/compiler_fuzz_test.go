package compiler

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	pfcel "github.com/dipjyotimetia/pulseforge/internal/cel"
	"github.com/dipjyotimetia/pulseforge/internal/engine/scheduler"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

var yamlBlock = regexp.MustCompile("(?s)```yaml\n(.*?)```")

// fuzzSeeds returns scenario YAML seeds: the compiler's test files and the
// YAML examples in docs/guide.md.
func fuzzSeeds(tb testing.TB) []string {
	var out []string
	for _, dir := range []string{"testdata/valid", "testdata/invalid"} {
		ents, _ := os.ReadDir(dir)
		for _, e := range ents {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".yaml") {
				continue
			}
			b, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err == nil {
				out = append(out, string(b))
			}
		}
	}
	if b, err := os.ReadFile("../../docs/guide.md"); err == nil {
		for _, m := range yamlBlock.FindAllStringSubmatch(string(b), -1) {
			out = append(out, m[1])
		}
	}
	return out
}

func compileSource(t *testing.T, src string) (*planv0.Plan, []Diagnostic, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "plan.yaml")
	if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	return Compile([]string{path}, Options{})
}

// FuzzCompileYAML compiles arbitrary scenario YAML. A plan that compiles
// must survive the binary and JSON plan round trips with the same digest.
func FuzzCompileYAML(f *testing.F) {
	for _, s := range fuzzSeeds(f) {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, src string) {
		plan, _, err := compileSource(t, src)
		if err != nil || plan == nil {
			return
		}
		for i, sc := range plan.GetScenarios() {
			if err := scheduler.ValidateWorkload(sc.GetWorkloadModel()); err != nil {
				t.Fatalf("scenario %d compiles with workload %q the scheduler refuses: %v\n%s", i, sc.GetWorkloadModel(), err, src)
			}
		}
		digest := plan.GetHeader().GetContentDigest()
		raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(plan)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		back, err := LoadPlanProto(raw)
		if err != nil {
			t.Fatalf("compiled plan does not load back: %v\n%s", err, src)
		}
		if !bytes.Equal(back.GetHeader().GetContentDigest(), digest) {
			t.Fatalf("binary round trip changed digest")
		}
		js, err := protojson.Marshal(plan)
		if err != nil {
			t.Fatalf("json marshal: %v", err)
		}
		jback, err := LoadPlanJSON(js)
		if err != nil {
			t.Fatalf("compiled plan does not load back from JSON: %v\n%s", err, src)
		}
		if !bytes.Equal(jback.GetHeader().GetContentDigest(), digest) {
			t.Fatalf("JSON round trip changed digest")
		}
	})
}

// reachableSteps walks the compiled plan's control flow from entry the way
// the interpreter dispatches it and returns every pc it can reach.
func reachableSteps(plan *planv0.Plan, entry uint32) map[uint32]bool {
	seen := map[uint32]bool{}
	q := []uint32{entry}
	for len(q) > 0 {
		pc := q[0]
		q = q[1:]
		if seen[pc] || int(pc) >= len(plan.GetSteps()) {
			continue
		}
		seen[pc] = true
		st := plan.GetSteps()[pc]
		switch st.GetOpcode() {
		case planv0.Opcode_END:
		case planv0.Opcode_JUMP:
			q = append(q, st.GetTargetStep())
		case planv0.Opcode_JUMP_IF, planv0.Opcode_FORK:
			q = append(q, st.GetTargetStep(), pc+1)
		case planv0.Opcode_LOOP:
			q = append(q, st.GetBodyStart(), st.GetBodyEnd()+1)
		default:
			q = append(q, pc+1)
		}
	}
	return seen
}

// TestScenarioCannotFallIntoNextScenario: steps of all scenarios share one
// array, so a scenario that can run past its last step would run the next
// scenario's steps (or fail with "pc out of range"). The compiler refuses it.
func TestScenarioCannotFallIntoNextScenario(t *testing.T) {
	tails := map[string]string{
		"plain":  "      - pause: 1ms\n",
		"jumpIf": "      - name: top\n        pause: 1ms\n      - jumpIf:\n          expr: \"false\"\n          target: top\n",
		"loop":   "      - loop:\n          count: 2\n          steps:\n            - pause: 1ms\n",
	}
	for name, tail := range tails {
		t.Run(name, func(t *testing.T) {
			src := "name: x\nscenarios:\n  - name: a\n    workload: constant:1/s\n    overload: Drop\n    steps:\n" + tail +
				"  - name: b\n    workload: constant:1/s\n    overload: Drop\n    steps:\n      - assert: \"false\"\n      - end: true\n"
			plan, diags, err := compileSource(t, src)
			if err != nil {
				if !hasDiag(diags, "PF002", "run past the scenario's last step") {
					t.Fatalf("refused without the run-past-end diagnostic: %v", diags)
				}
				return
			}
			bStart := plan.GetScenarios()[1].GetEntryStep()
			for pc := range reachableSteps(plan, plan.GetScenarios()[0].GetEntryStep()) {
				if pc >= bStart {
					t.Fatalf("scenario a can run step %d (%v), which belongs to scenario b (entry %d)", pc, plan.GetSteps()[pc].GetOpcode(), bStart)
				}
			}
		})
	}
}

// TestCompiledWorkloadPassesScheduler: a workload the scheduler would refuse
// at run time (none at all, zero rates or weights, an overflowing count) is
// refused at compile time.
func TestCompiledWorkloadPassesScheduler(t *testing.T) {
	cases := map[string]string{
		"none":       "",
		"constant0":  "    workload: constant:0/s\n",
		"poisson0":   "    workload: poisson:0/s\n",
		"rampFrom0":  "    workload: ramp:0-50/s\n",
		"rampTo0":    "    workload: ramp:50-0/s\n",
		"weight0":    "    workload: constant:5/s,weight=0\n",
		"closedHuge": "    workload: closed:99999999999999999999999\n",
	}
	for name, wl := range cases {
		t.Run(name, func(t *testing.T) {
			src := "name: x\nscenarios:\n  - name: a\n" + wl + "    overload: Drop\n    steps:\n      - pause: 1ms\n      - end: true\n"
			plan, diags, err := compileSource(t, src)
			if err != nil {
				if !hasDiag(diags, "PF016", "workload") {
					t.Fatalf("refused without a workload diagnostic: %v", diags)
				}
				return
			}
			model := plan.GetScenarios()[0].GetWorkloadModel()
			if err := scheduler.ValidateWorkload(model); err != nil {
				t.Fatalf("compiled workload %q, scheduler refuses it at run time: %v", model, err)
			}
		})
	}
}

// TestRawStringSlotRewrite: a backslash in a CEL raw string is literal
// text, so slot rewriting must not treat it as an escape: neither rewrite
// "slot0" inside a later literal nor leave a real slot0 unrewritten.
func TestRawStringSlotRewrite(t *testing.T) {
	for _, assert := range []string{
		`(r'\' + 'slot0').size() == 6`,
		`(R"\" + "slot0").size() == 6`,
		`(r"a\" + slot0) == "a\\x"`,
		`(r"""\""" + 'slot0').size() == 6`,
		`(br'\' + b'slot0').size() == 6`,
	} {
		t.Run(assert, func(t *testing.T) {
			src := "name: x\nscenarios:\n  - name: a\n    workload: constant:1/s\n    slots: 1\n    steps:\n" +
				"      - assert: >-\n          " + assert + "\n      - end: true\n"
			plan, diags, err := compileSource(t, src)
			if err != nil {
				t.Fatalf("compile: %v %v\n%s", err, diags, src)
			}
			env, err := pfcel.NewEnv()
			if err != nil {
				t.Fatal(err)
			}
			cel := plan.GetExpressions()[0].GetCel()
			v, err := pfcel.Eval(env, cel, map[string]any{"seed": int64(0), "shard": int64(0), "arrival_index": int64(0), "slots": []string{"x"}})
			if err != nil || v != true {
				t.Fatalf("assert as written is true; compiled to %q it evaluates to %v (%v)", cel, v, err)
			}
		})
	}
}

func hasDiag(diags []Diagnostic, code, msg string) bool {
	for _, d := range diags {
		if d.Code == code && strings.Contains(d.Message, msg) {
			return true
		}
	}
	return false
}
