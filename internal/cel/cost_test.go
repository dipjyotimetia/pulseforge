package cel_test

import (
	"runtime"
	"strings"
	"testing"

	pfcel "github.com/dipjyotimetia/pulseforge/internal/cel"
)

func nestHex(n int, inner string) string {
	return strings.Repeat("hex_encode(", n) + inner + strings.Repeat(")", n)
}

// H11: 26 nested hex_encode('ab') used to build a 128 MiB string and 31
// exhausted memory; the static estimate must now reject it at compile time.
func TestCompileRejectsCostlyConstantExpression(t *testing.T) {
	env, err := pfcel.NewEnv()
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{12, 26, 31, 60} {
		if _, err := env.Compile(nestHex(n, `"ab"`)); err == nil || !strings.Contains(err.Error(), "cost limit") {
			t.Fatalf("depth %d: want cost-limit compile error, got %v", n, err)
		}
	}
	// Shallow nesting stays legal.
	if _, err := env.Compile(nestHex(3, `"ab"`)); err != nil {
		t.Fatalf("depth 3: %v", err)
	}
	got, err := pfcel.Eval(env, nestHex(2, `"ab"`), nil)
	if err != nil || got != "36313632" {
		t.Fatalf("got %v, %v", got, err)
	}
}

// Expressions whose size depends on run-time input pass compile but are
// bounded by the size-aware runtime tracker before memory grows.
func TestRuntimeCostIsSizeAware(t *testing.T) {
	env, err := pfcel.NewEnv()
	if err != nil {
		t.Fatal(err)
	}
	expr := nestHex(31, "slots[0]")
	if _, err := env.Compile(expr); err != nil {
		t.Fatalf("compile: %v", err)
	}
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err = pfcel.Eval(env, expr, map[string]any{"slots": []string{"ab"}})
	if err == nil || !strings.Contains(err.Error(), "cost limit") {
		t.Fatalf("want cost limit error, got %v", err)
	}
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 8<<20 {
		t.Fatalf("evaluation allocated %d bytes before stopping", grew)
	}
	// A single large input is charged by size too.
	big := strings.Repeat("x", 64<<10)
	if _, err := pfcel.Eval(env, "sha256(slots[0])", map[string]any{"slots": []string{big}}); err == nil || !strings.Contains(err.Error(), "cost limit") {
		t.Fatalf("want cost limit for 64 KiB input under default budget, got %v", err)
	}
	if _, err := env.EvalWithBudget("sha256(slots[0])", map[string]any{"slots": []string{big}}, 1<<20); err != nil {
		t.Fatalf("large budget: %v", err)
	}
}

// Each builtin's output is capped even when the budget would allow more.
func TestBuiltinOutputCap(t *testing.T) {
	env, err := pfcel.NewEnv()
	if err != nil {
		t.Fatal(err)
	}
	huge := uint64(1) << 40
	for fn, n := range map[string]int{"hex_encode": pfcel.MaxBuiltinOutputBytes/2 + 1, "base64_encode": pfcel.MaxBuiltinOutputBytes/4*3 + 3} {
		in := strings.Repeat("a", n)
		_, err := env.EvalWithBudget(fn+"(slots[0])", map[string]any{"slots": []string{in}}, huge)
		if err == nil || !strings.Contains(err.Error(), "output exceeds") {
			t.Fatalf("%s: want output cap error, got %v", fn, err)
		}
	}
	lay := strings.Repeat("1", pfcel.MaxBuiltinOutputBytes/2+1)
	if _, err := env.EvalWithBudget("format_time_unix_nano(0, slots[0])", map[string]any{"slots": []string{lay}}, huge); err == nil || !strings.Contains(err.Error(), "output exceeds") {
		t.Fatalf("format_time: want output cap error, got %v", err)
	}
	// Just under the cap still works.
	ok := strings.Repeat("a", pfcel.MaxBuiltinOutputBytes/2)
	if _, err := env.EvalWithBudget("hex_encode(slots[0])", map[string]any{"slots": []string{ok}}, huge); err != nil {
		t.Fatalf("under cap: %v", err)
	}
}
