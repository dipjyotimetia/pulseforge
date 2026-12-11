package cel_test

import (
	"testing"

	pfcel "github.com/dipjyotimetia/pulseforge/internal/cel"
)

func TestBuiltinSha256(t *testing.T) {
	env, err := pfcel.NewEnv()
	if err != nil {
		t.Fatal(err)
	}
	got, err := pfcel.Eval(env, `sha256("abc")`, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	if got != want {
		t.Fatalf("got %v want %s", got, want)
	}
}

func TestSeededRandomStable(t *testing.T) {
	env, err := pfcel.NewEnv()
	if err != nil {
		t.Fatal(err)
	}
	expr := `seeded_random(1, 2, 3)`
	a, err := pfcel.Eval(env, expr, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := pfcel.Eval(env, expr, nil)
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatalf("unstable: %v vs %v", a, b)
	}
}

func TestSlotIndex(t *testing.T) {
	env, err := pfcel.NewEnv()
	if err != nil {
		t.Fatal(err)
	}
	got, err := pfcel.Eval(env, `slots[0] + "-" + string(arrival_index)`, map[string]any{
		"slots":         []string{"abc"},
		"arrival_index": int64(7),
		"seed":          int64(1),
		"shard":         int64(0),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got != "abc-7" {
		t.Fatalf("got %#v", got)
	}
}

func TestCompileRejectsBadTypes(t *testing.T) {
	env, err := pfcel.NewEnv()
	if err != nil {
		t.Fatal(err)
	}
	_, err = env.Compile(`sha256(42)`)
	if err == nil {
		t.Fatal("expected type error")
	}
}

func BenchmarkEvalCached(b *testing.B) {
	env, err := pfcel.NewEnv()
	if err != nil {
		b.Fatal(err)
	}
	vars := map[string]any{"seed": int64(1), "shard": int64(0), "arrival_index": int64(3), "slots": []string{"a", "b"}}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := pfcel.Eval(env, `slots[0] + "-" + string(arrival_index)`, vars); err != nil {
			b.Fatal(err)
		}
	}
}
