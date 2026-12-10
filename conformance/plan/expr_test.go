package plan_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pfcel "github.com/dipjyotimetia/pulseforge/internal/cel"
)

type exprVector struct {
	Expr   string         `json:"expr"`
	Vars   map[string]any `json:"vars,omitempty"`
	Expect any            `json:"expect,omitempty"`
	Error  string         `json:"error,omitempty"`
}

func TestExpressionVectors(t *testing.T) {
	path := filepath.Join("expr_vectors.jsonl")
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	env, err := pfcel.NewEnv()
	if err != nil {
		t.Fatal(err)
	}

	sc := bufio.NewScanner(f)
	// Allow long expressions in vectors.
	buf := make([]byte, 0, 1024*64)
	sc.Buffer(buf, 1024*1024)

	count := 0
	line := 0
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		var v exprVector
		if err := json.Unmarshal([]byte(text), &v); err != nil {
			t.Fatalf("line %d: %v", line, err)
		}
		if v.Expr == "" {
			t.Fatalf("line %d: missing expr", line)
		}
		if v.Error != "" && v.Expect != nil {
			t.Fatalf("line %d: both error and expect set", line)
		}

		got, err := pfcel.Eval(env, v.Expr, v.Vars)
		if v.Error != "" {
			if err == nil {
				t.Fatalf("line %d expr=%q: expected error containing %q, got %v", line, v.Expr, v.Error, got)
			}
			if !strings.Contains(err.Error(), v.Error) {
				t.Fatalf("line %d: error %q does not contain %q", line, err.Error(), v.Error)
			}
			continue
		}
		if err != nil {
			t.Fatalf("line %d expr=%q: %v", line, v.Expr, err)
		}
		if !valuesEqual(got, v.Expect) {
			t.Fatalf("line %d expr=%q: got %v (%T) want %v (%T)", line, v.Expr, got, got, v.Expect, v.Expect)
		}
		count++
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if count < 200 {
		t.Fatalf("expected >= 200 vectors in expr_vectors.jsonl, got %d", count)
	}
}

func valuesEqual(got, want any) bool {
	if fmt.Sprintf("%v", got) == fmt.Sprintf("%v", want) {
		return true
	}
	// JSON numbers decode as float64; CEL ints return int64.
	switch w := want.(type) {
	case float64:
		switch g := got.(type) {
		case int64:
			return float64(g) == w
		case int:
			return float64(g) == w
		case float64:
			return g == w
		}
	case int:
		if g, ok := got.(int64); ok {
			return int(g) == w
		}
	}
	gb, _ := json.Marshal(got)
	wb, _ := json.Marshal(want)
	return bytes.Equal(gb, wb)
}
