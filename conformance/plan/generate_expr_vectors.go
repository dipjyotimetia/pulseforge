//go:build ignore

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	pfcel "github.com/dipjyotimetia/pulseforge/internal/cel"
)

type vector struct {
	Expr   string         `json:"expr"`
	Vars   map[string]any `json:"vars,omitempty"`
	Expect any            `json:"expect,omitempty"`
	Error  string         `json:"error,omitempty"`
}

func main() {
	env, err := pfcel.NewEnv()
	if err != nil {
		panic(err)
	}
	var vecs []vector

	add := func(v vector) {
		if v.Error == "" {
			got, err := pfcel.Eval(env, v.Expr, v.Vars)
			if err != nil {
				panic(fmt.Sprintf("%q: %v", v.Expr, err))
			}
			v.Expect = normalize(got)
		}
		vecs = append(vecs, v)
	}

	for i := 0; i < 40; i++ {
		add(vector{Expr: fmt.Sprintf("%d + %d", i, i+1), Expect: int64(i + i + 1)})
		add(vector{Expr: fmt.Sprintf(`"%d" + "-suffix"`, i), Expect: fmt.Sprintf("%d-suffix", i)})
	}
	for i := 1; i <= 20; i++ {
		add(vector{Expr: fmt.Sprintf(`size("abcdefghij") == %d`, 10)})
		add(vector{Expr: fmt.Sprintf(`10 / %d`, i)})
	}
	for i := 0; i < 20; i++ {
		add(vector{
			Expr:   `sha256("msg")`,
			Expect: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
		})
		add(vector{
			Expr:   `hmac_sha256("key", "data")`,
			Expect: "7d486133ecbbd006031cdb815c387c2ed0e492078717866ec9a4d4b32ffd9477f",
		})
	}
	for i := 0; i < 15; i++ {
		add(vector{Expr: `base64_encode("yo")`, Expect: "eW8="})
		add(vector{Expr: `base64_decode("eW8=")`, Expect: "yo"})
	}
	for i := 0; i < 15; i++ {
		add(vector{Expr: `hex_encode("AB")`, Expect: "4142"})
		add(vector{Expr: `hex_decode("4142")`, Expect: "AB"})
	}
	for i := 0; i < 10; i++ {
		add(vector{
			Expr:   `format_time_unix_nano(0, "2006")`,
			Expect: "1970",
		})
	}
	for seed := int64(0); seed < 10; seed++ {
		expr := fmt.Sprintf(`uuid_from_seed(%d, 1, 2)`, seed)
		got, _ := pfcel.Eval(env, expr, nil)
		add(vector{Expr: expr, Expect: got})
	}
	for seed := int64(0); seed < 10; seed++ {
		expr := fmt.Sprintf(`seeded_random(%d, 0, 0)`, seed)
		got, _ := pfcel.Eval(env, expr, nil)
		add(vector{Expr: expr, Expect: got})
	}
	add(vector{Expr: `arrival_index > 0`, Vars: map[string]any{"arrival_index": int64(1)}, Expect: true})
	add(vector{Expr: `arrival_index > 0`, Vars: map[string]any{"arrival_index": int64(0)}, Expect: false})

	errVecs := []vector{
		{Expr: `sha256(1)`, Error: "no matching overload"},
		{Expr: `1 / 0`, Error: "division by zero"},
		{Expr: `hex_decode("zz")`, Error: "hex_decode"},
		{Expr: `base64_decode("!!!")`, Error: "base64_decode"},
		{Expr: `unknown_fn()`, Error: "undeclared reference"},
	}
	for _, v := range errVecs {
		vecs = append(vecs, v)
	}

	// Long chain to approach budget (still under 256).
	chain := "1"
	for i := 0; i < 30; i++ {
		chain += " + 1"
	}
	add(vector{Expr: chain, Expect: int64(31)})

	path := filepath.Join("conformance", "plan", "expr_vectors.jsonl")
	f, err := os.Create(path)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	for _, v := range vecs {
		b, err := json.Marshal(v)
		if err != nil {
			panic(err)
		}
		if _, err := f.Write(append(b, '\n')); err != nil {
			panic(err)
		}
	}
	fmt.Printf("wrote %d vectors to %s\n", len(vecs), path)
}

func normalize(v any) any {
	switch x := v.(type) {
	case int64:
		return x
	case float64:
		return x
	case bool:
		return x
	case string:
		return x
	default:
		return v
	}
}
