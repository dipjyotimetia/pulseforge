package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/canonical"
)

const starterYAML = `name: starter
seed: 1
hardEnd: 30s
allowHosts: [127.0.0.1]
scenarios:
  - name: ping
    workload: constant:1/s
    overload: Drop
    slots: 1
    inFlight: 4
    steps:
      - name: get
        op: http
        kind: get
        url: http://127.0.0.1:8088/control/health
        timeout: 2s
      - end: true
`

func TestInitializeAndList(t *testing.T) {
	out := call(t, []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
	})
	lines := nonEmpty(out)
	if len(lines) != 2 {
		t.Fatalf("responses %d: %s", len(lines), out)
	}
	var init struct {
		Result struct {
			ProtocolVersion string `json:"protocolVersion"`
			ServerInfo      struct {
				Name string `json:"name"`
			} `json:"serverInfo"`
			Capabilities struct {
				Tools json.RawMessage `json:"tools"`
			} `json:"capabilities"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &init); err != nil {
		t.Fatal(err)
	}
	if init.Result.ProtocolVersion != "2024-11-05" || init.Result.ServerInfo.Name != "pulseforge" {
		t.Fatalf("init %+v", init.Result)
	}
	if len(init.Result.Capabilities.Tools) == 0 || init.Result.Capabilities.Tools[0] != '{' {
		t.Fatalf("tools capability %s", init.Result.Capabilities.Tools)
	}
	for _, name := range []string{"validate_scenario", "compile_scenario", "digest_plan"} {
		if !strings.Contains(lines[1], name) {
			t.Fatalf("missing %s in %s", name, lines[1])
		}
	}
}

func TestTools(t *testing.T) {
	valid := invoke(t, "validate_scenario", starterYAML)
	if valid.IsError || textOf(valid) != "valid" {
		t.Fatalf("validate %+v", valid)
	}
	for _, bad := range []string{"", "[]"} {
		got := invoke(t, "validate_scenario", bad)
		if !got.IsError || textOf(got) == "" {
			t.Fatalf("yaml %q result %+v", bad, got)
		}
	}

	plan, diags, err := compileSource(starterYAML)
	if err != nil || len(diags) > 0 || plan == nil {
		t.Fatalf("compile %v %v", err, diags)
	}
	want, err := canonical.DigestHex(plan)
	if err != nil {
		t.Fatal(err)
	}
	dig := invoke(t, "digest_plan", starterYAML)
	if dig.IsError || textOf(dig) != want {
		t.Fatalf("digest %q want %s err %v", textOf(dig), want, dig.IsError)
	}
	compiled := invoke(t, "compile_scenario", starterYAML)
	if compiled.IsError {
		t.Fatal(textOf(compiled))
	}
	var body struct {
		Digest    string `json:"digest"`
		Scenarios int    `json:"scenarios"`
		Steps     int    `json:"steps"`
	}
	if err := json.Unmarshal([]byte(textOf(compiled)), &body); err != nil {
		t.Fatal(err)
	}
	if body.Digest != want || body.Scenarios != len(plan.Scenarios) || body.Steps != len(plan.Steps) {
		t.Fatalf("body %+v want digest %s scenarios %d steps %d", body, want, len(plan.Scenarios), len(plan.Steps))
	}

	unknown := call(t, []string{`{"jsonrpc":"2.0","id":9,"method":"nope"}`})
	if !strings.Contains(unknown, "method not found") {
		t.Fatalf("unknown %s", unknown)
	}
}

func invoke(t *testing.T, name, yaml string) toolResult {
	t.Helper()
	params, err := json.Marshal(map[string]any{
		"name":      name,
		"arguments": map[string]string{"yaml": yaml},
	})
	if err != nil {
		t.Fatal(err)
	}
	req, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params":  json.RawMessage(params),
	})
	if err != nil {
		t.Fatal(err)
	}
	out := call(t, []string{string(req)})
	var resp struct {
		Result toolResult `json:"result"`
		Error  *rpcError  `json:"error"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Error != nil {
		t.Fatalf("rpc error %+v", resp.Error)
	}
	return resp.Result
}

func textOf(r toolResult) string {
	if len(r.Content) == 0 {
		return ""
	}
	return r.Content[0].Text
}

func call(t *testing.T, lines []string) string {
	t.Helper()
	var in, out bytes.Buffer
	for _, line := range lines {
		in.WriteString(line)
		if !strings.HasSuffix(line, "\n") {
			in.WriteByte('\n')
		}
	}
	if err := NewServer().Serve(context.Background(), &in, &out); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

func nonEmpty(s string) []string {
	var out []string
	for _, line := range strings.Split(s, "\n") {
		if strings.TrimSpace(line) != "" {
			out = append(out, line)
		}
	}
	return out
}

// Concurrent compiles get private files, and one YAML always digests the same.
func TestConcurrentCompilesAreIsolated(t *testing.T) {
	first, _, err := compileSource(starterYAML)
	if err != nil {
		t.Fatal(err)
	}
	want, err := canonical.DigestHex(first)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			plan, _, err := compileSource(starterYAML)
			if err != nil {
				t.Error(err)
				return
			}
			if got, _ := canonical.DigestHex(plan); got != want {
				t.Errorf("digest %s want %s", got, want)
			}
			_, _ = validateSource("not: [valid")
		}()
	}
	wg.Wait()
}

func TestServeRefusesOversizedLineAndCarriesOn(t *testing.T) {
	var in, out bytes.Buffer
	in.WriteString(`{"jsonrpc":"2.0","id":1,"method":"x","params":"` + strings.Repeat("a", maxRequestBytes) + "\"}\n")
	in.WriteString(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}` + "\n")
	if err := NewServer().Serve(context.Background(), &in, &out); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], "-32600") || !strings.Contains(lines[1], `"id":2`) {
		t.Fatalf("responses %d: %.200s", len(lines), out.String())
	}
}
