package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/compiler"
)

func TestServeResponses(t *testing.T) {
	tests := []struct {
		name string
		line string
		want string // the whole response line, or "" for no response
	}{
		{"parse error", `{not json`, `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}`},
		{"notification", `{"jsonrpc":"2.0","method":"notifications/initialized"}`, ""},
		{"no id", `{"jsonrpc":"2.0","method":"tools/list"}`, ""},
		{"empty method", `{"jsonrpc":"2.0","id":"a"}`, `{"jsonrpc":"2.0","id":"a","error":{"code":-32600,"message":"invalid request"}}`},
		{"unknown method", `{"jsonrpc":"2.0","id":3,"method":"x"}`, `{"jsonrpc":"2.0","id":3,"error":{"code":-32601,"message":"method not found"}}`},
		{"bad params", `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":[1]}`, `{"jsonrpc":"2.0","id":4,"error":{"code":-32602,"message":"invalid params"}}`},
		{"null params", `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":null}`, `{"jsonrpc":"2.0","id":5,"error":{"code":-32602,"message":"unknown tool"}}`},
		{"unknown tool", `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"rm"}}`, `{"jsonrpc":"2.0","id":6,"error":{"code":-32602,"message":"unknown tool"}}`},
		{"blank line", `   `, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := strings.TrimSpace(call(t, []string{tt.line}))
			if got != tt.want {
				t.Fatalf("response\n got %s\nwant %s", got, tt.want)
			}
		})
	}
}

func TestServeLastLineWithoutNewline(t *testing.T) {
	var out strings.Builder
	in := strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"x"}`)
	if err := NewServer().Serve(t.Context(), in, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "method not found") {
		t.Fatalf("out %q", out.String())
	}
}

func TestServeCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var out strings.Builder
	err := NewServer().Serve(ctx, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"x"}`+"\n"), &out)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Serve() = %v, want context.Canceled", err)
	}
	if out.Len() != 0 {
		t.Fatalf("wrote %q after cancel", out.String())
	}
}

type failWriter struct{ err error }

func (w failWriter) Write([]byte) (int, error) { return 0, w.err }

type failReader struct{ err error }

func (r failReader) Read([]byte) (int, error) { return 0, r.err }

func TestServeIOErrors(t *testing.T) {
	boom := errors.New("boom")
	tests := []struct {
		name string
		in   io.Reader
		out  io.Writer
	}{
		{"write fails", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"x"}` + "\n"), failWriter{boom}},
		{"write of oversized refusal fails", strings.NewReader(strings.Repeat("a", maxRequestBytes+1) + "\n"), failWriter{boom}},
		{"read fails", failReader{boom}, io.Discard},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := NewServer().Serve(t.Context(), tt.in, tt.out); !errors.Is(err, boom) {
				t.Fatalf("Serve() = %v, want %v", err, boom)
			}
		})
	}
}

func TestReadLine(t *testing.T) {
	tests := []struct {
		name        string
		in          string
		max         int
		wantLine    string
		wantTooLong bool
		wantEOF     bool
	}{
		{"line", "abc\nrest", 10, "abc\n", false, false},
		{"eof", "abc", 10, "abc", false, true},
		{"exactly max", "abc\n", 4, "abc\n", false, false},
		{"too long", "abcdef\nnext", 4, "", true, false},
		{"too long past buffer", strings.Repeat("x", 100) + "\n", 20, "", true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := bufio.NewReaderSize(strings.NewReader(tt.in), 16)
			line, tooLong, err := readLine(r, tt.max)
			if line != tt.wantLine || tooLong != tt.wantTooLong || errors.Is(err, io.EOF) != tt.wantEOF {
				t.Fatalf("readLine() = %q, %v, %v", line, tooLong, err)
			}
		})
	}
}

func TestFormatFindings(t *testing.T) {
	tests := []struct {
		name  string
		diags []compiler.Diagnostic
		err   error
		want  string
	}{
		{"nothing", nil, nil, "invalid"},
		{"error", nil, errors.New("read failed"), "read failed"},
		{"diagnostics win over error", []compiler.Diagnostic{{Message: "a"}, {Message: "b"}}, errors.New("x"),
			compiler.Diagnostic{Message: "a"}.Error() + "\n" + compiler.Diagnostic{Message: "b"}.Error()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := formatFindings(tt.diags, tt.err); got != tt.want {
				t.Fatalf("formatFindings() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestDigestHexPrefersHeaderDigest(t *testing.T) {
	plan := &planv0.Plan{Header: &planv0.Header{ContentDigest: []byte{0xab, 0xcd}}}
	if got := digestHex(plan); got != "abcd" {
		t.Fatalf("digestHex() = %q, want abcd", got)
	}
	empty := digestHex(&planv0.Plan{Header: &planv0.Header{}})
	if len(empty) != 64 {
		t.Fatalf("digestHex() of a headerless digest = %q, want a sha256 hex", empty)
	}
}

func TestCompileToolsReportInvalidYAML(t *testing.T) {
	for _, tool := range []string{"compile_scenario", "digest_plan"} {
		t.Run(tool, func(t *testing.T) {
			got := invoke(t, tool, "not: [valid")
			if !got.IsError || textOf(got) == "" {
				t.Fatalf("result %+v", got)
			}
		})
	}
}

func TestDispatchKeepsID(t *testing.T) {
	resp := dispatch(json.RawMessage(`"x-1"`), "tools/list", nil)
	if string(resp.ID) != `"x-1"` || resp.Error != nil || resp.Result == nil {
		t.Fatalf("dispatch() = %+v", resp)
	}
}
