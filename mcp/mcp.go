// Package mcp is a line-delimited JSON-RPC server for read-only plan tools.
package mcp

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/dipjyotimetia/pulseforge/compiler"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
)

// Server handles initialize, tools/list, and tools/call on stdio.
type Server struct{}

// NewServer returns a server with no extra configuration.
func NewServer() *Server {
	return &Server{}
}

type rpcRequest struct {
	ID     *json.RawMessage `json:"id"`
	Method string           `json:"method"`
	Params json.RawMessage  `json:"params"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type toolResult struct {
	Content []toolContent `json:"content"`
	IsError bool          `json:"isError"`
}

// Serve reads one JSON-RPC object per line until EOF or ctx is done.
// notifications/initialized produces no output. Unknown methods are JSON-RPC errors.
func (s *Server) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	r := bufio.NewReader(in)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		line, tooLong, err := readLine(r, maxRequestBytes)
		if tooLong {
			if werr := writeMsg(out, rpcResponse{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error:   &rpcError{Code: -32600, Message: fmt.Sprintf("request over %d bytes", maxRequestBytes)},
			}); werr != nil {
				return werr
			}
		} else if strings.TrimSpace(line) != "" {
			if werr := s.handle(line, out); werr != nil {
				return werr
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

// maxRequestBytes caps one JSON-RPC line, so a peer that never sends a
// newline cannot grow the buffer without bound.
const maxRequestBytes = 16 << 20

// readLine reads one line up to max bytes. A longer line is read to its end
// and dropped, and tooLong is true.
func readLine(r *bufio.Reader, max int) (line string, tooLong bool, err error) {
	var buf []byte
	for {
		chunk, err := r.ReadSlice('\n')
		if !tooLong {
			if len(buf)+len(chunk) > max {
				tooLong, buf = true, nil
			} else {
				buf = append(buf, chunk...)
			}
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return string(buf), tooLong, err
	}
}

func (s *Server) handle(line string, out io.Writer) error {
	var req rpcRequest
	if err := json.Unmarshal([]byte(line), &req); err != nil {
		return writeMsg(out, rpcResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &rpcError{Code: -32700, Message: "parse error"},
		})
	}
	if req.Method == "notifications/initialized" {
		return nil
	}
	if req.ID == nil {
		return nil
	}
	id := *req.ID
	switch req.Method {
	case "initialize":
		return writeMsg(out, rpcResponse{JSONRPC: "2.0", ID: id, Result: initializeResult()})
	case "tools/list":
		return writeMsg(out, rpcResponse{JSONRPC: "2.0", ID: id, Result: toolsList()})
	case "tools/call":
		result, callErr := callTool(req.Params)
		if callErr != nil {
			return writeMsg(out, rpcResponse{JSONRPC: "2.0", ID: id, Error: callErr})
		}
		return writeMsg(out, rpcResponse{JSONRPC: "2.0", ID: id, Result: result})
	case "":
		return writeMsg(out, rpcResponse{
			JSONRPC: "2.0",
			ID:      id,
			Error:   &rpcError{Code: -32600, Message: "invalid request"},
		})
	default:
		return writeMsg(out, rpcResponse{
			JSONRPC: "2.0",
			ID:      id,
			Error:   &rpcError{Code: -32601, Message: "method not found"},
		})
	}
}

func initializeResult() map[string]any {
	return map[string]any{
		"protocolVersion": "2024-11-05",
		"capabilities": map[string]any{
			"tools": map[string]any{},
		},
		"serverInfo": map[string]any{
			"name": "pulseforge",
		},
	}
}

func toolsList() map[string]any {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"yaml": map[string]any{"type": "string"},
		},
		"required": []any{"yaml"},
	}
	one := func(name, desc string) map[string]any {
		return map[string]any{
			"name":        name,
			"description": desc,
			"inputSchema": schema,
		}
	}
	return map[string]any{
		"tools": []any{
			one("validate_scenario", "Validate scenario YAML"),
			one("compile_scenario", "Compile scenario YAML"),
			one("digest_plan", "Canonical digest of scenario YAML"),
		},
	}
}

func callTool(params json.RawMessage) (toolResult, *rpcError) {
	var p struct {
		Name      string `json:"name"`
		Arguments struct {
			YAML string `json:"yaml"`
		} `json:"arguments"`
	}
	if len(bytesTrim(params)) > 0 && string(params) != "null" {
		if err := json.Unmarshal(params, &p); err != nil {
			return toolResult{}, &rpcError{Code: -32602, Message: "invalid params"}
		}
	}
	switch p.Name {
	case "validate_scenario":
		text, bad := validateScenario(p.Arguments.YAML)
		return textResult(text, bad), nil
	case "compile_scenario":
		text, bad := compileScenarioText(p.Arguments.YAML)
		return textResult(text, bad), nil
	case "digest_plan":
		text, bad := digestScenario(p.Arguments.YAML)
		return textResult(text, bad), nil
	default:
		return toolResult{}, &rpcError{Code: -32602, Message: "unknown tool"}
	}
}

func bytesTrim(b []byte) []byte {
	return []byte(strings.TrimSpace(string(b)))
}

func textResult(text string, isError bool) toolResult {
	return toolResult{
		Content: []toolContent{{Type: "text", Text: text}},
		IsError: isError,
	}
}

func validateScenario(src string) (string, bool) {
	diags, err := validateSource(src)
	if err != nil || len(diags) > 0 {
		return formatFindings(diags, err), true
	}
	return "valid", false
}

func compileScenarioText(src string) (string, bool) {
	plan, diags, err := compileSource(src)
	if err != nil || len(diags) > 0 || plan == nil || plan.Header == nil {
		return formatFindings(diags, err), true
	}
	text := fmt.Sprintf(`{"digest":"%s","scenarios":%d,"steps":%d}`, digestHex(plan), len(plan.Scenarios), len(plan.Steps))
	return text, false
}

func digestScenario(src string) (string, bool) {
	plan, diags, err := compileSource(src)
	if err != nil || len(diags) > 0 || plan == nil || plan.Header == nil {
		return formatFindings(diags, err), true
	}
	return digestHex(plan), false
}

func digestHex(plan *planv0.Plan) string {
	if plan != nil && plan.Header != nil && len(plan.Header.ContentDigest) > 0 {
		return hex.EncodeToString(plan.Header.ContentDigest)
	}
	sum, err := canonical.DigestHex(plan)
	if err != nil {
		return ""
	}
	return sum
}

func formatFindings(diags []compiler.Diagnostic, err error) string {
	if len(diags) > 0 {
		lines := make([]string, 0, len(diags))
		for _, d := range diags {
			lines = append(lines, d.Error())
		}
		return strings.Join(lines, "\n")
	}
	if err != nil {
		return err.Error()
	}
	return "invalid"
}

// writeScenario writes src into a fresh private temp directory and returns
// the file path and a cleanup. A directory per call keeps concurrent
// compiles, in this process or another, from reading each other's input,
// and a 0700 directory from mkdtemp cannot be pre-planted with a symlink.
func writeScenario(src string) (string, func(), error) {
	dir, err := os.MkdirTemp("", "pulseforge-mcp-*")
	if err != nil {
		return "", nil, err
	}
	cleanup := func() { _ = os.RemoveAll(dir) }
	path := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
		cleanup()
		return "", nil, err
	}
	return path, cleanup, nil
}

// compileSource writes src to a private temp file and compiles it.
func compileSource(src string) (*planv0.Plan, []compiler.Diagnostic, error) {
	path, cleanup, err := writeScenario(src)
	if err != nil {
		return nil, nil, err
	}
	defer cleanup()
	plan, diags, err := compiler.Compile([]string{path}, compiler.Options{})
	if err != nil || plan == nil {
		return plan, diags, err
	}
	// The source map names the temp file, whose directory differs per call.
	// Name it by its base instead so one YAML always digests the same.
	dir := filepath.Dir(path)
	for _, e := range plan.GetSourceMap() {
		if rel, rerr := filepath.Rel(dir, e.GetFile()); rerr == nil && filepath.IsLocal(rel) {
			e.File = rel
		}
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		return nil, nil, err
	}
	plan.Header.ContentDigest = sum[:]
	return plan, nil, nil
}

func validateSource(src string) ([]compiler.Diagnostic, error) {
	path, cleanup, err := writeScenario(src)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	return compiler.Validate([]string{path}, compiler.Options{})
}

func writeMsg(out io.Writer, msg rpcResponse) error {
	var buf strings.Builder
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(msg); err != nil {
		return err
	}
	_, err := io.WriteString(out, buf.String())
	return err
}
