# SPEC-34: MCP server

**Milestone:** M6  
**Depends on:** SPEC-08, SPEC-31

## Scope

A stdio MCP server (JSON-RPC 2.0) exposing read-only plan tools. It does not start a load run and it does not bind a TCP port.

## Interfaces

Package `mcp`.

```text
NewServer() *Server
Serve(ctx, in io.Reader, out io.Writer) error
```

Methods:

| Method | Behaviour |
| --- | --- |
| `initialize` | Result protocol version `2024-11-05`, server name `pulseforge`, capabilities `tools` |
| `notifications/initialized` | No response body (notification) |
| `tools/list` | Tools `validate_scenario`, `compile_scenario`, `digest_plan` |
| `tools/call` | Dispatch on tool name |

Tool arguments:

| Tool | Argument | Result text |
| --- | --- | --- |
| `validate_scenario` | `yaml` string | `valid` or the diagnostic lines |
| `compile_scenario` | `yaml` string | JSON `{"digest":"<hex>","scenarios":N,"steps":M}` |
| `digest_plan` | `yaml` string | hex digest only |

`tools/call` that fails validation returns `isError: true` and the diagnostic text. Unknown methods return a JSON-RPC error. One JSON object per line (LSP-style framing is also accepted: `Content-Length` headers). Implementation may support line-delimited JSON only; tests use one JSON object per line.

`Serve` returns when the reader hits EOF or the context is cancelled.

## Behaviour

- Tools call `compiler.Compile` / `compiler.Validate` on an in-memory file written to a temp directory, or on APIs that already accept paths. Clean up temp files.
- The server does not log secrets. Scenario YAML is not echoed back in full on success.
- The package must build with the standard library plus the compiler. Do not add an MCP client dependency unless the official Go SDK is used for the server itself. A small JSON-RPC loop is the default so the wire format stays explicit.

## Acceptance

- `initialize` then `tools/list` returns the three tool names.
- `tools/call` of `validate_scenario` on a known-good fixture YAML from `internal/compiler/testdata` (or a minimal YAML the compiler accepts) returns `valid`.
- An empty scenario returns `isError: true`.
- `digest_plan` matches `canonical` digest of the compiled plan.

## Tasks

- [ ] Line-delimited JSON-RPC server.
- [ ] Three tools.
- [ ] Tests over `bytes.Buffer`.
