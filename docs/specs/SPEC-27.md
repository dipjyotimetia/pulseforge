# SPEC-27: Temporal adapter

**Milestone:** M4  
**Depends on:** SPEC-20

## Scope

A built-in adapter of kinds `start_workflow`, `signal`, and `query` (shape `Call`) that talks to a `Client` port. The in-tree client is an in-memory board so tests do not need a Temporal cluster. An optional SDK-backed client wraps `go.temporal.io/sdk/client` when a dial address is configured.

## Interfaces

Package `internal/adapters/temporal`. Implements `port.Builtin`.

Payload JSON:

| Kind | Fields |
| --- | --- |
| `start_workflow` | `workflow` (required), `id`, `input` |
| `signal` | `workflow_id` (required), `run_id`, `signal` (required), `input` |
| `query` | `workflow_id` (required), `query` (required), `run_id` |

`captures_json` includes `run_id` and `output`. `Prepare` config `address` empty selects `MemClient`. Non-empty `address` dials the SDK client. `Shutdown` closes the SDK client when one was dialed.

`MemClient` records starts, signals, and query results. Query returns the last signal input for that workflow id, or empty.

## Behaviour

- Unknown kind → outcome `REJECTED`.
- Missing required fields → `REJECTED`.
- Client errors → `ERROR` with the message, secret config values omitted.
- Contract version `0.1.0`. Descriptor name `temporal`.
- The package does not import the interpreter or the CLI.

## Acceptance

- MemClient start then signal then query returns the signal input.
- Unknown kind is `REJECTED`.
- Descriptor lists only the three kinds and does not list `step`.

## Tasks

- [ ] Builtin adapter and MemClient.
- [ ] SDK client constructor guarded by a real dial (test skips if it would block; unit tests use MemClient only).
- [ ] Table tests for the acceptance cases.
