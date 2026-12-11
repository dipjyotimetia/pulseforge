# SPEC-17: Built-in gRPC unary adapter

**Milestone:** M2  
**Depends on:** SPEC-11, SPEC-16  
**Decisions:** ADR-014

## Scope

Implement the Adapter contract for **gRPC unary** calls as a built-in **Call** adapter registered with the adapter host under the name `grpc`. This is the in-process counterpart of the HTTP adapter: the interpreter sees the same `AdapterPort` semantics (credits, deadlines, sessions).

Out of scope: gRPC client or server **streaming** (SPEC-28) and the Kafka sidecar (SPEC-19).

## Interfaces

| Kind | Shape | Payload |
| --- | --- | --- |
| `unary` | Call | JSON object in `Operation.payload` |

Payload fields:

| Field | Required | Meaning |
| --- | --- | --- |
| `target` | yes | `host:port` of the gRPC server |
| `method` | yes | Full method, `/package.Service/Method` |
| `message_b64` | no | Raw protobuf request bytes, standard base64 |
| `body` | no | UTF-8 body encoded as protobuf bytes field 1 when `message_b64` is empty (Echo-compatible) |
| `metadata` | no | String metadata sent on the call |
| `tls` | no | When true, use system roots. Default is plaintext |
| `authority` | no | Optional `:authority` override |

`Prepare` config:

| Key | Meaning |
| --- | --- |
| `allow_hosts` | Comma-separated host allowlist. Empty allows only loopback |
| `lab` | `true` permits link-local targets that are also allowlisted |
| `tls` | Default TLS when the payload omits `tls` |

The descriptor publishes the JSON schema used by compile-time validation. The package must not import the interpreter, the CLI, or `net/http`.

## Behaviour

- One pooled `grpc.ClientConn` per `target` + TLS mode. Connections are closed on `Shutdown`.
- The host-applied context deadline is the RPC deadline. `codes.DeadlineExceeded` maps to `TIMEOUT`, `codes.Canceled` to `CANCELLED`, `codes.Unavailable` to `ADAPTER_FAULT`, other non-OK codes to `ERROR`.
- Phase timings on the outcome: `blocked`, `connect`, `sending`, `waiting`, `receiving` (nanoseconds; see `docs/observability-adapters.md`).
- `captures_json` is `{"grpc_code":"...","body":"...","message_b64":"..."}`. `body` is protobuf field 1 when that field is a length-delimited blob; otherwise empty. `message_b64` is the raw response.
- Loopback targets are allowed. Link-local and the metadata address `169.254.169.254` are rejected unless `lab` is set and the host is allowlisted. Other hosts must appear in `allow_hosts`.
- `traceparent` from `Operation.trace_context` is copied into outgoing metadata when present. Secret material from `Prepare` is not stored on the outcome and is not logged.
- Unknown kinds return `REJECTED`.

## Acceptance

- Unary round-trip against an in-process server using a protobuf bytes field returns the same body.
- A cancelled or expired context yields `TIMEOUT` or `CANCELLED`, not a process panic.
- A non-loopback target absent from the allowlist is `REJECTED`.
- A link-local target is rejected unless lab mode and the allowlist both permit it.
- `Descriptor` advertises kind `unary` with shape `Call` and contract version `0.1.0`.

## Tasks

- [ ] Built-in adapter implementing `port.Builtin`.
- [ ] Target policy (allowlist, loopback, link-local, metadata IP).
- [ ] Connection pool and unary invoke with a raw protobuf codec.
- [ ] Status and phase mapping.
- [ ] Unit tests for success, deadline, and policy rejection.
