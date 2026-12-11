# SPEC-28: Pub/Sub, gRPC streaming and WebSocket adapters

**Milestone:** M4  
**Depends on:** SPEC-17, SPEC-20  
**Decisions:** ADR-008

## Scope

Three built-in adapters, each implementing `port.Builtin`, contract version `0.1.0`:

| Package | Name | Kinds | Shape |
| --- | --- | --- | --- |
| `internal/adapters/pubsub` | `pubsub` | `publish`, `pull` | Call |
| `internal/adapters/grpcstream` | `grpcstream` | `bidi` | Stream |
| `internal/adapters/ws` | `websocket` | `websocket` | Call |

None of them register kind `step`.

## Interfaces

**Pub/Sub.** In-memory `Broker` with topics. Payload `{"topic","body","group"}`. `publish` appends the body. `pull` returns the next message for `group` (independent cursors per group). Empty topic is `REJECTED`. `Prepare` may receive `broker` only in-process via `SetBroker`; the default broker is process-local to the adapter.

**gRPC streaming.** Payload `{"target","method","messages":["..."]}`. `messages` are UTF-8 frames. The client opens a bidi stream with the raw codec used by the unary adapter (bytes in, bytes out) and exchanges each message for one response frame. `method` defaults to `/pulseforge.stream.v0.Echo/Talk`. Allowlist matches SPEC-17: loopback allowed, other hosts must be in `allow_hosts`. A test server in the package registers a hand-written `grpc.ServiceDesc` (no new `.proto` file) that echoes each client frame.

**WebSocket.** Payload `{"url","message"}`. Dial with `github.com/coder/websocket`, write `message`, read one frame, close. Loopback URLs allowed; other hosts must be in `allow_hosts`. Link-local hosts are rejected.

## Behaviour

- Success outcomes use `OK` and `captures_json` carrying the response body.
- Dial and read errors map to `ERROR`. Context deadline maps to `TIMEOUT`.
- Policy rejection maps to `REJECTED`.
- `Shutdown` closes idle connections and websocket dials.

## Acceptance

- Publish then pull on one broker returns the same body; a second group has its own cursor.
- Bidi echo against the in-process service returns each sent frame.
- A non-loopback websocket URL not on the allowlist is `REJECTED`.
- A loopback websocket server receives the message and the adapter returns the reply.

## Tasks

- [ ] Pub/Sub broker and adapter.
- [ ] Hand-written gRPC echo stream and client adapter.
- [ ] WebSocket adapter using coder/websocket.
- [ ] Tests for each acceptance case.
