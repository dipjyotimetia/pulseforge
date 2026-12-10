# SPEC-20: Adapter SDK and conformance kit

**Milestone:** M2  
**Depends on:** SPEC-04, SPEC-19  
**Decisions:** ADR-008

## Scope

A Go **SDK** that hosts an adapter behind adapter contract v0, and a **conformance kit** that any adapter server (built-in echo, Kafka sidecar, third-party) can run in CI. The SDK owns credit accounting, cancellation, sessions, and the Execute bidi stream. The handler owns one operation at a time.

## Interfaces

Package `adapter-sdk/go` (Go import `github.com/dipjyotimetia/pulseforge/adapter-sdk/go`):

```text
type Handler interface {
    Describe(ctx) (*AdapterDescriptor, error)
    Validate(ctx, *ValidateRequest) (*ValidateResponse, error)
    Prepare(ctx, *PrepareRequest) (*PrepareResponse, error)
    Execute(ctx, *Operation) (*Outcome, error)
    Shutdown(ctx, *ShutdownRequest) (*ShutdownResponse, error)
}

func Serve(ctx, net.Listener, Handler) error
```

`Execute` on the handler is invoked only when a credit is available. The SDK applies cancel frames to the handler context. Default credit window is 256. Stats frames go out about once per second while the stream is open.

`Subscribe` may be left unimplemented (the SDK returns `codes.Unimplemented`). Sessions answer `SessionReady` on open and `SessionPong` on ping.

Package `conformance/adapterkit`:

```text
type Case struct {
    Kind    string
    Payload []byte
    Check   func(*Outcome) error
}

func Run(ctx, *grpc.ClientConn, []Case) error
```

`Run` performs Describe → Validate(kind `step` must fail) → Prepare(`config["ready"]="1"`) → Execute each case inside a credit window → Shutdown, and Shutdown a second time.

## Behaviour

- The handler must not see stream framing. It returns one `Outcome`.
- If the handler returns a nil outcome and a nil error, the SDK synthesises `ERROR`.
- If the handler context is cancelled, the SDK reports `CANCELLED` when the handler returns `context.Canceled`.
- Kind `step` is not special-cased inside the SDK; `Validate` is the handler's job. The kit requires that `Validate` rejects `step`.
- `Serve` returns when the listener closes or `ctx` is cancelled, after `Shutdown` on the handler.

## Acceptance

- A handler that echoes the payload passes `conformance/adapterkit.Run` over an in-memory listener.
- The existing echo server passes the same kit for kind `echo`.
- Cancelling an in-flight handler context yields `CANCELLED` on the outcome.
- Two `Shutdown` calls do not return an error.

## Tasks

- [ ] SDK server with credits, cancel, sessions, and Execute.
- [ ] Conformance kit `Run`.
- [ ] Tests against a tiny echo handler and `adapters/echo/go/echo`.
