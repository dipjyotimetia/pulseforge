# SPEC-32: Driver mode

**Milestone:** M6  
**Depends on:** SPEC-04, SPEC-20  
**Decisions:** ADR-008

## Scope

Driver mode is the reserved adapter kind `step`. A built-in driver invokes a caller-supplied handler for one named step. Network adapters must not advertise `step`.

## Interfaces

Package `internal/adapters/driver`. Implements `port.Builtin`.

```text
Handler func(ctx context.Context, name, input string) (output string, error)
New(h Handler) *Adapter
```

Payload JSON `{"name","input"}`. `name` is required. Success stores `output` in `captures_json`. Handler error → `ERROR`. Unknown kind → `REJECTED`. Nil handler → `Prepare` returns an error.

Descriptor name `driver`, contract `0.1.0`, single kind `step` with shape `Call`.

## Behaviour

- The handler runs under the execute context, so cancellation is visible to the handler.
- The package does not import HTTP or gRPC clients.
- A test in this package inspects the HTTP and gRPC unary descriptors (those packages) and fails if either lists kind `step`.

## Acceptance

- A handler that echoes `name:input` is returned on a `step` call.
- Missing name is `REJECTED`.
- HTTP and gRPC descriptors do not contain `step`.

## Tasks

- [ ] Driver adapter.
- [ ] Guard test against network adapter descriptors.
