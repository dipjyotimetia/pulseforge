# SPEC-04: Adapter contract v0

**Milestone:** M0
**Depends on:** SPEC-02

## Scope

Lifecycle and framing for built-in and sidecar adapters executing plan operations.

## Interfaces

- `contracts/adapter/v0/adapter.proto` — `Describe`, `Validate`, `Prepare`, `Sessions`, `Execute`, `Subscribe`, `Shutdown`
- `ExecuteFrame` / `OutcomeFrame` with credits, cancel, stats
- Status taxonomy; reserved kind `step` (ADR-008)

## Behaviour

Credit window default 256 in-flight credits per session (tunable). Deadline plus grace on Execute. Liveness: abort if three consecutive stats intervals missed. Paper designs for Kafka produce/consume, gRPC stream, Temporal workflow validated against schema.

## Acceptance

- Echo adapter implementations in Go, Rust, and one third language.
- Scripted AdapterHost interoperability test passes all echoes.
- Paper designs reviewed without implementation.
- Contract version **0.1** published.

## Tasks

- [ ] Write adapter.proto and status enums.
- [ ] Build echo adapters.
- [ ] Host interoperability script.
- [ ] Document paper designs.

