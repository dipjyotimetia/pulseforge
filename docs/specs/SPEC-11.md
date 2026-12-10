# SPEC-11: Adapter host

**Milestone:** M1  
**Depends on:** SPEC-04, SPEC-09  
**Engine:** Go ([ADR-018](../adr/ADR-018.md) provisional)

## Scope

Sit **between the interpreter (AdapterPort)** and concrete adapters — **built-in** (in-process) or **sidecar** (child process or Unix socket). Enforce sessions, credits, deadlines, and backpressure so the scheduler lag budget is not spent in adapter I/O.

## Interfaces

| Surface | Role |
| --- | --- |
| `AdapterPort` | Interpreter-facing API (SPEC-09) |
| Built-in registry | Register in-process adapters by kind + digest |
| Sidecar supervisor | Spawn, health, restart policy |
| `adapters.lock` | Pinned adapter id → binary digest for reproducibility |

Transport default: gRPC over Unix domain socket ([ADR-003](../adr/ADR-003.md), Proposed).

## Behaviour

### Process model

- Sidecar: one child per adapter definition, or shared socket path per executor policy.
- **One `Execute` stream per executor per adapter** (no multiplexing that blurs credit accounting).

### Credits and batching

- Credit window (default 256) replenished on completion; interpreter blocks when exhausted.
- Optional frame batching under credit cap without reordering.

### Timestamps

Record engine **bracket timestamps** (queue, send, complete) using monotonic clock for phase metrics.

### Deadlines

Operation deadline + configured **grace**; late completions → timeout status to interpreter.

### Liveness and failure

- Periodic stats RPC or heartbeat; mark adapter **unhealthy** on miss.
- **One automatic restart** per run; second failure → adapter **invalid** for remainder of run.

### Secrets

Secret material only in **`Prepare`** path; never logged or written to evidence.

## Acceptance

- **Echo sidecar** sustains SPEC-07 reference **ops/s** without scheduler lag regression vs in-process echo.
- **Kill mid-run** → deterministic partial statuses and run **invalid** or scenario fail per policy.
- **Stop reading** on Execute stream → backpressure propagates; timing thread does not hang.
- Built-in and sidecar adapters share identical AdapterPort semantics in conformance tests.

## Tasks

- [ ] AdapterPort interface and in-process shim.
- [ ] Unix socket gRPC client per executor stream.
- [ ] Credit accounting and batching.
- [ ] Sidecar supervisor (start, watchdog, single restart).
- [ ] Overhead metrics exported to recorder (SPEC-13).
- [ ] Fault injection tests (kill, stall, stop-reading).