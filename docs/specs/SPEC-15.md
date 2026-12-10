# SPEC-15: Data sources, secrets and lifecycle hooks

**Milestone:** M1  
**Depends on:** SPEC-03, SPEC-08  
**Engine:** Go ([ADR-018](../adr/ADR-018.md) provisional)

## Scope

**Test data**, **credentials by reference**, and **lifecycle hooks** that run outside the hot path but feed the interpreter and adapters at session boundaries.

## Interfaces

| Surface | Role |
| --- | --- |
| Plan `DataSources` table | Declares CSV, JSONL, generators, refresh policy |
| `secret://provider/name` | URI resolved at Prepare only |
| Hooks | `setup`, `teardown`, `session_init` (compiled to plan metadata or host callbacks) |

Compiler (SPEC-08) validates data source declarations; runtime lives in worker/CLI embed.

## Behaviour

### Data sources

- Formats: **CSV**, **JSONL**, programmatic **generators**.
- Selection: **sequential**, **random**, **unique** (global uniqueness for ids).
- **Shard partition:** row/key assignment by `(shard_id, shard_count)` without cross-shard coordination.
- **Shared refresh:** periodic reload for shared tables; session-local views for per-session rows.

### Secrets

- Resolved through provider plugins (env, file mount, CI secret store).
- Materialized only in **Prepare**; scrubbed from logs and evidence; never written to Plan on disk.

### Traffic marking

Default **synthetic-traffic** header/marker on adapter calls unless plan opts out (for customer filtering).

### Idempotency

Optional idempotency key from **run id + arrival index** for safe retries on idempotent APIs.

### Hooks

- `setup` before scenarios start; `teardown` after run or **abort** (must still run).
- `session_init` before first step of each session.

## Acceptance

- **Unique** selector never repeats values across **8 shards** in simulation test.
- **Leak scan** test: grep heap dumps / logs after run finds no secret literals from providers.
- **Teardown** runs after user-triggered abort within cancellation budget (SPEC-09).

## Tasks

- [ ] CSV and JSONL readers with shard partitioning.
- [ ] Sequential / random / unique selectors.
- [ ] Shared refresh coordinator.
- [ ] Secret providers + redaction.
- [ ] Hook runner integrated with run lifecycle.
- [ ] Leak scan automation in CI.