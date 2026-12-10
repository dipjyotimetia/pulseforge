# SPEC-09: Interpreter and session runtime

**Milestone:** M1  
**Depends on:** SPEC-03, SPEC-11  
**Engine:** Go ([ADR-018](../adr/ADR-018.md) provisional)

## Scope

Execute **Plan step streams** for one **session** at a time on a dedicated **executor thread** (goroutine with pinned scheduling where available). The interpreter is the only component that may advance the program counter, manipulate registers/captures, and invoke the adapter through **AdapterPort** (SPEC-11).

## Interfaces

| Type | Contract |
| --- | --- |
| `Session` | Preallocated slot: registers, capture arena, fork stack, await handles, adapter session handles |
| `Executor` | Owns one or more sessions; runs the opcode dispatcher loop |
| `AdapterPort` | Sole gateway to adapters: `Prepare`, `Execute` frames, stream ops, `Teardown` |

No HTTP, gRPC, or socket clients in this package (enforced by `go:build` import guards or `depguard`).

## Behaviour

### Opcode coverage

Implement all Plan v0 opcodes: `OP`, `AWAIT_REG`, `BIND`, `AWAIT`, stream ops, `SET`, jumps, `LOOP`, `FORK`/`JOIN`, `PAUSE`, `ASSERT`, `TXN_*`, `END`.

### Session storage

- Sessions **preallocated** from a pool sized by scenario `Capabilities`.
- Freelist reuse on scenario end; no heap alloc for session struct after warm-up.
- **Capture arena** with hard byte limit; overflow → scenario error status, not process OOM.

### Suspension

Yield to scheduler on:

- `OP` / adapter calls that need credit or I/O completion
- `AWAIT` / `AWAIT_REG` pending correlator (in-process stub until SPEC-18; synchronous fake for M1 unit tests)
- `PAUSE` think time

Resume with preserved PC and stack.

### Fork / join

`FORK` spawns child sessions sharing read-only plan tables; `JOIN` waits for children with defined error propagation (first failure optional abort per plan flag).

### Cancellation

Honour cancellation at **run**, **scenario**, and **step** granularity within **2 seconds** at full calibrated load (SPEC-10 reference rate). In-flight adapter work receives deadline + grace from adapter host.

### Expressions

Evaluate CEL subset between opcodes with step budget from ADR-006; abort scenario on budget exceeded.

## Acceptance

- **Table-driven tests** against a **fake AdapterPort** and **virtual clock** cover every opcode and edge case (jump, loop bound, fork failure, await timeout).
- **Alloc benchmark:** zero heap allocations on the opcode hot path after warm-up (`testing.AllocsPerRun`).
- **One-hour soak** test: flat RSS ±5% on reference host with looping scenario and fake adapter.
- Import boundary test fails if `net/http` or gRPC imported from interpreter package.

## Tasks

- [ ] Session layout and pool + freelist.
- [ ] Opcode dispatcher with source-map panic translation.
- [ ] Template renderer using compile-time split spans.
- [ ] Expression evaluator hook-up to Plan expression table.
- [ ] Fork/join tree and join error policy.
- [ ] Cancellation wiring to executor and adapter port.
- [ ] Fake adapter + virtual clock test harness.