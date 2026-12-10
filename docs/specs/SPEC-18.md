# SPEC-18: Correlation engine

**Milestone:** M2  
**Depends on:** SPEC-09, SPEC-16  
**Decisions:** ADR-016

## Scope

Replace the per-session mailbox stub with a **process-wide correlation engine**. Plan `AWAIT_REG` / `AWAIT` keys, computed in the interpreter, are registered here. Subscribe adapters (Kafka and later streams) deliver events by the same key. The engine wakes the waiting session.

The M1 `interp.MemoryCorrelator` stays as the interpreter unit-test double. Production runs use this package. The engine must not import the interpreter (the interpreter already defines the `Register` / `Await` shape; this package matches that shape and adds delivery).

## Interfaces

```text
Register(key)
Deliver(key, payload) (accepted bool)
Await(ctx, key, timeout) (payload, error)
Stats() Counters
```

`Await` returns a timeout error when the wait expires with no payload, and returns `ctx.Err()` when the context ends. A non-positive timeout expires immediately if nothing is queued.

`Deliver` may run before `Await`. Payloads queue FIFO per key. Two waiters on one key receive two deliveries in order. A delivery with an empty key is rejected.

## Behaviour

- Keys are opaque strings produced by the plan. The engine does not parse them.
- Duplicate accounting: every accepted `Deliver` increments `delivered`. A second payload for a key that already has an unconsumed payload is still queued (journeys can emit more than once) and increments `delivered`.
- `matched` counts payloads handed to `Await`. `expired` counts waits that time out. `rejected` counts empty keys.
- Late registration is legal: `Deliver` before `Register` still queues the payload. `Register` is recorded for diagnostics (`registered`).
- `Shard(key, n)` returns a stable partition in `[0, n)` (FNV-64a) for the M3 correlator role. `n <= 1` returns 0.
- Waiters are removed on timeout and on context cancellation so a later delivery does not block forever on a dead waiter.
- Payloads passed to waiters are copies. Callers may reuse their buffer.

## Acceptance

- Deliver-then-await and await-then-deliver both return the same bytes.
- Two deliveries and two waiters preserve order.
- Timeout does not consume a payload that arrives afterwards for a new waiter.
- Context cancellation unblocks `Await`.
- Empty key is rejected and counted.
- `Shard` is stable for a key and spreads distinct keys across more than one partition when `n` is 8.

## Tasks

- [ ] FIFO mailbox with late delivery.
- [ ] Timeout and cancellation removal of waiters.
- [ ] Counters and partition helper.
- [ ] Table-driven tests for the acceptance cases.
