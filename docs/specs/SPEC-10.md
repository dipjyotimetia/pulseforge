# SPEC-10: Scheduler and overload policies

**Milestone:** M1  
**Depends on:** SPEC-02, SPEC-03  
**Engine:** Go ([ADR-018](../adr/ADR-018.md) provisional)

## Scope

For **one shard** of a scenario mix, generate **intended arrival times** and dispatch work to per-executor bounded queues without running interpreter logic. Closed-model **think time** and open-model **arrival processes** share the same timing thread.

## Interfaces

| Component | Role |
| --- | --- |
| `ArrivalSource` | Pure function of `(plan, seed, shard_id, arrival_index) → intended_time` |
| Timing thread | Monotonic clock loop; releases arrivals into executor queues |
| Per-executor queues | Fixed capacity; backpressure to overload policy |

ArrivalSource MUST be deterministic and replayable given plan digest + seed + shard.

## Behaviour

### Load models

- **Open:** constant or ramping **VUs**; constant, ramping, or **Poisson** arrival rate; multi-scenario **mix** with weights.
- **Closed:** pacing with think time derived from plan `PAUSE` or scenario pacing descriptor.

### Time semantics

- Deadlines use **absolute monotonic** timestamps ([SPEC-02](SPEC-02.md)).
- When OS timer resolution is coarse, **batch release** of due arrivals in one wakeup without violating ordering.

### Overload policies

Per scenario `OverloadPolicy` ([ADR-011](../adr/ADR-011.md)):

- **Drop** — skip arrival, record missed-arrival cause.
- **Queue** — block timing thread up to queue cap then Drop.
- **Abort** — signal run controller to wind down.

### Missed arrivals

Every skip records **cause** (queue full, drop policy, past end time, executor stalled) for validity signals (SPEC-13).

## Acceptance

- **Accounting invariants** over **10M** synthetic arrivals with injected executor stalls (no double dispatch, no lost index).
- **Inter-arrival goodness-of-fit** tests at 100 / 10k / 50k events/s (Poisson and constant) within documented tolerance.
- **p99 scheduler lag** &lt; **2 ms** at **80%** of calibrated sustainable rate on reference host (same class as SPEC-07 matrix).
- Simulation tests run without real network adapters.

## Tasks

- [ ] ArrivalSource implementations (constant, ramp, Poisson, mix).
- [ ] Shard sequence indexing and seed derivation.
- [ ] Timing-thread loop with batched release.
- [ ] Per-executor bounded queues and handoff to interpreter.
- [ ] Drop / Queue / Abort policies.
- [ ] Closed-model pacing integration.
- [ ] Discrete-event simulation tests + scheduler lag benchmark.