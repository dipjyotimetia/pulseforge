# SPEC-13: Recorder and validity signals

**Milestone:** M1  
**Depends on:** SPEC-02, SPEC-05, SPEC-09, SPEC-10  
**Engine:** Go ([ADR-018](../adr/ADR-018.md) provisional)

## Scope

Per-executor **recording** of timings and counters, periodic **snapshots** for merge, and **generator-side validity signals** that explain whether observed load was trustworthy.

## Interfaces

| Surface | Role |
| --- | --- |
| `Recorder` | One per executor; lock-free hot path where possible |
| Snapshot protocol | Interval and run-total sets exchanged with control thread |
| Metric catalogue | Dense ids from Plan `Metrics` + SPEC-02 standard signals |

Evidence protobuf mapping defined in SPEC-05; this spec covers **collection** only.

## Behaviour

### Metric storage

- **Dense metric ids** from plan tables; no string lookup on hot path.
- Two logical sets: **interval** (since last swap) and **run total**.
- **1 s swap** of interval buffers on executor; merge on **control thread** into run-wide aggregates.

### Histograms

HDR or equivalent for latency phases; counters for errors and policy events.

### Validity signals

At minimum:

- Missed arrivals by cause (from scheduler)
- Scheduler lag (intended vs actual dispatch)
- CPU time (executor process)
- Queue depths (scheduler → executor)
- Credit starvation (adapter host)
- Socket errors (sidecar / HTTP)
- FD and ephemeral **port** pressure

**Cardinality** for custom metric labels enforced at **compile** time (SPEC-08); runtime rejects unknown label sets in debug builds.

## Acceptance

- **8-executor merge** produces identical totals to single-threaded recorder golden run.
- **Recording overhead** published in `bench/recorder` (ns/op and % of SPEC-07 budget).
- Each validity signal has an **induced test** that trips it (stall inject, drop policy, credit zero, etc.).
- Snapshot merge is race-free under `-race`.

## Tasks

- [ ] HDR wrapper aligned with evidence schema.
- [ ] Counter and gauge facades.
- [ ] Interval swap + control-thread merge.
- [ ] Samplers for CPU, queues, credits, fds.
- [ ] Overhead benchmark + merge equivalence tests.