# PulseForge timing and measurement model (normative)

This document defines timestamps, derived measures, overload policies, validity signals, and objective accounting for plan-driven runs. It is referenced by `contracts/plan/v0` thresholds and `contracts/evidence/v0` validity counters.

**Clocks**

| Clock | Use |
| --- | --- |
| Host **monotonic** | All per-operation timestamps and latency measures in this document |
| Wall (Unix) | **Start barrier** alignment across workers and **hard end** (`Header.hard_end_unix_nano`) only |

Monotonic timestamps are opaque `int64` nanoseconds from the recording host's steady clock (see ADR-007). They are not comparable across hosts unless validity clock-offset checks pass.

## Per-operation timestamps

Every **scheduled operation** (one unit of adapter work issued by the scheduler for a scenario) carries four monotonic timestamps on the **generator host**:

| Field | Recorded when |
| --- | --- |
| `intended` | The scheduler commits this operation to the arrival timetable (it is now counted as **scheduled**) |
| `dispatched` | The adapter host accepts the operation (credits consumed, frame queued to adapter) |
| `first_byte` | The first response byte or first inbound stream chunk for this operation |
| `completed` | The outcome is final (`SUCCESS`, error, timeout, cancel, or drop) |

`first_byte` may equal `completed` for zero-body outcomes. If no response is expected, `first_byte` is set when the adapter reports acceptance consistent with adapter contract semantics.

## Derived measures

All deltas are signed monotonic nanoseconds; negative samples indicate clock bugs and invalidate the run.

| Measure | Formula | Role |
| --- | --- | --- |
| **Scheduler lag** | `dispatched − intended` | Scheduler / queue / credit wait |
| **Operation latency** (service) | `completed − dispatched` | Adapter + in-host execution after dispatch |
| First-byte service latency | `first_byte − dispatched` | Time to first adapter byte |
| Response transfer | `completed − first_byte` | Tail read / stream drain |
| **Arrival latency** (headline) | `completed − intended` | End-to-end from scheduled commit to outcome (ADR-009) |

**Headline latency** for objectives and dashboards is **arrival latency** unless a `MetricDef.measure` explicitly names another column.

Percentiles (p50, p95, p99, …) are taken over the population named by the threshold denominator (below).

## Phases (per-operation breakdown)

Besides the four timestamps, an adapter may report where an operation's time went, as named durations in
`adapterv0.Outcome.phases_nano` (nanoseconds). The canonical names are k6-aligned and defined in
`internal/engine/opmeta` (`opmeta.Phases`, in this order):

| Phase | Time spent |
| --- | --- |
| `blocked` | Waiting for a connection or stream slot before the request could start (HTTP connection-pool wait, gRPC connection ready) |
| `dns` | Resolving the target's name for a new connection; 0 when the connection was reused |
| `connect` | TCP connect of a new connection; 0 when reused |
| `tls` | TLS handshake of a new connection; 0 when reused |
| `sending` | Writing the request (headers and body) onto the wire |
| `waiting` | Request fully written to the first response byte (TTFB) |
| `receiving` | First response byte to the last byte read |

Rules:

- An adapter reports every canonical phase that applies to its protocol, **zeros included**, so a phase's mean is
  over all requests (k6 parity). Phases that do not apply to a protocol are left out, not sent as 0.
- Protocol-specific extra names are allowed when they match `^[a-z][a-z0-9_]{0,31}$` (for example WebSocket
  `handshake`). Other names are dropped. A negative duration is recorded as 0.
- The engine keeps at most **16 distinct phase names per run** (`opmeta.MaxPhaseNames`): the 7 canonical names
  always, plus the first 9 extra names it sees. Later extra names are ignored everywhere (evidence, metrics, OTLP).
  The cap is per process: a fleet whose workers see different extras can merge more.
- Phases are adapter measurements and are informative: they need not add up to the service latency
  (`completed − dispatched`). Adapter overhead outside every phase is not attributed, and the headline arrival
  latency also holds scheduler lag.
- Phases are recorded for every operation not cut off by the hard end, the same population as the `ops.total`
  counter, so failed operations are included.

Evidence (nanosecond HDR histograms; values below the 1 µs floor are recorded as 1 µs and render as 0 ms):

| Series | Population |
| --- | --- |
| `phase_nano:<phase>` | Every operation of the run |
| `phase_nano:<phase>:<scenario>.<step>` | Operations of one step, named like the metric labels (`step_<index>` / `scenario_<index>` when the plan has no metric for them) |

The per-step key joins scenario and step with `.`, like plan metric keys: a run-total histogram is stored as
`histograms/<series>.pb`, so a series key cannot contain `/`. A per-step key longer than 252 bytes is not recorded
(the run-wide series still is). Phase histograms merge across workers like every other histogram.

**Bytes.** Built-in adapters report application-level bytes (payload plus the protocol headers they can see)
through `opmeta.AddBytes`; out-of-process adapters set `Outcome.bytes_sent` / `bytes_received`. For each direction
the engine uses the Outcome field only when `opmeta` reported 0. Counters: `bytes.sent` and `bytes.received`
(run-wide) and `bytes.<scenario>.sent` / `bytes.<scenario>.received`, recorded for the same population as phases.

## Objective accounting (ADR-010)

Percentage and rate thresholds apply to **scheduled** operations—the count of operations with a recorded `intended` timestamp in the measurement window—not to attempted-after-drop or completed-only counts.

| Counter | Definition |
| --- | --- |
| `scheduled` | Operations with `intended` in window |
| `dispatched` | Subset with `dispatched` recorded |
| `completed` | Subset with terminal `completed` |
| `dropped` | Scheduled, never dispatched (overload **Drop**) |
| `queued_max_wait_exceeded` | Removed from bounded queue without dispatch |
| `missed` | `intended` late vs arrival process target beyond tolerance |
| `timeout` | Terminal outcome `TIMEOUT` |
| `error` | Terminal adapter/engine error excluding timeout/cancel |

**Error rate** = `(timeout + error) / scheduled` (unless plan names a narrower numerator).

**Success rate** = `success / scheduled`.

When drops dominate, `attempted / scheduled` may be ≪ 1; objectives still use `scheduled` as denominator. Evidence **validity** counters explain gaps.

## Overload policies

When open-loop arrivals exceed adapter capacity, in-flight limits, or bounded queue depth, the scenario `overload_policy` applies:

### Drop

New operations at `intended` are **not dispatched**. Record `dropped` at `completed` (often `completed == intended`). Scheduled count still increments. Queue depth unchanged.

### Queue (bounded)

Operations wait in a FIFO bounded by plan/controller queue depth (default starting point **1024**). `dispatched` occurs when dequeued. If the queue is full at `intended`, behaviour matches **Drop** for that arrival and `dropped` increments. Sustained full queues raise validity **queue_saturation**.

### Abort

On overload breach (queue full, in-flight ceiling, or explicit saturation signal), the worker **stops scheduling** new operations, cancels in-flight work per adapter cancel rules, and marks the scenario **aborted**. Scheduled count is frozen at abort; partial windows are invalid unless the plan defines a short ramp-down exception.

## Validity signals (default limits)

A run is **valid** for comparative objectives only if every signal is within its limit for the steady window. Plans may tighten limits via `Threshold` rows; these are starting defaults:

| Signal | Default limit | Meaning |
| --- | --- | --- |
| `missed_arrival_rate` | **0.1%** of scheduled | Arrivals missing `intended` spacing vs model |
| `p99_scheduler_lag` | **2 ms** | 99th percentile of `dispatched − intended` |
| `generator_cpu_util` | **80%** | Host CPU of generator process |
| `in_flight_ceiling_hit` | **any** hit | Any operation rejected because `in_flight_ceiling` reached |
| `adapter_backpressure_time_fraction` | **1%** of wall run | Fraction of time credits exhausted while work pending |
| `subscription_lag_p99` | **1 s** | `AWAIT` / subscribe path: event time vs resume time |
| `clock_offset_max` | **5 ms** | Max absolute monotonic skew vs controller barrier |

Wall-clock dependence: **start barrier** and **hard end** use Unix time; all measures above use monotonic unless noted.

## Worked examples (hand reproduction)

Each example: 10 s steady window, target **1000 scheduled/s** → **10 000 scheduled** operations. Objective: `success_rate ≥ 99%` over **scheduled**. Validity: `missed_arrival_rate ≤ 0.1%`, `p99_scheduler_lag ≤ 2 ms`, no `in_flight_ceiling_hit`, `adapter_backpressure_time_fraction ≤ 1%`.

### Example A — Drop policy

System under test sustains only **700 op/s** dispatch. Policy **Drop**; queue depth 0; `in_flight_ceiling` not hit.

| Counter | Value |
| --- | ---: |
| scheduled | 10 000 |
| dispatched | 7 000 |
| dropped | 3 000 |
| completed | 7 000 |
| success | 6 965 |
| timeout | 20 |
| error | 15 |
| missed | 4 (0.04%) |
| queued_max_wait_exceeded | 0 |

Derived:

- Success rate = `6965 / 10000` = **69.65%** → objective **FAIL**.
- Missed arrival rate = `4 / 10000` = **0.04%** → validity **PASS** (≤ 0.1%).
- Scheduler lag p99 = **0.8 ms** → validity **PASS** (≤ 2 ms).
- Adapter backpressure fraction = **0.4%** → validity **PASS** (≤ 1%).
- In-flight ceiling hit = **false** → validity **PASS**.

**Verdict:** invalid for latency percentiles (3 000 silent drops); objective fails on success rate. Evidence must cite `dropped=3000` against `scheduled=10000`.

### Example B — Queue policy

Bounded queue **1024**; sustained dequeue rate **950/s**. At second 8 the queue fills; **50** arrivals dropped at enqueue; no ceiling hit.

| Counter | Value |
| --- | ---: |
| scheduled | 10 000 |
| dispatched | 9 950 |
| dropped | 50 |
| queued_max_wait_exceeded | 50 |
| completed | 9 950 |
| success | 9 900 |
| timeout | 30 |
| error | 20 |
| missed | 6 (0.06%) |

Assume scheduler lag samples for dispatched ops: p99 **1.6 ms**; backpressure **0.7%**.

- Success rate = `9900 / 10000` = **99.0%** → objective **PASS** (≥ 99%).
- Missed = **0.06%** → validity **PASS**.
- p99 scheduler lag **1.6 ms** → validity **PASS**.
- Backpressure **0.7%** → validity **PASS**.
- Ceiling hit **false** → validity **PASS**.

**Verdict:** **valid** run; objective pass. Note `dispatched/scheduled = 99.5%`; ADR-010 still denominates by `scheduled`.

### Example C — Abort policy

`in_flight_ceiling = 512` hit at second 5; policy **Abort** freezes scheduling with **4 200 scheduled** in window (remaining arrivals never receive `intended`).

| Counter | Value |
| --- | ---: |
| scheduled | 4 200 |
| dispatched | 4 100 |
| dropped | 0 |
| aborted_in_flight_cancelled | 380 |
| completed | 3 720 |
| success | 3 700 |
| timeout | 10 |
| error | 10 |
| missed | 2 (0.048% of scheduled) |
| in_flight_ceiling_hit | **true** (at 5.0 s) |

At abort: adapter backpressure fraction **2.1%** (wall); p99 scheduler lag **2.4 ms**.

- Success rate = `3700 / 4200` = **88.10%** → objective **FAIL**.
- Missed rate **0.048%** → within 0.1% alone, but **in_flight_ceiling_hit** → validity **FAIL**.
- p99 scheduler lag **2.4 ms** → validity **FAIL** (> 2 ms).
- Backpressure **2.1%** → validity **FAIL** (> 1%).

**Verdict:** **invalid**; objective fails. Partial window must not be compared to full-window benchmarks.

## Cross references

- Plan scenarios: `overload_policy`, `in_flight_ceiling`, workload model → this document.
- Evidence bundle: validity JSON mirrors signal names above.
- ADR-009 (headline = `completed − intended`), ADR-010 (scheduled denominator), ADR-011 (policies).