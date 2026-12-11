# Adapter contract v0 — lifecycle and flow control

**Contract version:** 0.1.0

## Lifecycle order

On a single adapter instance the host MUST drive RPCs in this order:

1. **Describe** — discover kinds, session model, and limits before planning.
2. **Validate** — optional dry-run of payloads and kind declarations.
3. **Prepare** — one-time setup; **secrets appear only in PrepareRequest** and MUST NOT be sent on Execute, Sessions, or Subscribe.
4. **Sessions** (if `session_model` requires it) — open sessions before ops that need them.
5. **Execute** — bidirectional stream of operations until the scenario ends.
6. **Subscribe** — optional push/event channels, may run concurrent with Execute when the descriptor allows.
7. **Shutdown** — graceful teardown after all streams complete or on fault.

Reverse order on teardown: close Subscribe → close Execute → close Sessions → Shutdown.

**Restart.** When a sidecar process dies, the host starts a new one, calls
Describe, then replays the run's last **Prepare** and reopens every live
session before it sends another operation, so each process still sees
Prepare exactly once and needs no persistent state to survive a restart.

## Credits

The host issues **Credit** frames on `Execute` to bound in-flight work. An adapter MUST NOT dispatch more concurrent operations than the sum of unspent credits minus completed outcomes. The v0 host sends its whole window (256 by default, a host setting) when the stream opens, then one credit for each outcome it receives. Adapters MAY advertise a preferred window in `limits` (`credit_window`); the v0 host does not read it. The Go SDK echoes each Credit back on `OutcomeFrame`, which the host ignores.

## Cancel bound

**Cancel** carries `op_id` and optional `cancel_bound`. When `cancel_bound` is non-zero, the adapter MUST only cancel operations whose `op_id` is less than or equal to `cancel_bound`, preserving newer work.

## Deadline and grace

Each **Operation** carries `deadline_mono_nano` on the host clock. Despite the field name, the host clock reads as **Unix nanoseconds** (it starts at the wall time and advances monotonically), so an adapter can treat the deadline as an absolute wall-clock time, as the Go SDK does. Zero means no deadline. After the deadline, the adapter SHOULD abort the in-flight call and emit **TIMEOUT** (or **CANCELLED** if a matching Cancel arrived). Implementations MAY apply a small grace interval for flush; grace MUST be advertised in `limits` (`deadline_grace_nano`).

## Liveness

While **Execute** is open, the adapter SHOULD emit **AdapterStats** on `OutcomeFrame` at least every `stats_interval_nano` (descriptor limit, default 1s; the Go SDK sends them every second). A host MAY mark an adapter failed after **three consecutive** missing stats intervals while ops are outstanding. The v0 host does not enforce this yet: it detects a dead sidecar by its process exiting or its stream breaking, and restarts it (see Restart).

## Outcome times

`dispatched_mono_nano`, `first_byte_mono_nano` and `completed_mono_nano` may be taken on the adapter's own clock. When they fall outside the host's own send and receive times for the operation, the host shifts them into that window, keeping their spacing, so an adapter on a different clock still reports correct latency phases.

## Reserved kind `step`

The operation kind name `step` is reserved for built-in engine drivers (ADR-008). Sidecar adapters MUST NOT register it in **Describe**.