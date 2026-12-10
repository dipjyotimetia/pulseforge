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

## Credits

The host issues **Credit** frames on `Execute` (and mirrored on `OutcomeFrame`) to bound in-flight work. An adapter MUST NOT dispatch more concurrent operations than the sum of unspent credits minus completed outcomes. Default starting window is implementation-defined but SHOULD be documented in `limits` (e.g. `credit_window`).

## Cancel bound

**Cancel** carries `op_id` and optional `cancel_bound`. When `cancel_bound` is non-zero, the adapter MUST only cancel operations whose `op_id` is less than or equal to `cancel_bound`, preserving newer work.

## Deadline and grace

Each **Operation** carries `deadline_mono_nano` on the host monotonic clock. After the deadline, the adapter SHOULD abort the in-flight call and emit **TIMEOUT** (or **CANCELLED** if a matching Cancel arrived). Implementations MAY apply a small grace interval for flush; grace MUST be advertised in `limits` (`deadline_grace_nano`).

## Liveness

While **Execute** is open, the adapter MUST emit **AdapterStats** on `OutcomeFrame` at least every `stats_interval_nano` (descriptor limit, default 1s). If the host receives **three consecutive** missing stats intervals while ops are outstanding, it MAY mark the adapter failed and reset the session.

## Reserved kind `step`

The operation kind name `step` is reserved for built-in engine drivers (ADR-008). Sidecar adapters MUST NOT register it in **Describe**.