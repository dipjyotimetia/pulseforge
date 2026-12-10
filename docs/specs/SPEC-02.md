# SPEC-02: Timing model

**Milestone:** M0
**Depends on:** SPEC-01

## Scope

Normative definition of timestamps, latency measures, overload handling, and validity signals used by contracts and evidence.

## Interfaces

- `contracts/TIMING.md` (markdown normative)
- Cross-links from Plan thresholds and Evidence validity counters

## Behaviour

Four monotonic timestamps per operation: intended, dispatched, first-byte, completed. Measures: scheduler lag, operation latency, arrival latency; **headline** = intended→completed (ADR-009). Overload policies Drop/Queue/Abort with thresholds over **scheduled** ops (ADR-010). Default validity limits: missed-arrival 0.1%, p99 scheduler lag 2 ms, generator CPU 80%, in-flight ceiling, adapter backpressure 1%, subscription lag 1 s, clock offset 5 ms. Worked examples for each overload policy with all counters filled for hand reproduction.

## Acceptance

- TIMING.md reviewed against SPEC-03/04/05 drafts.
- Three worked overload examples independently verified.
- No code required; doc-only spec.

## Tasks

- [ ] Draft metric catalogue.
- [ ] Write overload examples.
- [ ] Align validity default table with architecture.md.
- [ ] Cross-review with evidence proto draft.

