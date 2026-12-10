# SPEC-07: Engine language gate

**Milestone:** M0
**Depends on:** SPEC-03, SPEC-04, SPEC-06

## Scope

Choose Go or Rust for the hot-path engine via measured prototypes.

## Interfaces

- `prototypes/go` and `prototypes/rust` throwaway schedulers
- Open-loop constant + Poisson, HTTP/1.1 keep-alive, bounded in-flight Drop policy, per-thread HDR, deadline cancel
- Echo sidecar over Unix socket at 1k/10k/50k ops/s

## Behaviour

Run on two 8-vCPU dedicated hosts, pinned threads, five runs each. Apply ADR-018 gate. Record sidecar overhead vs 2 ms p99 scheduler-lag target; inform ADR-003.

## Acceptance

- Raw benchmark tables committed to `docs/adr/ADR-018.md` (or annex).
- ADR-018 and ADR-003 updated to Accepted with decision.
- Makefile `gate` target invoked in CI (may allow soft fail until prototypes land).

## Tasks

- [x] Implement Go prototype.
- [x] Implement Rust prototype.
- [x] Run benchmark matrix (smoke on CI VM; formal dedicated hosts pending — see [SPEC-07-RESULTS](SPEC-07-RESULTS.md)).
- [x] Publish decision ADR updates.

