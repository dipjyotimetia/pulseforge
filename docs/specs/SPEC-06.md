# SPEC-06: Reference server and accuracy harness

**Milestone:** M0
**Depends on:** SPEC-02

## Scope

Ground-truth latency source and tooling that proves generator accuracy vs competitors.

## Interfaces

- `refserver` binary (`cmd/refserver`) — HTTP+gRPC control API; scripted latency (fixed, bimodal, heavy-tailed), stalls, resets, slow bodies, error rates
- `bench/accuracy` — compares generator percentiles to refserver ground truth
- `bench/compare` — matched Vegeta/wrk2/Goose/k6 runs (black box)

## Behaviour

refserver logs service times as truth. Accuracy harness must flag a broken generator that omits stalled requests. Compare scripts publish throughput, CPU, memory, error rate. CI runs on a documented host class with five-run stability check.

## Acceptance

- Harness detects planted broken generator.
- Compare scripts runnable locally and in CI.
- No AGPL competitor source used (ADR-020).

## Tasks

- [x] Implement refserver behaviours.
- [x] Build accuracy benchmark.
- [x] Add compare wrappers.
- [x] Wire CI job on fixed runner label.

