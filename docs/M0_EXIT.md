# Milestone 0 exit report

**M0 complete:** 2026-12-10

## Deliverables frozen

| Artifact | Version / status |
| --- | --- |
| Plan contract | v0.1 (`contracts/plan/v0`) |
| Adapter contract | v0.1 (`contracts/adapter/v0`) |
| Evidence contract | v0.1 (`contracts/evidence/v0`) |
| Worker contract | v0.1 (`contracts/worker/v0`, preparatory for M3) |
| Contracts bundle version | `contracts/VERSION` = **0.1.0** |
| Timing model | [TIMING.md](../contracts/TIMING.md), [SPEC-02](specs/SPEC-02.md) |
| Reference server + accuracy harness | [SPEC-06](specs/SPEC-06.md) |
| Language gate | [SPEC-07](specs/SPEC-07.md), [gate-decision-smoke.json](specs/gate-decision-smoke.json) |

## Engine language

**Go** for the M1 scheduler, interpreter, adapter host, and built-in adapters, per [ADR-018](adr/ADR-018.md) (**Accepted, provisional** — smoke host matrix; dedicated-host re-gate optional).

Rust prototypes remain in-tree for comparison; do not flip the decision without the formal two-host matrix in SPEC-07.

## Architecture decisions at exit

| ADR | Status | Note |
| --- | --- | --- |
| [ADR-003](adr/ADR-003.md) | **Proposed** | Unix-domain gRPC sidecar transport retained; formal sidecar gRPC overhead measurement on dedicated hosts still pending before **Accepted** |
| [ADR-006](adr/ADR-006.md) | **Accepted** | CEL subset via `cel-go`; 258 expression vectors green in CI |
| [ADR-018](adr/ADR-018.md) | **Accepted (provisional)** | Go selected on smoke gate (1 of 3 Rust wins) |

## CI and quality gates

- Proto compile, unit tests, conformance, and lint run on every PR ([SPEC-01](specs/SPEC-01.md)).
- **Accuracy harness green** in CI (`bench/accuracy` vs `refserver`).
- Language gate (`make gate`) wired with `continue-on-error: true` until dedicated hosts are available; results committed under `prototypes/gate/results/` and summarized in ADR-018.

## Name and repository

- Name availability recorded in [NAME_CHECK.md](NAME_CHECK.md) (2026-12-10).
- Canonical repository: [github.com/dipjyotimetia/pulseforge](https://github.com/dipjyotimetia/pulseforge) (`main` published 2026-12-10, Australia/Sydney).

## Milestone sequencing

- **M1 may start** — detailed specs [SPEC-08](specs/SPEC-08.md)–[SPEC-16](specs/SPEC-16.md) are normative for implementation.
- **Do not start M3 before M2 acceptance** (distributed worker/correlator work depends on M2 adapters and correlation).

## M1 critical path

```
SPEC-08 (compiler)  ─┐
SPEC-10 (scheduler) ─┼─► SPEC-11 (adapter host) ─► SPEC-12 ∥ SPEC-13
SPEC-09 (interpreter)┘                                      │
                                                              ▼
                                    SPEC-14 ∥ SPEC-15 ∥ SPEC-16 (verdicts / data / CLI)
```

## Later slice

SPEC-22, SPEC-23, and SPEC-25 were still stubs when the first distributed slice landed. That slice follows `contracts/worker/v0/worker.proto` and ADR-017: a controller, fenced leases, `cmd/pulseforge-worker`, and a Kubernetes manifest provisioner. It does not implement the M2 correlator, gRPC or Kafka adapters, or SPEC-26 authorization.