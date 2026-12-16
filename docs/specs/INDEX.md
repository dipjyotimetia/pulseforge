# Specification index

> **Design history.** These specs record how Typhon was first designed and
> built. They are kept for context; contributors do not need to follow them.
> Current behaviour is in the [user guide](../guide.md).

Thirty-four specs across six milestones. SPEC-22 through SPEC-34 are detailed for implementation.

| Spec | Title | Milestone | Depends on | Decisions |
| --- | --- | --- | --- | --- |
| [SPEC-01](SPEC-01.md) | Scope, users and governance | M0 | — | ADR-001, ADR-019, ADR-020 |
| [SPEC-02](SPEC-02.md) | Timing and measurement model | M0 | SPEC-01 | ADR-007, ADR-009 |
| [SPEC-03](SPEC-03.md) | Plan contract v0 | M0 | SPEC-02 | ADR-002, ADR-005, ADR-006, ADR-010 |
| [SPEC-04](SPEC-04.md) | Adapter contract v0 | M0 | SPEC-02 | ADR-003, ADR-004, ADR-008, ADR-014 |
| [SPEC-05](SPEC-05.md) | Evidence contract v0 | M0 | SPEC-02, SPEC-03 | ADR-004, ADR-009, ADR-012 |
| [SPEC-06](SPEC-06.md) | Reference server and accuracy harness | M0 | SPEC-02 | ADR-015, ADR-020 |
| [SPEC-07](SPEC-07.md) | Language prototypes, sidecar overhead and the gate | M0 | SPEC-03, SPEC-04, SPEC-06 | ADR-003, ADR-018 |
| [SPEC-08](SPEC-08.md) | YAML compiler and static validation | M1 | SPEC-03 | ADR-002, ADR-005, ADR-006 |
| [SPEC-09](SPEC-09.md) | Interpreter and session runtime | M1 | SPEC-03, SPEC-11 | ADR-006, ADR-016 |
| [SPEC-10](SPEC-10.md) | Scheduler and overload policies | M1 | SPEC-02, SPEC-03 | ADR-011 |
| [SPEC-11](SPEC-11.md) | Adapter host | M1 | SPEC-04, SPEC-09 | ADR-003, ADR-014 |
| [SPEC-12](SPEC-12.md) | Built-in HTTP adapter | M1 | SPEC-04, SPEC-11 | ADR-014 |
| [SPEC-13](SPEC-13.md) | Recorder and validity signals | M1 | SPEC-02, SPEC-05, SPEC-09, SPEC-10 | ADR-013 |
| [SPEC-14](SPEC-14.md) | Verdicts, evidence writer and reports | M1 | SPEC-03, SPEC-05, SPEC-13 | ADR-010, ADR-012 |
| [SPEC-15](SPEC-15.md) | Data sources, secrets and lifecycle hooks | M1 | SPEC-03, SPEC-08 | ADR-019 |
| [SPEC-16](SPEC-16.md) | CLI and debug run | M1 | SPEC-08–SPEC-15 | ADR-015, ADR-019 |
| [SPEC-17](SPEC-17.md) | Built-in gRPC unary adapter | M2 | SPEC-11, SPEC-16 | ADR-014 |
| [SPEC-18](SPEC-18.md) | Correlation engine | M2 | SPEC-09, SPEC-16 | ADR-016 |
| [SPEC-19](SPEC-19.md) | Kafka sidecar adapter | M2 | SPEC-04, SPEC-11, SPEC-18 | ADR-003 |
| [SPEC-20](SPEC-20.md) | Adapter SDK and conformance kit | M2 | SPEC-04, SPEC-19 | ADR-008 |
| [SPEC-21](SPEC-21.md) | OpenTelemetry export and trace propagation | M2 | SPEC-13, SPEC-16 | — |
| [SPEC-22](SPEC-22.md) | Worker contract and run manager | M3 | SPEC-05, SPEC-16 | ADR-004, ADR-017 |
| [SPEC-23](SPEC-23.md) | Leases, fencing and failure policy | M3 | SPEC-22 | ADR-017 |
| [SPEC-24](SPEC-24.md) | Partitioning and the correlator role | M3 | SPEC-18, SPEC-22 | ADR-016, ADR-017 |
| [SPEC-25](SPEC-25.md) | Kubernetes provisioner and calibration | M3 | SPEC-22, SPEC-23 | — |
| [SPEC-26](SPEC-26.md) | Authorisation, identity and limits | M3 | SPEC-16, SPEC-22 | ADR-019 |
| [SPEC-27](SPEC-27.md) | Temporal adapter | M4 | SPEC-20 | — |
| [SPEC-28](SPEC-28.md) | Pub/Sub, gRPC streaming and WebSocket adapters | M4 | SPEC-17, SPEC-20 | ADR-008 |
| [SPEC-29](SPEC-29.md) | Run history and statistical comparison | M5 | SPEC-05, SPEC-16 | — |
| [SPEC-30](SPEC-30.md) | Capacity discovery | M5 | SPEC-10, SPEC-14, SPEC-29 | — |
| [SPEC-31](SPEC-31.md) | SDK builders and digest parity | M6 | SPEC-03, SPEC-08 | ADR-005 |
| [SPEC-32](SPEC-32.md) | Driver mode | M6 | SPEC-04, SPEC-20 | ADR-008 |
| [SPEC-33](SPEC-33.md) | Importers | M6 | SPEC-08, SPEC-31 | — |
| [SPEC-34](SPEC-34.md) | MCP server | M6 | SPEC-08, SPEC-31 | — |

**M1 critical path:** SPEC-08 ∥ SPEC-10 ∥ SPEC-09 → SPEC-11 → SPEC-12 ∥ SPEC-13 → SPEC-14 ∥ SPEC-15 ∥ SPEC-16.

**Engine language (M1):** Go ([ADR-018](../adr/ADR-018.md) provisional).