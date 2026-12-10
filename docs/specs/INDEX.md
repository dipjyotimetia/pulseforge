# Specification index

Thirty-four specs across six milestones. Detail the next milestone's specs before coding it.

| Spec | Title | Milestone | Depends on |
| --- | --- | --- | --- |
| [SPEC-01](SPEC-01.md) | Repository bootstrap and governance | M0 | — |
| [SPEC-02](SPEC-02.md) | Timing model | M0 | SPEC-01 |
| [SPEC-03](SPEC-03.md) | Plan contract v0 | M0 | SPEC-02 |
| [SPEC-04](SPEC-04.md) | Adapter contract v0 | M0 | SPEC-02 |
| [SPEC-05](SPEC-05.md) | Evidence contract v0 | M0 | SPEC-02, SPEC-03 |
| [SPEC-06](SPEC-06.md) | Reference server and accuracy harness | M0 | SPEC-02 |
| [SPEC-07](SPEC-07.md) | Engine language gate | M0 | SPEC-03, SPEC-04, SPEC-06 |
| [SPEC-08](SPEC-08.md) | YAML plan compiler | M1 | SPEC-03 |
| [SPEC-09](SPEC-09.md) | Open-loop scheduler | M1 | SPEC-02, SPEC-03 |
| [SPEC-10](SPEC-10.md) | Plan interpreter VM | M1 | SPEC-03 |
| [SPEC-11](SPEC-11.md) | Adapter host | M1 | SPEC-04 |
| [SPEC-12](SPEC-12.md) | HTTP builtin adapter | M1 | SPEC-04, SPEC-11 |
| [SPEC-13](SPEC-13.md) | Recorder and evidence writer | M1 | SPEC-02, SPEC-05 |
| [SPEC-14](SPEC-14.md) | Validity and objective verdicts | M1 | SPEC-02, SPEC-03, SPEC-05 |
| [SPEC-15](SPEC-15.md) | CLI `pulseforge run` | M1 | SPEC-08, SPEC-09, SPEC-10, SPEC-11, SPEC-13, SPEC-14 |
| [SPEC-16](SPEC-16.md) | M1 standalone integration gate | M1 | SPEC-12, SPEC-13, SPEC-14, SPEC-15 |
| [SPEC-17](SPEC-17.md) | gRPC unary adapter | M2 | SPEC-11, SPEC-16 |
| [SPEC-18](SPEC-18.md) | Correlator | M2 | SPEC-10, SPEC-16 |
| [SPEC-19](SPEC-19.md) | Kafka sidecar adapter | M2 | SPEC-04, SPEC-11, SPEC-18 |
| [SPEC-20](SPEC-20.md) | Adapter SDK and conformance kit | M2 | SPEC-04, SPEC-19 |
| [SPEC-21](SPEC-21.md) | OpenTelemetry exporter integration | M2 | SPEC-13, SPEC-16 |
| [SPEC-22](SPEC-22.md) | Worker gRPC contract | M3 | SPEC-05, SPEC-16 |
| [SPEC-23](SPEC-23.md) | Lease and membership protocol | M3 | SPEC-22 |
| [SPEC-24](SPEC-24.md) | Distributed correlator role | M3 | SPEC-18, SPEC-22 |
| [SPEC-25](SPEC-25.md) | Kubernetes provisioner | M3 | SPEC-22, SPEC-23 |
| [SPEC-26](SPEC-26.md) | Run authorization and tenancy | M3 | SPEC-15, SPEC-22 |
| [SPEC-27](SPEC-27.md) | Temporal and Pub/Sub adapters | M4 | SPEC-20 |
| [SPEC-28](SPEC-28.md) | gRPC streaming and WebSocket adapters | M4 | SPEC-17, SPEC-20 |
| [SPEC-29](SPEC-29.md) | Run history and comparison | M5 | SPEC-05, SPEC-15 |
| [SPEC-30](SPEC-30.md) | Capacity discovery sweeps | M5 | SPEC-09, SPEC-14, SPEC-29 |
| [SPEC-31](SPEC-31.md) | TypeScript SDK and Plan 1.0 freeze | M6 | SPEC-03, SPEC-08 |
| [SPEC-32](SPEC-32.md) | Driver `step` adapter mode | M6 | SPEC-04, SPEC-20 |
| [SPEC-33](SPEC-33.md) | Plan importers (k6, HAR) | M6 | SPEC-08, SPEC-31 |
| [SPEC-34](SPEC-34.md) | MCP server for plan authoring | M6 | SPEC-08, SPEC-31 |
