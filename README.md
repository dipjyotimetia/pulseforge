# PulseForge

PulseForge is a **plan-driven load and journey engine**. You author scenarios in YAML or via SDK, compile them to a versioned **Plan** with a stable digest, execute through a scheduler and interpreter, drive **adapters** (built-in HTTP/gRPC or sidecar processes), and collect an **evidence bundle** with validity signals and objective verdicts suitable for CI.

## Who it is for

1. **Service teams** validating event-driven journeys (HTTP, gRPC, Kafka, workflows) against realistic timing and correlation—not ad-hoc shell scripts.
2. **Platform engineers** running **capacity and regression load** in CI with reproducible plans, allowlisted targets, and signed evidence artifacts.

## Non-goals

PulseForge is **not**:

- A general-purpose scripting or programming runtime (no arbitrary code in the hot path).
- A distributed tracing or APM product (OpenTelemetry export is optional instrumentation, not a substitute for your observability stack).
- A replacement for **unit or integration tests**—it complements them with load, timing, and journey-level evidence.

## How it fits together

```
YAML / SDK → Compiler → Plan (digest) → Controller → Workers
                                              ↓
                         Scheduler + Interpreter + Adapter host
                                              ↓
                         Evidence bundle (validity + objectives)
```

See [docs/architecture.md](docs/architecture.md) for components, state machines, and repository layout.

## Documentation

| Area | Location |
| --- | --- |
| Architecture | [docs/architecture.md](docs/architecture.md) |
| Architecture decisions | [docs/adr/](docs/adr/) |
| Milestone specs | [docs/specs/](docs/specs/) (start with [SPEC-01](docs/specs/SPEC-01.md)) |
| Name availability | [docs/NAME_CHECK.md](docs/NAME_CHECK.md) |
| Governance | [GOVERNANCE.md](GOVERNANCE.md) |
| Contributing | [CONTRIBUTING.md](CONTRIBUTING.md) |

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

## Engine implementation language

The **scheduler/interpreter** implementation language is intentionally **undecided until [SPEC-07](docs/specs/SPEC-07.md)** completes the Go-vs-Rust gate ([ADR-018](docs/adr/ADR-018.md)). Until then, contracts (protobuf), documentation, and conformance fixtures are language-neutral. Controller, CLI, and provisioner may remain Go regardless of the engine choice.

## Safety defaults

Runs are safe by default ([ADR-019](docs/adr/ADR-019.md)):

- **Target allowlists** — plans cannot hit arbitrary hosts until policy explicitly widens.
- **Hard end time** — every run stops at a configured deadline.
- **Secrets by reference** — plans and evidence bundles name secret *slots* (env/CI secret IDs), never inline secret values.

M1 CLI enforces these; M0 documents the intent here and in specs.

## Development

```bash
make proto        # compile contracts (protoc + go generate)
make test         # go test ./...
make conformance  # contract conformance suites
make lint         # go vet ./...
```

Milestone 0 ([SPEC-01](docs/specs/SPEC-01.md)–[SPEC-07](docs/specs/SPEC-07.md)) delivers contracts, reference server, accuracy harness, and the language gate before engine feature work in M1.