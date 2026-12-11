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

## Quick start

```bash
go install github.com/dipjyotimetia/pulseforge/cmd/pulseforge@latest
# or: docker run --rm ghcr.io/dipjyotimetia/pulseforge:latest version
pulseforge init demo && cd demo
pulseforge run scenario.yaml --html report.html
# the same test spread over 4 worker processes, with one merged verdict
pulseforge local scenario.yaml --processes 4
```

The [user guide](docs/guide.md) covers load models (constant, Poisson, staged ramps, closed-loop users), secrets, verdicts and exit codes, and distributed runs: on one machine or a few with `pulseforge local`, or on Kubernetes.

## Documentation

| Area | Location |
| --- | --- |
| User guide | [docs/guide.md](docs/guide.md) |
| Architecture | [docs/architecture.md](docs/architecture.md) |
| Architecture decisions | [docs/adr/](docs/adr/) |
| Milestone specs | [docs/specs/](docs/specs/) (start with [SPEC-01](docs/specs/SPEC-01.md)) |
| Name availability | [docs/NAME_CHECK.md](docs/NAME_CHECK.md) |
| Governance | [GOVERNANCE.md](GOVERNANCE.md) |
| Contributing | [CONTRIBUTING.md](CONTRIBUTING.md) |

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

## Milestone status

**M0 is frozen** (2026-12-10). Plan, Adapter, and Evidence contracts are at **v0.1** (`contracts/VERSION` = 0.1.0). See [docs/M0_EXIT.md](docs/M0_EXIT.md) for the exit checklist. The standalone engine implements [SPEC-08](docs/specs/SPEC-08.md)–[SPEC-16](docs/specs/SPEC-16.md). Milestone 2 adds the gRPC unary adapter, correlation engine, Kafka sidecar, adapter SDK, and OpenTelemetry export ([SPEC-17](docs/specs/SPEC-17.md)–[SPEC-21](docs/specs/SPEC-21.md)). Milestones 3–6 ([SPEC-22](docs/specs/SPEC-22.md)–[SPEC-34](docs/specs/SPEC-34.md)) add the worker run manager, leases, provisioning, history, capacity search, plan builder, driver mode, importers, and the MCP server.

The M1 engine lives in `compiler/`, `engine/`, `adapters/http/`, and `cmd/pulseforge/`. It targets the current Go release (1.27) and current module versions of CEL, gRPC, and protobuf.

## Engine implementation language

The hot-path **scheduler and interpreter** implement in **Go** per [SPEC-07](docs/specs/SPEC-07.md) and [ADR-018](docs/adr/ADR-018.md) (**Accepted, provisional** on the smoke gate matrix). Controller, CLI, and provisioner remain Go. Rust prototypes stay for optional dedicated-host re-gate.

## Safety defaults

Runs are safe by default ([ADR-019](docs/adr/ADR-019.md)):

- **Target allowlists** — plans cannot hit arbitrary hosts until policy explicitly widens.
- **Hard end time** — every run stops at a configured deadline.
- **Secrets by reference** — plans and evidence bundles name secret *slots* (env/CI secret IDs), never inline secret values.

M1 CLI enforces these; M0 documents the intent here and in specs.

## Development

```bash
make proto        # regenerate Go code from contracts with Buf
make proto-lint   # buf lint, format and breaking checks
make test         # go test ./...
make conformance  # contract conformance suites
make lint         # go vet ./...
```

Milestone 0 ([SPEC-01](docs/specs/SPEC-01.md)–[SPEC-07](docs/specs/SPEC-07.md)) delivered contracts, reference server, accuracy harness, and the language gate. Milestone 1 is the standalone engine. Milestone 2 is the gRPC adapter, correlator, Kafka sidecar, adapter SDK, and optional OTLP export (`--otel-endpoint`).