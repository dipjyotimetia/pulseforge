# PulseForge

PulseForge is a **plan-driven load and journey engine**. You author scenarios in YAML or via SDK, compile them to a versioned **Plan** with a stable digest, execute through a scheduler and interpreter, drive **adapters** (built-in HTTP, gRPC unary and streaming, WebSocket, Kafka, Google Cloud Pub/Sub and Temporal, or your own sidecar processes), and collect an **evidence bundle** with validity signals and objective verdicts suitable for CI.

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
pulseforge demo-server &          # a local target on 127.0.0.1:8088
pulseforge init demo && cd demo   # or: pulseforge init demo --target https://your.service/health
pulseforge run scenario.yaml --html report.html
# the same test spread over 4 worker processes, with one merged verdict
pulseforge local scenario.yaml --processes 4
```

The [user guide](docs/guide.md) covers load models (constant, Poisson, staged ramps, closed-loop users), journey flow (captures, loops, forks, data sources, soft checks), secrets, verdicts and exit codes, capacity search (`pulseforge capacity`), importing from JMeter, k6, Vegeta, HAR, Postman and OpenAPI (`pulseforge import`), and distributed runs: on one machine or a few with `pulseforge local`, or on Kubernetes.

## What you get after a run

Every run writes an evidence bundle, prints a grouped summary and, with
`--html`, a single offline report. The verdict says why it passed or failed,
and the report shows the numbers behind it: throughput, latency percentiles
over time, the full latency distribution, where each request's time went
(blocked, dns, connect, tls, sending, waiting, receiving), every scenario and
step, errors, and whether the generator itself kept up.

![HTML report: verdict with reasons, key figures with sparklines, objectives and validity](docs/images/report-overview.png)

| | |
| --- | --- |
| ![Throughput, latency percentiles, errors by class and status, journeys and data over time](docs/images/report-over-time.png) | ![HdrHistogram percentile spectrum and latency histogram per step](docs/images/report-distribution.png) |
| Over time: one shared time axis with a crosshair that follows across charts | Latency distribution: percentile spectrum to p99.999 and a histogram |
| ![Scenario and step tables, errors by class, status and step](docs/images/report-tables-errors.png) | ![Correctness: latency from the intended send time, arrivals, scheduler lag and queue wait](docs/images/report-correctness.png) |
| Every scenario and step, and where errors come from | Correctness: no coordinated omission, and proof the generator kept up |
| ![Per-worker load balance, table and throughput over time](docs/images/report-workers.png) | ![The report in dark mode](docs/images/report-dark.png) |
| Distributed runs: load balance and each worker over time | Light and dark themes |
| ![Request timing breakdown: mean time per phase by step and phase percentiles](docs/images/report-timing.png) | |
| Request timing: blocked, dns, connect, tls, sending, waiting and receiving per step | |

Live and across runs, the Grafana dashboard in
[deploy/grafana](deploy/grafana/) reads the Prometheus metrics, including
request phases and, with tracing on, exemplars that link latency to traces:

![Grafana dashboard: run overview](docs/images/grafana-overview.png)
![Grafana dashboard: latency percentiles, heatmap, per-step latency and Apdex](docs/images/grafana-latency.png)
![Grafana dashboard: distributed fleet, per-worker throughput, p99 and load share](docs/images/grafana-fleet.png)
![Grafana dashboard: request phases, mean and p95 per phase, step x phase table and data by scenario](docs/images/grafana-phases.png)

See [docs/reporting.md](docs/reporting.md) for every output.

To see it all with realistic data, [deploy/demo](deploy/demo/) starts mock
services (an HTTP shop API, WebSocket, gRPC, Pub/Sub and Temporal APIs, and
a real Kafka broker) as the system under test, a ten-minute mixed-protocol
load test against them, Prometheus, Grafana and Jaeger:
`docker compose -f deploy/demo/docker-compose.yaml up -d --build`. The mock
server records every request, and `pulseforge mock-server verify` checks the
run's counts and percentiles against that record.

## Documentation

| Area | Location |
| --- | --- |
| User guide | [docs/guide.md](docs/guide.md) |
| Reports, dashboards, Grafana | [docs/reporting.md](docs/reporting.md) |
| Metrics, remote-write, OTLP | [docs/observability.md](docs/observability.md) |
| What each adapter measures | [docs/observability-adapters.md](docs/observability-adapters.md) |
| Structured logs | [docs/logging.md](docs/logging.md) |
| Grafana dashboard | [deploy/grafana](deploy/grafana/README.md) |
| Demo stack (mocks, Kafka, Prometheus, Grafana, Jaeger) | [deploy/demo](deploy/demo/README.md) |
| Contracts and compatibility rules | [contracts/README.md](contracts/README.md) |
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

The engine lives in `compiler/`, `engine/`, `adapters/`, `controller/` and `cli/` (the binary is `cmd/pulseforge/`). It targets the current Go release (1.27) and current module versions of CEL (`cel.dev/cel-go`), gRPC, and protobuf.

## Engine implementation language

The hot-path **scheduler and interpreter** implement in **Go** per [SPEC-07](docs/specs/SPEC-07.md) and [ADR-018](docs/adr/ADR-018.md) (**Accepted, provisional** on the smoke gate matrix). Controller, CLI, and provisioner remain Go. Rust prototypes stay for optional dedicated-host re-gate.

## Safety defaults

Runs are safe by default ([ADR-019](docs/adr/ADR-019.md)):

- **Target allowlists** — plans cannot hit arbitrary hosts until policy explicitly widens.
- **Hard end time** — every run stops at a configured deadline.
- **Secrets by reference** — plans and evidence bundles name secret *slots* (env/CI secret IDs), never inline secret values.

The CLI enforces all three.

## Development

```bash
make proto        # regenerate Go code from contracts with Buf
make proto-check  # fail if checked-in generated code is stale
make proto-lint   # buf lint, format and breaking checks
make test         # go test ./...
make conformance  # contract conformance suites
make lint         # go vet ./...
make vuln         # govulncheck
```

The protobuf contracts are frozen on the wire at v0; see
[contracts/README.md](contracts/README.md) for the compatibility rules and
how CI enforces them.

Milestone 0 ([SPEC-01](docs/specs/SPEC-01.md)–[SPEC-07](docs/specs/SPEC-07.md)) delivered contracts, reference server, accuracy harness, and the language gate. Milestone 1 is the standalone engine. Milestone 2 is the gRPC adapter, correlator, Kafka sidecar, adapter SDK, and optional OTLP export (`--otel-endpoint`).