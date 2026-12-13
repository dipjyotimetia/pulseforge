# Typhon

Typhon is a load and journey testing tool for HTTP, gRPC, WebSocket,
Kafka, Google Cloud Pub/Sub and Temporal. You describe a test in YAML, run it
from one binary on a laptop, across processes, across machines or on
Kubernetes, and get one verdict you can trust in CI: did the service meet its
objectives, and did the load generator actually offer the load it claims.

Typhon was called PulseForge before its first release. Old `PULSEFORGE_*`
environment variables still work; everything else is listed in
[Migrating from PulseForge](docs/migrating-from-pulseforge.md).

```bash
go install github.com/dipjyotimetia/typhon/cmd/typhon@latest
typhon demo-server &                 # a local target on 127.0.0.1:8088
typhon init demo && cd demo          # a starter scenario aimed at it
typhon run scenario.yaml --html report.html
```

## Why Typhon

Most load tools tell you what latency they measured. Typhon also tells
you whether that number can be believed, and keeps the evidence.

- **Correct under overload.** Open-loop arrivals (constant, Poisson, staged
  ramps) are scheduled ahead of time and latency is measured from the
  *intended* send time, so a slow service cannot hide behind a slow
  generator (no coordinated omission). Closed-loop users are there too when
  you want them.
- **A verdict with reasons.** Every run ends with pass (exit 0), objective
  failure (1), invalid (2) or tool error (3). *Invalid* means the generator
  fell behind, a worker died, or evidence is missing, so a green run in CI
  really means the target was tested as planned.
- **SLOs and SLAs, the SRE way.** Declare availability and latency SLOs per
  step or per journey: the run reports the error budget, how much of it was
  spent and when, the burn rate over time and multi-window burn alerts, and
  an SLA (enforced SLO) gates the verdict.
- **Any database or cloud SDK.** Anything that is not built in is a sidecar
  adapter, in any language, declared in the YAML and pinned by digest; a
  ready-made adapter covers every database with a Go `database/sql` driver
  (Spanner, PostgreSQL, MySQL and their managed versions).
- **Reproducible plans.** YAML compiles to a versioned protobuf plan with a
  stable digest. The same digest means the same test, on any machine and in
  any distributed layout.
- **Evidence, not just a report.** Each run writes a sealed bundle (HDR
  histograms, counters, the exact plan, SHA-256 manifest) that `report`,
  `compare` and `history` read back. Fleet percentiles come from merged
  histograms, never from averaged per-worker percentiles.
- **Journeys across protocols.** One journey can log in over HTTP, call
  gRPC, publish to Kafka and await the matching event, with captures, loops,
  forks, data sources and soft checks between steps.
- **Distributed without a new tool.** The same binary is the controller and
  the worker. Go from one process to many with one flag.
- **Fits your stack.** Prometheus metrics with a ready Grafana dashboard,
  OTLP traces and metrics, JUnit output, and importers for JMeter, k6, HAR,
  Postman, OpenAPI and Vegeta.

### Compared with k6, JMeter and Locust

| | Typhon | k6 | JMeter | Locust |
| --- | --- | --- | --- | --- |
| Test definition | YAML compiled to a plan with a digest; Go builder | JavaScript | XML, usually edited in a GUI | Python |
| Built-in protocols | HTTP/1.1 and 2, gRPC unary and streaming, WebSocket, Kafka, Pub/Sub, Temporal; anything else as a sidecar in any language | HTTP, WebSocket, gRPC; more through extensions | Many, through samplers and plugins | HTTP; others by writing Python clients |
| Distributed | Built in: `local --processes`, controller and workers, rendered Kubernetes Jobs | Through a Kubernetes operator or a hosted service | Controller and remote engines | Master and workers |
| Run result | Pass, fail or **invalid**, with the reasons, SLO error budgets and burn rate, and a sealed evidence bundle | Thresholds pass or fail | Assertions and listeners | Statistics and CSV |

Moving over: `typhon import jmeter|k6|har|postman|openapi|vegeta FILE`
writes a scenario and lists anything it could not map
([guide](docs/guide.md#coming-from-other-tools)).

## Install

- **Go:** `go install github.com/dipjyotimetia/typhon/cmd/typhon@latest`
- **Container:** `docker run --rm ghcr.io/dipjyotimetia/typhon:latest version`
  (distroless, nonroot, entrypoint `typhon`)
- **Binaries:** archives for Linux, macOS and Windows on the GitHub release page

## A first scenario

```yaml
name: checkout
seed: 1
hardEnd: 60s
allowHosts: [api.example.test]
scenarios:
  - name: browse
    workload: constant:50/s
    overload: Drop
    inFlight: 64
    slots: 2
    steps:
      - name: list
        op: http
        kind: get
        url: https://api.example.test/items
        timeout: 2s
      - end: true
metrics:
  - {scenario: browse, step: list, measure: latency_nano}
thresholds:
  - {metric: 0, statistic: p99, comparison: lte, limit: 250ms, window: "10s.."}
```

```bash
typhon validate checkout.yaml
typhon run checkout.yaml --html report.html
```

Only hosts in `allowHosts` (or `--allow`) are reachable, every run stops at
`hardEnd`, and secrets are referenced (`{{secret.API_TOKEN}}`), never stored
in the plan or the evidence ([ADR-019](docs/adr/ADR-019.md)). The [user guide](docs/guide.md) covers load
models, journeys, data, checks, every protocol and every command.

## Run it distributed

Pick the smallest setup that gives you the load you need; the verdict and
the evidence are the same in each.

| Setup | Command |
| --- | --- |
| One process | `typhon run checkout.yaml` |
| Several processes on one machine | `typhon local checkout.yaml --processes 4` |
| A few machines, no Kubernetes | `typhon local checkout.yaml --processes 4 --remote 2 --listen 0.0.0.0:9090`, then the printed `typhon worker ...` line on each machine |
| Long-lived controller and workers | `typhon controller ...` and `typhon worker ...` ([guide](docs/guide.md#controller-and-workers)) |
| Kubernetes | `typhon provision checkout.yaml --image IMAGE --workers 8` renders the controller and worker Jobs for `kubectl apply` ([guide](docs/guide.md#controller-and-workers)) |
| Kubernetes from CI, fail closed | `typhon provision checkout.yaml --strict --image IMAGE@sha256:... --evidence-size 1Gi`, then `typhon collect` reads the committed verdict back from the run's own volume ([strict executions](docs/strict-execution.md)) |

The controller shards the plan, keeps workers on fenced leases, merges their
histograms into one fleet verdict, and serves a live dashboard, a status API
and Prometheus metrics. A worker that dies mid-run makes the verdict invalid
instead of quietly under-loading the target. See
[Distributed runs](docs/guide.md#distributed-runs).

## Reports and Grafana

Every run prints a grouped summary and writes `summary.json`; `--html` adds
a single offline report with the verdict and its reasons, throughput and
latency over time, the full latency distribution, where each request's time
went (blocked, dns, connect, tls, sending, waiting, receiving), every
scenario and step, errors, SLOs with their error budget and burn rate, and
proof that the generator kept up.

![HTML report: verdict with reasons, key figures with sparklines, objectives and validity](docs/images/report-overview.png)

| | |
| --- | --- |
| ![Throughput, latency percentiles, errors by class and status, journeys and data over time](docs/images/report-over-time.png) | ![HdrHistogram percentile spectrum and latency histogram per step](docs/images/report-distribution.png) |
| Over time, on one shared time axis | Latency distribution to p99.999 |
| ![Correctness: latency from the intended send time, arrivals, scheduler lag and queue wait](docs/images/report-correctness.png) | ![Per-worker load balance, table and throughput over time](docs/images/report-workers.png) |
| Correctness: no coordinated omission, and the generator kept up | Distributed runs: load balance per worker |

Live and across runs, `--metrics-listen` serves Prometheus metrics that the
dashboard in [deploy/grafana](deploy/grafana/README.md) reads, including
request phases and, with tracing on, exemplars that link latency to traces.

![Grafana dashboard: run overview](docs/images/grafana-overview.png)

More in [docs/reporting.md](docs/reporting.md) and
[docs/observability.md](docs/observability.md).

## Try the demo stack

[deploy/demo](deploy/demo/README.md) starts a multi-protocol system under
test (an HTTP shop API, WebSocket, gRPC, Pub/Sub and Temporal mocks, and a
real Kafka broker), a ten-minute mixed-protocol load test against it,
Prometheus, Grafana and Jaeger:

```bash
docker compose -f deploy/demo/docker-compose.yaml up -d --build
# then open http://localhost:3000/d/typhon-run
```

The mock server records every request it serves, and
`typhon mock-server verify` checks the run's counts and percentiles
against that record. CI runs the same check on every engine change.

## Extend it

- **Your own protocol:** write a sidecar adapter in any language against
  the [adapter contract](contracts/adapter/v0/adapter.proto). In Go,
  [`pkg/adaptersdk`](pkg/adaptersdk/doc.go) handles the stream, credits and
  sessions, and [`pkg/adapterkit`](pkg/adapterkit/kit.go) checks conformance.
  Reference adapters are in [examples/](examples/README.md). Declare one in
  the scenario under `adapters.<name>.sidecar` and pin its binary in
  `adapters.lock` ([docs/adapters.md](docs/adapters.md)).
- **Any database:** [`pkg/sqladapter`](pkg/sqladapter/sqladapter.go) load
  tests anything with a Go `database/sql` driver;
  [`extensions/sql-adapter`](extensions/sql-adapter/main.go) builds it with
  Cloud Spanner, PostgreSQL and MySQL drivers (Cloud SQL, AlloyDB, Aurora,
  Azure, CockroachDB and more).
- **Plans in Go:** [`pkg/plan`](pkg/plan/fluent.go) builds the same plan as
  the YAML, with the same digest ([guide](docs/guide.md#building-plans-in-go)).
- **AI assistants:** `typhon mcp` serves validate, compile and digest
  tools over MCP.

## Repository layout

```text
cmd/            binaries: typhon, kafka-adapter, refserver
pkg/            public Go APIs: adaptersdk, adapterkit, plan, sqladapter
contracts/      v0 protobuf contracts and their generated Go (frozen on the wire)
internal/       everything else: cli, compiler, engine, controller, adapters, ...
conformance/    contract conformance suites
examples/       reference sidecar adapters
extensions/     adapters with heavy dependencies, each its own Go module (sql-adapter)
bench/          accuracy harness and black-box comparisons
deploy/         demo stack, Grafana dashboard, Prometheus rules, Kubernetes extras
docs/           guide, architecture, ADRs and specs
```

Details in [docs/architecture.md](docs/architecture.md#repository-layout).

## Documentation

| Area | Location |
| --- | --- |
| User guide | [docs/guide.md](docs/guide.md) |
| Reports, dashboards, Grafana | [docs/reporting.md](docs/reporting.md) |
| Metrics, remote-write, OTLP | [docs/observability.md](docs/observability.md) |
| Your own adapters (databases, cloud SDKs) | [docs/adapters.md](docs/adapters.md) |
| What each adapter measures | [docs/observability-adapters.md](docs/observability-adapters.md) |
| Structured logs | [docs/logging.md](docs/logging.md) |
| Grafana dashboard | [deploy/grafana](deploy/grafana/README.md) |
| Demo stack | [deploy/demo](deploy/demo/README.md) |
| Contracts and compatibility rules | [contracts/README.md](contracts/README.md) |
| Migrating from PulseForge | [docs/migrating-from-pulseforge.md](docs/migrating-from-pulseforge.md) |
| Architecture and layout | [docs/architecture.md](docs/architecture.md) |
| Architecture decisions | [docs/adr/](docs/adr/) |
| Milestone specs | [docs/specs/](docs/specs/INDEX.md) |
| Governance | [GOVERNANCE.md](GOVERNANCE.md) |
| Contributing | [CONTRIBUTING.md](CONTRIBUTING.md) |

## Development

```bash
make test-race    # go test -race ./...
make conformance  # contract conformance suites
make lint         # go vet ./...
make proto        # regenerate Go code from contracts with Buf
make proto-check  # fail if checked-in generated code is stale
make proto-lint   # buf lint, format and breaking checks
make vuln         # govulncheck
```

Typhon targets Go 1.27. The protobuf contracts are frozen on the wire
at v0; read [contracts/README.md](contracts/README.md) before changing a
`.proto` file, and [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull
request.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
