# Typhon

**Load testing for multi-step journeys across HTTP, gRPC, WebSocket and Kafka.**

Write a journey in YAML, set a target rate and define what counts as success.
Typhon checks both sides of the test. Did the service meet its objectives?
Could the generator deliver the planned load? If the generator misses too many
scheduled arrivals, Typhon marks the run **invalid** so CI can distinguish
a test infrastructure problem from a service regression.

[Quickstart](#quickstart) · [Scenario](#anatomy-of-a-journey) · [CI verdicts](#ci-verdicts) · [Distributed runs](#distributed-runs) · [User guide](docs/guide.md) · [Examples](examples/scenarios/README.md)

![Typhon HTML report showing the verdict, latency, throughput and generator health](docs/images/report-overview.png)

## Quickstart

Run a one-minute checkout test on your laptop. You'll need Git, the Go
toolchain specified in [go.mod](go.mod) (currently **1.27.5**) and port
`8080` free for the shop API.

**1. Build Typhon and start the shop** in your first terminal. Leave it running.

```bash
git clone https://github.com/dipjyotimetia/typhon.git
cd typhon
go build -o ./typhon ./cmd/typhon
./typhon mock-server
```

**2. Run the test** in a second terminal from the repository root.

```bash
./typhon validate examples/scenarios/rest-journey.yaml
./typhon run examples/scenarios/rest-journey.yaml \
  --out evidence --html report.html --junit junit.xml
```

**3. Open `report.html`** in a browser. Compare the checkout error rate
with the 5% threshold. The shop deliberately fails some checkouts, so you
can see how individual errors affect the verdict. Stop the shop with
Ctrl+C in the first terminal.

> Prefer a blank project? Start `./typhon demo-server` on port 8088 and
> run `./typhon init demo` in another terminal. The generated
> `demo/scenario.yaml` targets that server. [Local setup](docs/guide.md#try-it-locally)

### Install

To put the CLI on your PATH, run `go install github.com/dipjyotimetia/typhon/cmd/typhon@latest`.
For a reproducible build, check out a specific revision and use the build
command above. See [Releases](https://github.com/dipjyotimetia/typhon/releases)
for published versions and [action.yml](action.yml) for GitHub Actions inputs.

## Anatomy of a journey

The [shop scenario](examples/scenarios/rest-journey.yaml) starts ten journeys
per second. Each shopper logs in, looks up a product, pauses, adds it to a
cart and checks out. Here are the first two steps from the file.

```yaml
name: rest-journey
hardEnd: 1m
allowHosts: ["127.0.0.1"]
dataSources:
  - {location: "range:1-100000", format: generator, selection: sequential}
scenarios:
  - name: shop
    workload: constant:10/s
    vars: [cart]
    steps:
      - name: login
        op: http
        kind: post
        url: http://127.0.0.1:8080/api/login
        json: {user: "u{{n}}"}
        captures:
          - {type: json_pointer, rule: /token, as: token}
      - name: product
        op: http
        kind: get
        url: http://127.0.0.1:8080/api/products/{{n}}
        headers: {Authorization: "Bearer {{token}}"}
```

The generator supplies `{{n}}` for the username and product ID. The login
step captures `/token` from the JSON response and passes it to the product
request as a bearer token. The full journey checks three objectives.

```yaml
thresholds:
  - {step: shop/login, p99: "<500ms"}
  - {step: shop/product, p95: "<300ms"}
  - {step: shop/checkout, error_rate: "<5%"}
```

- **Choose a load model.** Open-loop tests schedule arrivals independently
  of response time and measure latency from the intended send time. Use
  closed-loop users to model a fixed population. [Load models](docs/guide.md#load-models)
- **Set boundaries.** Use `allowHosts` to limit destinations, `hardEnd` to
  bound the run and references like `{{secret.API_TOKEN}}` for credentials.
- **Reuse existing tests.** `typhon import <format> <file>` writes YAML to
  stdout. Import HAR, Postman or OpenAPI, or try the experimental JMeter,
  k6 and Vegeta importers. [Migration guide](docs/guide.md#coming-from-other-tools)

## CI verdicts

| Exit | Verdict | What to check |
| ---: | --- | --- |
| `0` | **Pass** | The run was valid and met its objectives. |
| `1` | **Fail** | Inspect failed thresholds, enforced SLOs and failed journeys outside SLO coverage. |
| `2` | **Invalid** | Check missed arrivals, scheduler lag, executor queue time, generator resources and lost workers. |
| `3` | **Tool error** | Check configuration, diagnostics and setup or teardown hooks. |

Use [validity gates](docs/guide.md#verdicts-and-exit-codes) to decide when
to trust the measurements. For service objectives, track availability and
latency SLOs by step or journey. The report shows error budget consumption
and burn rate. Enforced SLOs affect the exit code.

The quickstart writes JUnit XML for CI and a bundle in `evidence/` with
`summary.json`, histograms, counters, the compiled plan and a SHA-256
manifest. Regenerate the offline report without sending another request.

```bash
./typhon report evidence --html replay.html
```

## Distributed runs

Run this command from the repository root with the shop still running.
For multiple machines, use a target reachable from every worker. A loopback
address points to each worker's own machine.

```bash
./typhon local examples/scenarios/rest-journey.yaml --processes 4
```

The controller splits the plan across workers and merges their histograms
before calculating fleet percentiles. A worker lost mid-run makes the run
invalid. Use the same Typhon version across the fleet.

| Environment | How to run |
| --- | --- |
| Multiple hosts | Add `--remote`, `--listen` and `--advertise` to [local](docs/guide.md#distributed-runs), then run the printed worker command on each host. |
| Persistent fleet | Start a [controller and workers](docs/guide.md#controller-and-workers). |
| Kubernetes | Render Jobs with `typhon provision checkout.yaml --image IMAGE --workers 8` using your own scenario and image. |
| Kubernetes CI | Use the experimental [strict execution profile](docs/strict-execution.md) with a pinned image and collect the verdict from the run volume. |

## Reports and Grafana

<details>
<summary>Explore the HTML report — time series, latency, generator health and workers</summary>

| Over time | Latency distribution |
| --- | --- |
| ![Throughput, latency percentiles, errors by class and status, journeys and data over time](docs/images/report-over-time.png) | ![HdrHistogram percentile spectrum and latency histogram per step](docs/images/report-distribution.png) |
| **Generator health** | **Worker balance** |
| ![Correctness: latency from the intended send time, arrivals, scheduler lag and queue wait](docs/images/report-correctness.png) | ![Per-worker load balance, table and throughput over time](docs/images/report-workers.png) |


</details>

Use `--metrics-listen` to expose Prometheus metrics for the
[Grafana dashboard](deploy/grafana/README.md). The
[demo walkthrough](docs/demo-walkthrough.md) follows a 30-minute run
from the HTML report through Grafana, Jaeger and the controller dashboard.

![Grafana dashboard showing live throughput and latency](docs/images/grafana-overview.png)

### Try the demo stack

Start the mock services, Kafka, a mixed-protocol test and the monitoring
stack with [Docker Compose](deploy/demo/README.md).

```bash
docker compose -f deploy/demo/docker-compose.yaml up -d --build
```

Open the [local Grafana dashboard](http://localhost:3000/d/typhon-run).
When finished, run `docker compose -f deploy/demo/docker-compose.yaml down`.

## Extend it

- **Your own protocol:** write a sidecar adapter in any language against
  the [adapter contract](contracts/adapter/v0/adapter.proto). In Go,
  [`pkg/adaptersdk`](pkg/adaptersdk/doc.go) handles the stream, credits and
  sessions, and [`pkg/adapterkit`](pkg/adapterkit/kit.go) checks conformance.
  Reference adapters are in [examples/](examples/README.md). Declare one in
  the scenario under `adapters.<name>.sidecar` and pin its binary in
  `adapters.lock` ([docs/adapters.md](docs/adapters.md)).
- **Pub/Sub and Temporal:** sidecars in [`extensions/`](docs/adapters.md#adapters-in-this-repository);
  `make adapters` builds them.
- **Any database:** [`pkg/sqladapter`](pkg/sqladapter/sqladapter.go) load
  tests anything with a Go `database/sql` driver;
  [`extensions/sql-adapter`](extensions/sql-adapter/main.go) builds it with
  Cloud Spanner, PostgreSQL and MySQL drivers (Cloud SQL, AlloyDB, Aurora,
  Azure, CockroachDB and more).
- **Plans in Go:** [`pkg/plan`](pkg/plan/fluent.go) builds the same plan as
  the YAML, with the same digest ([guide](docs/guide.md#building-plans-in-go)).
- **AI assistants:** `typhon mcp` (experimental) serves validate, compile
  and digest tools over MCP.

## Scope and stability

Typhon drives protocols directly. For browser interactions or JavaScript
and Python step logic, you'll need another tool. Typhon supports YAML
with CEL expressions, branching and loops, plus a Go plan builder.

Typhon is pre-1.0. See [stability guarantees](STABILITY.md) for experimental
commands, importer support, Go APIs and evidence compatibility.

## Documentation

| Area | Location |
| --- | --- |
| User guide | [docs/guide.md](docs/guide.md) |
| Reports, dashboards, Grafana | [docs/reporting.md](docs/reporting.md) |
| Every report from one real run, explained | [docs/demo-walkthrough.md](docs/demo-walkthrough.md) |
| Metrics, remote-write, OTLP | [docs/observability.md](docs/observability.md) |
| Your own adapters (databases, cloud SDKs) | [docs/adapters.md](docs/adapters.md) |
| What each adapter measures | [docs/observability-adapters.md](docs/observability-adapters.md) |
| Structured logs | [docs/logging.md](docs/logging.md) |
| Grafana dashboard | [deploy/grafana](deploy/grafana/README.md) |
| Demo stack | [deploy/demo](deploy/demo/README.md) |
| Contracts and compatibility rules | [contracts/README.md](contracts/README.md) |
| Architecture and layout | [docs/architecture.md](docs/architecture.md) |
| Architecture decisions | [docs/adr/](docs/adr/) |
| Design history (milestone specs) | [docs/specs/](docs/specs/INDEX.md) |
| Example scenarios | [examples/scenarios](examples/scenarios/README.md) |
| What is stable | [STABILITY.md](STABILITY.md) |
| Changes | [CHANGELOG.md](CHANGELOG.md) |
| Security reports | [SECURITY.md](SECURITY.md) |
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

Typhon targets the Go version in [go.mod](go.mod). The protobuf contracts are frozen on the wire
at v0; read [contracts/README.md](contracts/README.md) before changing a
`.proto` file, and [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull
request.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
