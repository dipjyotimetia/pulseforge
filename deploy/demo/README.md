# Typhon demo stack: mock services under load

One command starts a system under test, a load test against it, and the
dashboards to watch it:

```sh
docker compose -f deploy/demo/docker-compose.yaml up -d --build
```

| Open | What |
| --- | --- |
| http://localhost:3000/d/typhon-run | The run, live: throughput, errors, latency, phases, generator health |
| http://localhost:3000/d/typhon-mock-truth | The mock server's own record next to what Typhon reported |
| http://localhost:16686 | Jaeger: one trace per journey, linked from the latency panels' exemplars |
| http://localhost:8080/mock/stats | The server's exact per-endpoint counts and percentiles |

## What runs

| Service | Role |
| --- | --- |
| `mocks` | `typhon mock-server`: the system under test. A shop HTTP API (login, products, cart, checkout), a WebSocket chat, gRPC unary and bidi echo, and the Pub/Sub REST and Temporal HTTP APIs, each with the service time and error rate in [mock-config.yaml](mock-config.yaml) |
| `kafka` | A one-node Kafka 4 broker (KRaft); `kafka-init` creates the `orders` topic |
| `loadgen` | `typhon run plans/shop.yaml` for 10 minutes: seven scenarios, one per protocol, closed-loop shoppers and open-loop traffic. Serves /metrics to Prometheus and sends spans to Jaeger |
| `prometheus` | Scrapes `loadgen:9464`, the mock server's `/metrics`, and runs on the host at `host.docker.internal:9464`-`9468` |
| `grafana` | The Typhon dashboard and the client-vs-server dashboard, anonymous viewer (admin/admin to edit) |
| `jaeger` | Traces (OTLP on :4318) |

The scenario mostly succeeds, as a healthy service would: checkout fails
1% of the time with a 503 (`errorRate` in mock-config.yaml), so the error
panels, journey failures and exemplars have something real to show.

[docs/demo-walkthrough.md](../../docs/demo-walkthrough.md) follows one
30-minute run of this stack through every report it produces: the console
summary, `mock-server verify`, the HTML report, both Grafana dashboards,
Jaeger and, for a 3-worker run, the controller dashboard.

## Check the numbers

The mock server records every request's service time exactly, so what the
load generator reported can be checked against it. When the run has
finished (`docker compose -f deploy/demo/docker-compose.yaml logs -f loadgen`
ends with the summary):

```sh
docker compose -f deploy/demo/docker-compose.yaml run --rm --no-deps loadgen \
  mock-server verify --summary /home/nonroot/evidence/summary.json \
  --stats http://mocks:8080/mock/stats --map /etc/typhon/truth-map.yaml
```

`verify` maps each mock endpoint to the plan steps that called it
([truth-map.yaml](truth-map.yaml)) and checks that the run's request and
error counts equal the server's, and that each p50, p95, p99 and mean is at
most `--overhead` (5 ms) above the server's service time: the gap is the
network and both protocol stacks. An endpoint that several steps call (the
Temporal signal) is compared on the steps' merged latency histograms from
the evidence directory, since percentiles cannot be averaged. A one-minute
run on one machine:

```
endpoint          server n  client n  errors  server p50/p95/p99 ms      client p50/p95/p99 ms      p95 gap
http.login             603       603   0/0    25.89 / 55.48 / 71.30      26.41 / 56.03 / 71.70      +0.56 ms   ok
http.checkout          603       603   9/9    62.06 / 149.95 / 232.26    62.42 / 150.34 / 232.65    +0.39 ms   ok
ws.message             600       600   0/0    6.63 / 9.41 / 10.54        6.75 / 9.70 / 11.05        +0.29 ms   ok
grpc.echo             1200      1200   0/0    4.49 / 10.80 / 14.31       5.45 / 12.35 / 16.23       +1.54 ms   ok
...
all 14 endpoints match the server's record
```

## In CI

[.github/workflows/demo-accuracy.yml](../../.github/workflows/demo-accuracy.yml)
runs this stack on every pull request that touches the engine, adapters,
CLI or demo, with [ci.yaml](ci.yaml) shortening the run to 2 minutes (set
the `duration` input to run it longer by hand). [ci-check.sh](ci-check.sh)
then fails the job unless the run was valid with every threshold met,
`mock-server verify` matches every endpoint, and Prometheus (what Grafana
reads) holds exactly the summary's request and journey totals. The verify
table lands in the job summary. To run the same check locally:

```sh
cd deploy/demo
DEMO_DURATION=1m docker compose -f docker-compose.yaml -f ci.yaml up -d --build loadgen prometheus
docker wait "$(docker compose -f docker-compose.yaml -f ci.yaml ps -a -q loadgen)"
./ci-check.sh
```

The mock server's record covers every request since it started; reset it
before running again so it holds one run:

```sh
curl -X POST http://localhost:8080/mock/reset
docker compose -f deploy/demo/docker-compose.yaml restart loadgen
```

## Change the load or the service

- Latency and errors: edit [mock-config.yaml](mock-config.yaml) and
  `docker compose -f deploy/demo/docker-compose.yaml restart mocks`. Each
  endpoint takes `fixed`, `uniform` (`min`, `max`) or `lognormal` (`median`,
  `p99`) service times, `errorRate` and `errorStatus`.
- Load: edit [plans/shop.yaml](plans/shop.yaml) (rates, users, duration) and
  `docker compose -f deploy/demo/docker-compose.yaml up -d --build loadgen`.
  The plan is built into the demo image (`--target demo`), next to the
  Pub/Sub and Temporal sidecars and an `adapters.lock` that pins them.
- Run from the host instead: the mocks publish their ports (8080 HTTP and
  WebSocket, 50051 gRPC, 8085 Pub/Sub, 7243 Temporal) and Kafka listens on
  `localhost:29092`. Build the sidecars (`make adapters`), point a copy of
  the plan at `localhost` (the pubsub `emulator` and temporal `http`
  options too) and at `bin/typhon-pubsub` and `bin/typhon-temporal`, pin
  them with `typhon adapters add`, and run with
  `--metrics-listen :9464 --otel-endpoint localhost:4318 --otel-insecure
  --otel-metrics=false`.
- Without Docker: `typhon mock-server` runs the same mocks on the same
  ports (`--print-config` shows every default).

Stop everything with `docker compose -f deploy/demo/docker-compose.yaml down`.
