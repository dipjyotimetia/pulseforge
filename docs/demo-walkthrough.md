# Walkthrough: every report from one real run

This page follows one real run of the [demo stack](../deploy/demo/README.md)
from the first console line to the last Grafana panel. Every number and
picture on it comes from that run, so you can see what each report looks
like with real data and what to read in it.

| | |
| --- | --- |
| When | 19 December 2026, 10:31 to 11:01 UTC |
| What | [plans/shop.yaml](../deploy/demo/plans/shop.yaml) for 30 minutes (`--duration=30m`), one process |
| Against | `typhon mock-server` (HTTP, WebSocket, gRPC, Pub/Sub and Temporal mocks) and a real Kafka 4.4 broker |
| Watching | Prometheus 3.17, Grafana 13.4, Jaeger 2.20 |
| Where | one 4-vCPU Linux machine, everything in Docker |
| Plus | a 5-minute run of the same plan with `typhon local --processes 3`, for the views that only a distributed run has |

The raw outputs are in [demo-run/](demo-run/): the end-of-run summaries of
both runs, the `mock-server verify` table and the 30-minute run's
`summary.json`. [Run it yourself](#run-it-yourself) shows how to repeat it.

## What ran

Seven scenarios, one per protocol, each with its own load model:

| Scenario | Protocol | Load | Steps |
| --- | --- | --- | --- |
| `shopper` | HTTP | 20 closed-loop users, 30 s ramp, 0.5 to 1.5 s think time | login, list products, view a product, add to cart, check out |
| `catalog` | HTTP | 40 journeys/s, open loop | view a product |
| `chat` | WebSocket | 5/s | connect, join, wait for `joined`, send, wait for `ack`, close |
| `grpc` | gRPC | 20/s | a unary call (schema from server reflection) and a bidi stream of three frames |
| `orders` | Kafka | 20/s | produce an order event to a real broker |
| `payments` | Pub/Sub (sidecar) | 10/s | publish, then pull from a subscription |
| `fulfilment` | Temporal (sidecar) | 5/s | start a workflow, signal it, query it, signal it to complete |

The mock checkout returns a 503 for 1% of requests on purpose
(`errorRate` in [mock-config.yaml](../deploy/demo/mock-config.yaml)), so
the error panels and journey failures have something real to show.

## The result in one table

| | 30-minute run | 3-worker run (5 min) |
| --- | --- | --- |
| Verdict | FAIL, exit 1: every objective passed, 235 journeys failed at checkout | FAIL, exit 1: every objective passed, 43 journeys failed at checkout |
| Valid | yes, 7 of 7 validity gates | yes, 8 of 8 validity gates |
| Requests | 421,390 at 234.1/s (peak 238.2/s) | 69,570 at 231.9/s (peak 244.5/s) |
| Errors | 235 (0.06%), all `503` at checkout | 43 (0.06%), all `503` at checkout |
| Latency, all requests | p50 7.67 ms, p95 44.8 ms, p99 102 ms | p50 7.71 ms, p95 44.4 ms, p99 101 ms |
| Journeys | 203,078 started, 202,843 completed | 33,714 started, 33,671 completed |
| Open-loop arrivals | 180,000 scheduled, 180,000 sent, 0 missed | 0 missed |
| Scheduler lag p99 | 0.34 ms (gate 2 ms) | 0.35 ms |
| Client against server | all 14 endpoints match the mock server's own record | not checked |
| Prometheus against the summary | 421,390 requests and 203,078 journeys in both | not checked |

Exit 1 is the expected outcome here: the injected 503s fail about 1% of
shopper journeys, and a failed journey fails the run even when every
threshold passes. The demo's CI check
([ci-check.sh](../deploy/demo/ci-check.sh)) accepts exactly this case and
nothing else. What matters is that the run is **valid**: the generator
sent every arrival on time, so the latency figures describe the target.

The two runs agree within a few percent on throughput, error rate and
every percentile, as they should: same plan, same target, one process
against three.

## 1. The live console line

While the run goes, `typhon run` prints one line every 5 seconds (in
place, on a terminal):

```
[ 0:05 / 30:00 ] 178.6 req/s | errors 0 (0.0%) | p95 19.2 ms | in-flight 7 | VUs 4 | missed 0
[ 0:20 / 30:00 ] 210.2 req/s | errors 0 (0.0%) | p95 32.3 ms | in-flight 13 | VUs 14 | missed 0
[ 0:30 / 30:00 ] 232.6 req/s | errors 1 (0.0%) | p95 42.7 ms | in-flight 15 | VUs 20 | missed 0
[ 0:40 / 30:00 ] 233.0 req/s | errors 2 (0.0%) | p95 45.2 ms | in-flight 12 | VUs 20 | missed 0
...
[ 30:00 / 30:00 ] 205.9 req/s | errors 235 (0.1%) | p95 43.9 ms | in-flight 0 | missed 0
```

The first 30 seconds show the shopper ramp: VUs climb from 4 to 20 and
throughput from 179 to 233 requests a second, then both hold. Rate and p95
cover the last interval; the error count is cumulative. Watch `missed`:
any value above 0 means open-loop arrivals could not leave on time.

## 2. The end-of-run summary

When the run ends it prints the grouped summary
([full text](demo-run/summary-30m.txt)). Read it top down:

```
  Typhon · mock-shop · run-1797676287032746739 · 30m + 0.6s drain · 1 process

  ✗ FAIL  Every objective passed, but journeys failed. (exit 1)
      ✗ 235 journeys failed (0.12% of 203,078); most often op_failed at checkout (shop.yaml:78) (235).

  THRESHOLDS
    ✓  shopper / checkout  p95    151 ms  ≤ 500 ms
    ✓  catalog / product   p99   25.7 ms  ≤ 200 ms
    ✓  checks              rate     100%  ≥ 99%

  VALIDITY  7 of 7 passed
```

- **The verdict and its reasons.** Each reason names the step and the
  plan line (`shop.yaml:78` is the checkout step), so a failure points
  straight at the YAML.
- **Thresholds**, then **validity**: thresholds judge the target, validity
  judges the generator. A failed validity gate makes the run invalid (exit
  2), whatever the thresholds say.
- **Traffic**: totals, status codes (`101` is the WebSocket upgrade),
  data per scenario and APDEX.
- **Latency** per step, with a `└ succeeded only` row under a step that
  had errors. Here checkout's p95 is 151 ms either way, because a 503 from
  the mock takes as long as a success.
- **Request phases** split each request into blocked, dns, connect, tls,
  sending, waiting and receiving. This run spends its time in `waiting`
  (the server), and the summary adds one hint: new connections are 40.6%
  of `chat / connect`'s time, which is expected, since each chat journey
  opens a new WebSocket.
- **Journeys**, **journey failures** and **checks**: 235 `op_failed` at
  checkout, every check at 100%.
- **Generator**: 180,000 arrivals scheduled and 180,000 sent, scheduler
  lag p99 0.34 ms against its 2 ms gate.

## 3. Checking the numbers against the server

The mock server times every request it serves, so the run can be checked
against an independent record. `typhon mock-server verify` compares the
run's `summary.json` with the server's `/mock/stats`
([output](demo-run/verify-30m.txt)):

```
endpoint          server n  client n  errors  server p50/p95/p99 ms      client p50/p95/p99 ms      p95 gap
http.login           23078     23078   0/0    25.51 / 56.98 / 80.02      25.98 / 57.41 / 80.54      +0.43 ms   ok
http.product         95078     95078   0/0    6.50 / 17.06 / 25.21       7.08 / 17.63 / 25.74       +0.57 ms   ok
http.checkout        23078     23078 235/235  60.75 / 150.73 / 222.43    61.15 / 151.00 / 222.69    +0.26 ms   ok
ws.connect            9000      9000   0/0    2.39 / 3.14 / 3.29         4.17 / 5.21 / 6.71         +2.07 ms   ok
grpc.echo            36000     36000   0/0    4.48 / 10.80 / 15.79       5.34 / 11.76 / 16.74       +0.96 ms   ok
pubsub.publish       18000     18000   0/0    3.42 / 8.63 / 12.69        4.95 / 10.26 / 14.27       +1.63 ms   ok
temporal.start        9000      9000   0/0    15.67 / 36.50 / 49.71      17.33 / 38.24 / 51.22      +1.74 ms   ok
...
all 14 endpoints match the server's record
```

Every request and error count is equal, and every client percentile sits
0.16 to 2.07 ms above the server's: the network and the two protocol stacks.
The widest gaps are where the client does more than the server measures:
the WebSocket handshake and the sidecar adapters' extra hop.

The same totals were also in Prometheus, which is what Grafana draws:
`sum(max_over_time(typhon_requests_total{run="run-1797676287032746739"}[1h]))`
returned 421,390, and the journeys query returned 203,078, the summary's
own figures.

## 4. The HTML report

`--html report.html` writes one self-contained file (no network, every
chart inline SVG). It has a section per question.
The pictures here were redrawn from the runs' evidence with
`typhon report <evidence> --html` after the two report fixes listed under
[What this run found](#what-this-run-found), which is why the footer's
version differs from the run's.

### Overview: did it pass, and can I trust it?

![HTML report overview: FAIL with its one reason, key figures with sparklines, objectives and validity](images/report-overview.png)

The hero says FAIL with the one reason, and the side panel holds the run's
facts: 30 minutes, a 0.6 s drain after the hard end, one process, the
version and the run id. The key figures' sparklines are flat after the
ramp, which is what a steady test should look like. Objectives and
validity sit side by side, so "failed, but trustworthy" reads at a glance.
A long label, such as the generator resources signal, wraps inside its
card, so the Result column stays in view.
The page follows the system theme; here is the same section in dark:

![The overview in the dark theme](images/report-dark.png)

### Over time: did anything change during the run?

![Throughput, latency percentiles, errors by class and status, journeys, data, load vs response and per-step latency over time](images/report-over-time.png)

Each point is 10 seconds. Throughput holds at about 234/s for 30
minutes; p50, p90 and p95 hold flat and p99 moves around 100 ms, mostly
from checkout. The 503s arrive as scattered single errors, never as a
burst. **Load vs response** puts concurrency, throughput and p95 on one
time axis: if latency rose while throughput stayed flat and concurrency
grew, the target would be saturating; here all three stay level. The
small multiples at the bottom put every step on one scale with its
objectives as dashed lines, so `shopper / checkout` stands out as the
slowest step and still sits well under its 500 ms p95 limit.

### Latency distribution: what does the tail look like?

![HdrHistogram percentile spectrum and latency histogram](images/report-distribution.png)

The percentile spectrum runs to p99.999 on a log axis, for all requests or
any one step (the selector). The tail from p99 (102 ms) to the maximum
(583 ms) is the checkout step's lognormal service time.

### Request timing breakdown: where did each request's time go?

![Mean time per phase by step, the run's phase table and a step's phases](images/report-timing.png)

One bar per step, split into phases on a shared scale. Nearly every bar is
`waiting`: time to first byte, so the server. `chat / connect` is the one
step with a visible `connect` segment, because each chat journey opens a
new WebSocket; the hint above the chart says so. The chat receive steps
(`joined`, `ack`) also report `rtt`, the WebSocket round trip, in grey.
Under the chart, every step's phases open on a click.

### Scenarios, steps and errors

![Scenario and step tables, errors by class, status and step, journey failures and checks](images/report-tables-errors.png)

The scenario table gives journey counts, failure rate and journey
duration per scenario: a shopper journey takes 545 ms at the median,
mostly the planned 200 to 600 ms pause before add to cart. The step table has every
percentile up to p99.9, `p95 ok` and `p99 ok` over successful requests,
APDEX and a trend; click a column to sort or type in the filter. Data is
blank for `payments` and `fulfilment` because the sidecar adapters do not
report bytes.

The errors cards answer "what failed and where": one class
(`http_status`), one status (`503`, 235 times), one step
(`shopper / checkout`), one journey failure reason (`op_failed` at
checkout). Status codes count only protocols that have one (HTTP and the
WebSocket upgrade), which is why their shares add up to less than 100%.

### Correctness: did the generator keep up?

![Correctness: how latency is measured, arrivals, generator health, scheduler lag and queue wait over time](images/report-correctness.png)

"Trustworthy": every arrival left on schedule, none were skipped, so the
latency figures describe the target and not the generator. Latency is
measured from each request's intended send time, so a stalled target
cannot hide behind a stalled generator.

The scheduler lag chart is worth reading even on a valid run. Around 17
minutes, one 10-second interval's p99 lag rose to about 3.4 ms, above the
2 ms gate line, while queue wait rose with it. The gate is judged on the
whole run's p99 (0.34 ms), so one noisy interval does not invalidate 30
minutes; a lag that stayed high would. On a shared 4-vCPU machine running
seven containers, a short CPU stall like this is expected.

### Workers: did the fleet share the load?

This section exists only in distributed runs. From the 3-worker run:

![Workers: load balance, per-worker requests, errors, p99, clock offset and RTT, throughput by worker](images/report-workers.png)

Each worker's share, errors, p99, clock offset and round trip to the
controller, and throughput over time. The three workers' lines hold
steady with no gaps or drops, so none stalled or failed over. Their shares
are uneven (35%, 27%, 38%) because of how the plan was split: the 20
shopper users divide evenly, but the six open-loop scenarios are more than
the three workers, so each runs whole on one worker, balanced by arrival
rate. A chat journey makes six requests and a catalog journey one, so equal
arrivals are not equal requests. No arrival was missed, so no worker fell
behind, and the card's note says as much. Fleet percentiles come from
merged histograms, never from averaged worker percentiles.

## 5. Grafana: the run dashboard

[deploy/grafana/typhon-dashboard.json](../deploy/grafana/typhon-dashboard.json)
(`http://localhost:3000/d/typhon-run`) reads the Prometheus metrics that
`--metrics-listen` serves. It is live while the run goes, and afterwards it
shows any past run (pick it in the **Run** variable). These pictures cover
the 30-minute run, except the fleet row.

### Run overview

![Grafana run overview: PASS for the p95 and error SLOs, throughput, error rate, p95, p99, Apdex, VUs, failed journeys, checks, data rate, dropped arrivals, scheduler lag, workers](images/grafana-overview.png)

`p95 SLO` and `Error SLO` judge the dashboard variables `slo_p95` (250 ms)
and `slo_error` (1%), not the plan's thresholds, so they can say PASS
while the run's verdict is FAIL for journeys. The tiles agree with the
summary: 0.06% errors, 235 failed journeys, 100% checks, no dropped
arrivals. Grafana's percentiles come from Prometheus histogram buckets,
so they are estimates: p95 45.4 ms and p99 102.5 ms here, against the exact
44.8 ms and 102 ms in the summary, and scheduler lag p99 412 µs against
0.34 ms. The HTML report and the verdict use the exact merged histograms.

### Throughput and errors

![Requests per second by step, errors per second by class and status, error ratio against the SLO, responses by status](images/demo/grafana-throughput-errors.png)

Requests by step, errors by class and status (only `http_status 503`),
the error ratio against the 1% SLO line, and responses by status.

### Latency

![Latency percentiles against the SLO, bucket heatmap, p95 and p99 by step, Apdex, latency against load](images/grafana-latency.png)

Percentiles against the SLO line, a heatmap of the latency buckets, p95
and p99 by step with `shopper / checkout` on top, Apdex at 1, and latency
against load. The jump in the last point of the percentile lines comes at
the end of the run, not from the target: the report's own over-time chart
shows no rise in its last interval.

### Journeys and checks

![Journey duration percentiles, journey outcomes per second, check pass rate, VUs by scenario, check failures](images/demo/grafana-journeys-checks.png)

### Generator health

![Scheduler lag p99 against the 2 ms gate, dropped arrivals, bytes sent and received, lag distribution, in flight and VUs](images/grafana-generator-health.png)

The Grafana side of the report's correctness section, live: scheduler lag
against the 2 ms gate and dropped arrivals (none).

### Per-step breakdown

![A table of requests, rate, error percentage, mean, p50, p95 and p99 per step](images/demo/grafana-steps.png)

### Request phases

![Mean time per phase, p95 per phase, a step x phase table, waiting against receiving, data by scenario](images/grafana-phases.png)

The live version of the report's timing breakdown. `rtt` is the
WebSocket round trip that the chat steps report.

### Distributed fleet

From the 3-worker run (choose its run, `mock-shop`, in the **Run**
variable):

![Requests per second, p99, load share, in flight and error ratio per worker](images/grafana-fleet.png)

Each worker served its own `/metrics` (`--metrics-listen-base :9465`), so
Prometheus scraped three endpoints and the dashboard splits by the
`worker` label. The load share matches the HTML report's (35%, 27%, 38%).

## 6. Grafana: client against server

The demo's second dashboard (`http://localhost:3000/d/typhon-mock-truth`)
puts the mock server's own metrics next to Typhon's, so the comparison in
section 3 is visible live:

![Server side: service time by endpoint, server p95 and requests per second by endpoint](images/demo/grafana-truth-server.png)

![Client side: latency by step and client p95 by step](images/demo/grafana-truth-client.png)

## 7. Traces in Jaeger

With `--otel-endpoint`, each journey is a trace and each request a span.
Jaeger (`http://localhost:16686`) lists them under the service `typhon`:

![Jaeger search: journeys of the typhon service](images/demo/jaeger-search.png)

One shopper journey: login, two product reads, add to cart and checkout,
with the planned pause before add to cart visible as a gap:

![One shopper journey as a trace: five request spans under the journey span](images/demo/jaeger-trace.png)

The latency panels in Grafana carry exemplars that link a point to a
trace like this one.

## 8. The controller dashboard

`typhon local` and `typhon controller` serve a live dashboard on the
controller address (paste the viewer token that `local` prints). Taken
during the 3-worker run:

![Controller dashboard: phase, time left, rate, errors, fleet p95 and p99, worst worker, in flight, missed arrivals, workers, throughput and latency charts, per-worker and per-step tables](images/demo/controller-dashboard.png)

Fleet p95 and p99 over the last 10 seconds are merged from each worker's
histograms, and "Worst worker p95" shows a single slow worker that a fleet
figure would hide.

## 9. Machine-readable output

- **`summary.json`** ([this run's](demo-run/summary-30m.json)): verdict,
  reasons, thresholds, validity, counters, per-step metrics, phases and
  data. `typhon report <evidence>` prints the verdict JSON again, and
  `--html` rebuilds the HTML report from the evidence.
- **The evidence bundle** (`--out`): HDR histograms, counters, intervals,
  the exact plan and a SHA-256 manifest. `compare` and `history` read it
  back.
- **JUnit** (`--junit`) for CI test tabs; this run did not write one.

See [reporting.md](reporting.md) and [observability.md](observability.md)
for every field.

## What this run found

- **The demo plan could not run longer than 15 minutes.** Its data source
  was `range:1-100000` with `selection: sequential`, which stops at the
  end of the range instead of wrapping (the plan's comment said it
  wrapped). At about 107 journeys a second it ran out at 15 minutes, and
  from then on every new journey failed as `data_exhausted` while the
  console showed 0 requests a second. The plan now uses
  `range:1-100000000`, enough for days. The default 10-minute run was never
  affected.
- **Two report fixes.** The Validity table's longest signal label pushed
  the Result column out of its card at 1440 px wide; labels in the
  Objectives and Validity tables now wrap. The Load balance card said "An
  even split means every worker kept up", which reads a healthy but uneven
  split, like this run's, as a worker falling behind; it now says why
  shares differ and where a worker that fell behind shows.
- Grafana's percentiles are bucket estimates: latency within about 1.5%
  of the exact figures here, scheduler lag further off (412 µs against
  0.34 ms). Quote the HTML report or `summary.json` when the exact value
  matters.

## Run it yourself

```sh
docker compose -f deploy/demo/docker-compose.yaml up -d --build
```

runs the plan for its default 10 minutes. For 30 minutes, as here, add
`--duration=30m` to the `loadgen` command in a compose override (see
[ci.yaml](../deploy/demo/ci.yaml) for one that changes the command). When
it finishes:

```sh
docker compose -f deploy/demo/docker-compose.yaml cp loadgen:/home/nonroot/report.html .
docker compose -f deploy/demo/docker-compose.yaml logs loadgen   # the end-of-run summary
```

and check it against the server as in
[the demo README](../deploy/demo/README.md#check-the-numbers).

The 3-worker run used a copy of the plan pointed at `localhost` (as the
demo README describes for runs from the host), with the stack still up:

```sh
typhon local shop-host.yaml --processes 3 --duration 5m \
  --metrics-listen-base 0.0.0.0:9465 \
  --otel-endpoint localhost:4318 --otel-insecure --otel-metrics=false \
  --out evidence --html report.html
```

Two things differed on the machine that made this page and do not affect
the results: quay.io was not reachable from it, so Prometheus came from
the same version's Docker Hub image (`prom/prometheus:v3.17.0`), and the
Typhon demo image was built from binaries compiled on the host, in the
same layout as the Dockerfile's `demo` target.
