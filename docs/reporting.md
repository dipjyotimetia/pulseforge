# Reporting

How to read a typhon run while it runs and after it ends. Metric names,
remote-write and OTLP details are in [observability.md](observability.md).
For every report read from one real run, with its numbers, see the
[demo run walkthrough](demo-walkthrough.md). The pictures on this page come
from its runs.

## Live console

`run` and `local` print one line while the load runs:

```
[ 0:15 / 0:40 ] 177.8 req/s | errors 55 (3.0%) | p95 78.7 ms | in-flight 5 | VUs 20 | missed 0
```

Rate, errors and p95 cover the last interval. On a terminal the line refreshes
in place; otherwise it prints every 5 seconds. `--quiet` turns it off.

## End-of-run summary

`run` and `local` print a grouped summary when the run ends (`report <dir>
--text` prints it again from evidence, on stderr):

```
  Typhon · shopdemo · run-1796… · 40s · 1 process

  ✗ FAIL  Every objective passed, but journeys failed. (exit 1)
      ✗ 415 journeys failed (4.84% of 8,572); most often op_failed at pay (300).

  THRESHOLDS
    ✓  browse / home  p95  36.5 ms  ≤ 50 ms
    ✓  browse / home  p99  63.7 ms  ≤ 200 ms

  SLOs  2 of 2 met · budget left · burn rate
    ✓  read-fast         SLA  100%  ≥ 99%    100% left  0.00x

  VALIDITY  5 of 5 passed
  TRAFFIC      requests, errors by class, status codes, data (and per scenario
               when there are several), concurrency, APDEX
  LATENCY      per step: requests, rate, errors, p50 … p99.9, max
  REQUEST PHASES  per phase: avg, min, med, max, p90, p95 (k6 order)
  JOURNEYS     per scenario: started, completed, failed, cut off, duration p50/p95/p99
  JOURNEY FAILURES, CHECKS, GENERATOR (arrivals, scheduler lag, queue wait), WORKERS
```

The header's duration is the send window, from the start to the hard end
(or the natural finish); a graceful drain after it shows as `+ 2s drain`
and is in no rate. Under a step with errors, `LATENCY` adds a
`└ succeeded only` row with the successful requests' count and
percentiles (`└ succeeded only: none` when every request failed). A step
of the plan that never ran (every journey ended before it) is listed as
`<scenario> / <step> · no requests`, in the HTML report too, rather than
left out. When
requests were in flight at the end but not counted (see the guide's
[Concurrency](guide.md#concurrency)), `TRAFFIC` has a line
`cut off .. N  in flight at the end, not counted as requests`.

When the adapters report request phases, `REQUEST PHASES` has one line per
phase over every request of the run, in k6's order of figures:

```
  REQUEST PHASES  over all requests; values under 1 µs show as 0
    blocked ..... avg 0.02 ms   min <0.01 ms   med <0.01 ms   max 0.18 ms   p90 0.01 ms   p95 0.09 ms
    dns ......... avg 0 ms      min 0 ms       med 0 ms       max 0 ms      p90 0 ms      p95 0 ms
    connect ..... avg 0.04 ms   min 0 ms       med 0 ms       max 0.7 ms    p90 0 ms      p95 0 ms
    tls ......... avg 0 ms      min 0 ms       med 0 ms       max 0 ms      p90 0 ms      p95 0 ms
    sending ..... avg 0.04 ms   min 0.02 ms    med 0.03 ms    max 0.21 ms   p90 0.05 ms   p95 0.06 ms
    waiting ..... avg 2.56 ms   min 2.44 ms    med 2.57 ms    max 2.66 ms   p90 2.62 ms   p95 2.63 ms
    receiving ... avg 0.04 ms   min 0.02 ms    med 0.04 ms    max 0.12 ms   p90 0.06 ms   p95 0.07 ms
```

followed by the same hints as the HTML report when new connections or
waiting for a connection take a large share of request time.

The verdict line is followed by its reasons, most severe first: each failed
validity signal and objective with the observed value and the limit, failed
journeys with the step that failed most, journeys cut off at the hard end
and worker failovers (the last two are warnings). The same list is in the
HTML report and in `summary.json` as `reasons`.

## HTML report

```bash
typhon run scenario.yaml --html report.html
typhon local scenario.yaml --processes 4 --html report.html
typhon report evidence --html report.html         # rebuild from a run's --out
typhon report evidence/<plan>-<time>-<id>/merged --html report.html   # a fleet's merged evidence
```

The report is one self-contained file. Its Content-Security-Policy
(`default-src 'none'`) stops it loading anything from the network; every
chart is inline SVG drawn when the report is written, so it renders and
prints without script. A small inline script adds a crosshair that moves in
step across every time chart, tooltips with every series' value, sortable
tables, a step filter and a light/dark switch (the page follows the system
theme until you pick one).

![Verdict with reasons, key figures with sparklines, objectives and validity](images/report-overview.png)

It holds:

- **Verdict**: PASS, FAIL, INVALID or ERROR, a one-line headline, and the
  ordered reasons; plan, scenarios, start and end, duration (the send
  window), the drain after the hard end, workers, typhon version and exit
  code. A fleet worker's own validity record reads "Worker <id>: <signal>".
- **Key figures** with sparklines: requests, throughput (mean and peak,
  over the send window), error rate, p50/p95/p99, journeys, data received
  and sent, peak in-flight journeys and VUs (high-water marks within each
  interval, so a burst between two readings still counts), checks pass
  rate, APDEX.
- **Objectives and validity** with observed value, limit and pass or fail.
- **Service level objectives** (when the plan has `slos:`): for each SLO,
  met or missed (or "no data" for a report-only SLO without events), SLA or
  SLO, the attained SLI against its objective, an error-budget bar with
  what is left and when it ran out, the burn rate, a burn-rate sparkline
  over the run and the burn alerts that fired.
- **Over time**, on one shared time axis: throughput and errors/s; latency
  p50/p90/p95/p99 with a p50–p99 band and max; errors/s by class and error
  responses by status code (stacked); journeys/s by outcome; bytes/s; a
  *load vs response* panel (concurrency, throughput and p95 on aligned rows);
  per-step p95/p99 small multiples on one scale with each step's latency
  objectives drawn as dashed lines.
- **Latency distribution**: the HdrHistogram percentile spectrum (log axis
  from 0% to 99.999%) and a log-scale histogram, for all requests or any
  one step.
- **Request timing breakdown** (when the adapters report phases; see
  below).
- **Scenarios**: journeys, failure rate, journey duration p50/p90/p95/p99/max,
  and bytes received and sent per scenario when the adapters report them.
  **Steps**: every step's count, rate, errors, min/mean/p50/p90/p95/p99/
  p99.9/max, `p95 ok` and `p99 ok` (successful requests only; "none" when
  every request failed), APDEX and a p95 trend.
- **Errors**: by class, by status code, by step; journey failures by reason
  and step; checks.
- **Correctness**: whether the results can be trusted, how latency is
  measured (from each request's intended send time, so there is no
  coordinated omission), scheduled vs dispatched vs missed vs dropped
  arrivals, scheduler lag against its gate, queue wait against its gate,
  missed-arrival causes, and their charts over time.
- **Workers** (distributed runs): load balance bar, per-worker requests,
  share, errors, p99, clock offset and RTT, state, and throughput by worker
  over time (for fleets of up to 32 workers; `merged/worker_intervals.json`
  has every worker's counts per bucket).

![Throughput, latency percentiles, errors, journeys and data over time](images/report-over-time.png)

![Percentile spectrum and histogram](images/report-distribution.png)

![Scenario and step tables, errors by class, status and step](images/report-tables-errors.png)

![Correctness: arrivals, scheduler lag and queue wait](images/report-correctness.png)

![Workers in a distributed run](images/report-workers.png)

### Request timing breakdown

![Request timing breakdown: mean time per phase by step, the run's phase table and a step's phases](images/report-timing.png)

Where each request's time went, phase by phase, from the engine's
`phase_nano:<phase>` (run-wide) and `phase_nano:<phase>:<scenario>.<step>`
(per step) histograms:

| Phase | Time spent |
| --- | --- |
| `blocked` | waiting for a connection or stream slot before the request could start (HTTP pool, gRPC connection ready) |
| `dns`, `connect`, `tls` | opening a new connection; 0 when the connection was reused |
| `sending` | writing the request (headers and body) |
| `waiting` | request written to first response byte (time to first byte) |
| `receiving` | first response byte to last byte read |

Protocol-specific phases (any other name an adapter reports) follow the
canonical ones, alphabetically. Means are over every request, zeros
included (as in k6), so a step's phase means add up to about its mean
latency. The histograms resolve 1 µs, so a value in that lowest bucket shows
as 0.

The section has:

- a stacked horizontal bar per step (and one for all requests) of the mean
  time in each phase, on one millisecond scale, with a legend; each phase
  keeps its colour in light and dark themes, and hovering a segment shows
  its mean, share and p95. The chart shows the first 12 steps; the tables
  list every step.
- a phase table for all requests (avg, med, p90, p95, p99, max), and one per
  step that expands from a one-line summary (the step's mean and its
  largest phase).
- hints: when new connections (dns + connect + tls) take 20% or more of the
  mean request time, connections are probably not being reused; when
  `blocked` takes 10% or more, requests are queueing for a connection or
  stream (pool saturation). Run-wide first; failing that, the steps where it
  happens.

Evidence without phase histograms (older engines, adapters that report no
phases) has no timing section.

Sections whose data an older evidence bundle lacks say so instead of
failing. Time series hold at most 300 points (adjacent intervals are
merged), so long runs stay small.

`report` accepts a single-run evidence directory, a fleet `merged/`
directory, or the run directory above it. `--apdex-t` sets the APDEX
threshold (default 500ms; tolerating is 4x that), `--title` the page title,
`--text` prints the end-of-run summary.

Interval length scales with the run, about 120 points (1s to 10s apart).
Runs longer than four hours keep at most 1,440 intervals (a 24-hour run
gets one a minute), so a soak run's evidence stays bounded. While a run is
going, each interval is also written to `<out>.partial/intervals/NNN.pb` as
it is cut, so a process that dies before the end still leaves its time
series; the directory is removed once the evidence is written (an earlier
unfinished run's is kept as `<out>.partial.prev`).
Only the current interval is held in memory: the others are read back
from those files when the evidence is written, and `report` reads them
one at a time with sparse histograms, so a long run's report stays small.
Distributed runs merge every worker's intervals by time, after correcting
each worker's clock offset: a worker's counters are split across the merged
buckets its interval overlaps, so workers whose timers are not aligned do
not make a flat rate look jagged. A bucket's latency can differ from its
request count by up to one worker interval at the edges; run totals agree
exactly.

## Machine-readable output

| Output | Flag | Contents |
| --- | --- | --- |
| `summary.json` | always, in the evidence dir | `summary/v1`: verdict, exit code, `send_window_s` and `drain_s` (rates are over the send window), per-metric percentiles in ms, counters, status codes, error classes, thresholds, validity, and (added fields) `reasons` for the verdict, `scenarios` (journeys and journey duration percentiles), `checks`, `data` (bytes sent and received, and per scenario), `phases` (request timing phases, run-wide and per step) and `slos` (below). Single runs and fleet `merged/` dirs use the same schema. |
| JUnit XML | `--junit FILE` | One testcase per threshold and validity signal, and a verdict testcase whose failure message gives the reasons |
| Per-request rows | `--out-requests FILE.csv\|.jsonl`, `--sample-rate` | ts, scenario, step, vu, status, error class, latency, bytes, worker, and one `<phase>_ms` column per canonical phase |
| History | `--history DIR`, `history list DIR` | Per-metric p50/p95/p99, rate and errors per run; `RateWindow: "send"` on records whose rates are over the send window (older ones include the drain, and `history list` says so) |
| Compare | `compare BASE CANDIDATE` | Per-metric latency regressions, error rate run-wide and per step (absolute and relative tolerance), throughput over each run's send window (both collection windows when one run predates send windows) |

### Missing samples and verdict recovery

A metric with operations but no latency observations retains its count,
error count and rate. When `no_samples` is true in `summary.json`, ignore
the numeric latency fields. History displays “no latency samples”.
Scheduler lag and queue wait are generator diagnostics and do not contribute
to the worst step p99 or target latency regressions. The all-request latency
distribution uses only intended-to-completion measurements. Service time
and time to first byte retain their own distributions.

When regenerating a verdict, Typhon reads validity and objective records
independently. A missing set can be recovered from the corresponding
`summary/v1` or `evidence/v0` summary. Failed validity gates take precedence
over failed objectives, and failed journeys prevent a passing verdict.

### Phases and data per scenario in summary.json

Both are additive within `summary/v1`: readers of older files see them
absent, and no existing field changed. `phases` is present when the run
recorded request phases; times are milliseconds, and values under the 1 µs
histogram resolution are 0.

```json
"phases": {
  "names": ["blocked", "dns", "connect", "tls", "sending", "waiting", "receiving"],
  "run": {
    "waiting": {"count": 20, "avg_ms": 2.559, "min_ms": 2.435, "med_ms": 2.574,
                "p90_ms": 2.615, "p95_ms": 2.628, "p99_ms": 2.66, "max_ms": 2.66},
    "connect": {"count": 20, "avg_ms": 0.04, "min_ms": 0, "med_ms": 0, "...": "..."}
  },
  "steps": [
    {"scenario": "browse", "step": "get", "phases": {"waiting": {"count": 20, "avg_ms": 2.559, "...": "..."}}}
  ]
},
"data": {
  "bytes_sent": 3000, "bytes_received": 120000, "sent_per_s": 300, "received_per_s": 12000,
  "scenarios": {
    "shop":   {"bytes_sent": 2000, "bytes_received": 100000, "sent_per_s": 200, "received_per_s": 10000},
    "browse": {"bytes_sent": 1000, "bytes_received": 20000, "sent_per_s": 100, "received_per_s": 2000}
  }
}
```

`names` lists the phases in display order (canonical, then protocol
extras by name). `avg_ms` is over every request, zeros included.
For example, `jq '.phases.run.waiting.p95_ms' summary.json` is the run's
time-to-first-byte p95, and `jq '.phases.steps[] | select(.step == "pay")
| .phases.connect.avg_ms' summary.json` one step's mean connect time. The
phase histograms also appear in `metrics` under their evidence keys
(`phase_nano:waiting`, …), like every other histogram.

### SLOs in summary.json

A plan with `slos:` (see the guide's [SLOs, error budgets and burn
rate](guide.md#slos-error-budgets-and-burn-rate)) adds `slos` to
`summary.json`, one entry per SLO:

| Field | Meaning |
| --- | --- |
| `name`, `sli`, `scope`, `series`, `description` | The SLO: `availability` or `latency`, what it covers ("checkout / pay", "checkout journeys") and the evidence series it reads |
| `threshold_ms` | Latency SLIs only |
| `objective`, `enforced` | The target fraction, and whether it gates the run (an SLA) |
| `no_data` | No valid events: an enforced SLO fails, a report-only one is not judged |
| `good`, `valid`, `bad`, `attained` | Event counts and the SLI (good / valid) |
| `met` | `attained >= objective` |
| `error_budget` | Bad events allowed: (1 - objective) x valid |
| `budget_consumed`, `budget_remaining` | 1 = the whole budget; remaining is negative when overspent |
| `burn_rate` | Over the whole run; 1 spends exactly the budget |
| `budget_exhausted_at_s` | Seconds from the start when the budget ran out, if it did |
| `alerts` | `fast` and `slow`, each with `name`, `factor`, `long_window_s`, `short_window_s`, `peak_burn_rate`, `fired` and `fired_at_s` |
| `burn` | The burn rate per interval: `offset_s`, `burn_rate`, `valid` |

It is computed from the objective records and the evidence, so a merged
fleet directory gets it too. In the plan, an SLO is a threshold whose
statistic names it (`slo:availability:<name>`, `slo:latency:<ns>:<name>`,
or `slo-report:` for `enforce: false`) with the objective as its limit. So
SLOs also appear in `summary.json` `thresholds` and as JUnit testcases
under that statistic; the end-of-run summary and the HTML report show them
in their own section rather than among the thresholds. A latency SLO's
good events are the counter `<series>.slo_good.<threshold ns>` (operations
that succeeded within the threshold).

## Controller dashboard

`controller` and `local` serve a dashboard and `/api/status` (viewer token
required; `local` prints one). The status API includes a `fleet` block with
fleet-wide requests, errors and rates, and per-worker progress from
heartbeats. The dashboard charts RPS, errors/s and latency live next to the
worker table.

Fleet latency is merged, not guessed: each worker sends the latency
histogram of every heartbeat window, and the controller merges the last 10
seconds of them into true fleet percentiles, within 1.6% of the exact
value. The tiles are "Fleet p95 (last 10s)", "Fleet p99 (last 10s)" and
"Worst worker p95" (the slowest worker's last window), and the latency
chart draws fleet p95 and worst worker p95. The table "Steps: fleet
latency (last 10s)" does the same for the `--live-steps` steps (default
10) with the most requests since the start; "(partial)" marks a step a
worker left out of its heartbeat. Workers of an older build send no
histogram, and the fleet percentiles show `-`. The HTML report and the
verdict use the exact merged evidence.

| Where | Fields |
| --- | --- |
| `/api/status`, Watch | `fleet.p50Nano`, `p95Nano`, `p99Nano`, `latencyWindowNano`, `latencySamples`; `fleet.steps[]` with `scenario`, `step`, `p50Nano`, `p95Nano`, `p99Nano`, `samples`, `partial`, `totalSamples` |
| `/metrics` | `typhon_controller_fleet_latency_seconds{quantile="0.5\|0.95\|0.99"}`, `typhon_controller_fleet_latency_samples`, `typhon_controller_worst_worker_p95_seconds`, `typhon_controller_fleet_step_latency_seconds{scenario,step,quantile}`, `typhon_controller_fleet_step_latency_samples{scenario,step}` |

The status is built at most every 250 ms, so it may be that old.

`typhon controller serve` serves one dashboard per run at `/runs/<run
id>/`, lists runs at `GET /api/runs` (admin token), and adds `typhon_serve_*`
gauges (runs in progress, budgets and reservations, runs admitted and
refused) to `/metrics`, with each listed run's controller gauges labelled
`run="..."`. That `/metrics` needs the admin token or `--metrics-token` as
a bearer token (Prometheus `authorization: {credentials: ...}`), and a
run's `/runs/<run id>/metrics` needs a token of that run.

## Prometheus and Grafana

![Grafana dashboard: run overview](images/grafana-overview.png)

![Grafana dashboard: request phases, mean and p95 per phase, step x phase table, waiting against receiving, data by scenario](images/grafana-phases.png)

Scrape: start workers (or `run`) with `--metrics-listen :9464`. The
provisioner does this for Kubernetes workers and exposes a port named
`metrics`; `provision --service-monitor` renders a ServiceMonitor, and
[deploy/k8s/servicemonitor.yaml](../deploy/k8s/servicemonitor.yaml) is an
example. Use `honor_labels: true` so the `run` and `worker` labels survive.
`worker --metrics-linger` (default 15s) keeps the endpoint up after the run so
the last scrape isn't lost. `local --metrics-listen-base 127.0.0.1:9465`
gives each worker process its own endpoint (worker i on port 9465+i).

Push: `--prom-remote-write URL` sends every 5s and once more at the end, which
suits short-lived pods. Add auth with `--prom-remote-write-header
'Authorization=Bearer ...'`.

Shipped assets:

- [deploy/grafana/typhon-dashboard.json](../deploy/grafana/typhon-dashboard.json)
  (uid `typhon-run`, Grafana 11+): rows for the run overview (PASS/FAIL
  against `slo_p95` and `slo_error`, RPS, error rate, p95, p99, Apdex, VUs,
  failed journeys, checks passed, data rate, dropped arrivals, scheduler
  lag, workers), throughput and errors, latency (percentiles, bucket
  heatmap, Apdex, latency against load), journeys and checks, the
  distributed fleet (per-worker RPS, p99, load share, in flight), generator
  health (scheduler lag against the 2 ms gate, drops, bytes) and a per-step
  table, and request phases (mean time per phase, stacked; p95 per phase;
  a step x phase table of mean times; waiting against receiving; data
  received and sent by scenario). Variables: datasource, run, scenario,
  step, worker, apdex_t, apdex_f, slo_p95, slo_error. Run starts are
  annotations. The latency graphs request exemplars, so with tracing on a
  point links to the trace of a request in that bucket (see below).
- [deploy/grafana/provisioning](../deploy/grafana/provisioning) (data source
  and dashboard provider) and
  [deploy/grafana/docker-compose.yaml](../deploy/grafana/docker-compose.yaml),
  a Prometheus and Grafana demo stack: `docker compose -f
  deploy/grafana/docker-compose.yaml up -d`, run with `--metrics-listen :9464`,
  open http://localhost:3000/d/typhon-run. See
  [deploy/grafana/README.md](../deploy/grafana/README.md). The demo
  Prometheus scrapes OpenMetrics first (`scrape_protocols`) and runs with
  `--enable-feature=exemplar-storage`, so it keeps the `trace_id` exemplars
  typhon puts on the request-duration buckets when tracing is on; the
  data source file has a commented `exemplarTraceIdDestinations` example
  for linking them to a tracing data source such as Tempo.
- [deploy/prometheus/typhon-rules.yaml](../deploy/prometheus/typhon-rules.yaml)
  and [deploy/k8s/prometheusrule.yaml](../deploy/k8s/prometheusrule.yaml):
  alerts for error rate, p99 latency, dropped arrivals and scheduler lag.
