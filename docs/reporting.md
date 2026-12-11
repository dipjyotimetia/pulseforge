# Reporting

How to read a pulseforge run while it runs and after it ends. Metric names,
remote-write and OTLP details are in [observability.md](observability.md).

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
  PulseForge · shopdemo · run-1796… · 40s · 1 process

  ✗ FAIL  Every objective passed, but journeys failed. (exit 1)
      ✗ 415 journeys failed (4.84% of 8,572); most often op_failed at pay (300).

  THRESHOLDS
    ✓  browse / home  p95  36.5 ms  ≤ 50 ms
    ✓  browse / home  p99  63.7 ms  ≤ 200 ms

  VALIDITY  5 of 5 passed
  TRAFFIC      requests, errors by class, status codes, data, concurrency, APDEX
  LATENCY      per step: requests, rate, errors, p50 … p99.9, max
  JOURNEYS     per scenario: started, completed, failed, cut off, duration p50/p95/p99
  JOURNEY FAILURES, CHECKS, GENERATOR (arrivals, scheduler lag, queue wait), WORKERS
```

The verdict line is followed by its reasons, most severe first: each failed
validity signal and objective with the observed value and the limit, failed
journeys with the step that failed most, journeys cut off at the hard end
and worker failovers (the last two are warnings). The same list is in the
HTML report and in `summary.json` as `reasons`.

## HTML report

```bash
pulseforge run scenario.yaml --html report.html
pulseforge local scenario.yaml --processes 4 --html report.html
pulseforge report evidence/<run> --html report.html   # rebuild from evidence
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
  ordered reasons; plan, scenarios, start and end, duration, workers,
  pulseforge version and exit code.
- **Key figures** with sparklines: requests, throughput (mean and peak),
  error rate, p50/p95/p99, journeys, data received and sent, peak in-flight
  journeys and VUs, checks pass rate, APDEX.
- **Objectives and validity** with observed value, limit and pass or fail.
- **Over time**, on one shared time axis: throughput and errors/s; latency
  p50/p90/p95/p99 with a p50–p99 band and max; errors/s by class and error
  responses by status code (stacked); journeys/s by outcome; bytes/s; a
  *load vs response* panel (concurrency, throughput and p95 on aligned rows);
  per-step p95/p99 small multiples on one scale with each step's latency
  objectives drawn as dashed lines.
- **Latency distribution**: the HdrHistogram percentile spectrum (log axis
  from 0% to 99.999%) and a log-scale histogram, for all requests or any
  one step.
- **Scenarios**: journeys, failure rate, journey duration p50/p90/p95/p99/max.
  **Steps**: every step's count, rate, errors, min/mean/p50/p90/p95/p99/
  p99.9/max, APDEX and a p95 trend.
- **Errors**: by class, by status code, by step; journey failures by reason
  and step; checks.
- **Correctness**: whether the results can be trusted, how latency is
  measured (from each request's intended send time, so there is no
  coordinated omission), scheduled vs dispatched vs missed vs dropped
  arrivals, scheduler lag against its gate, queue wait, missed-arrival
  causes, and their charts over time.
- **Workers** (distributed runs): load balance bar, per-worker requests,
  share, errors, p99, clock offset and RTT, state, and throughput by worker
  over time.

![Throughput, latency percentiles, errors, journeys and data over time](images/report-over-time.png)

![Percentile spectrum and histogram](images/report-distribution.png)

![Scenario and step tables, errors by class, status and step](images/report-tables-errors.png)

![Correctness: arrivals, scheduler lag and queue wait](images/report-correctness.png)

![Workers in a distributed run](images/report-workers.png)

Sections whose data an older evidence bundle lacks say so instead of
failing. Time series hold at most 300 points (adjacent intervals are
merged), so long runs stay small.

`report` accepts a single-run evidence directory, a fleet `merged/`
directory, or the run directory above it. `--apdex-t` sets the APDEX
threshold (default 500ms; tolerating is 4x that), `--title` the page title,
`--text` prints the end-of-run summary.

Interval length scales with the run, about 120 points (1s to 10s apart).
Distributed runs merge every worker's intervals by time, after correcting
each worker's clock offset.

## Machine-readable output

| Output | Flag | Contents |
| --- | --- | --- |
| `summary.json` | always, in the evidence dir | `summary/v1`: verdict, exit code, per-metric percentiles in ms, counters, status codes, error classes, thresholds, validity, and (added fields) `reasons` for the verdict, `scenarios` (journeys and journey duration percentiles), `checks` and `data` (bytes sent and received). Single runs and fleet `merged/` dirs use the same schema. |
| JUnit XML | `--junit FILE` | One testcase per threshold and validity signal, and a verdict testcase whose failure message gives the reasons |
| Per-request rows | `--out-requests FILE.csv\|.jsonl`, `--sample-rate` | ts, scenario, step, vu, status, error class, latency, bytes, worker |
| History | `--history DIR`, `history list DIR` | Per-metric p50/p95/p99, rate and errors per run |
| Compare | `compare BASE CANDIDATE` | Per-metric regressions with tolerances |

## Controller dashboard

`controller` and `local` serve a dashboard and `/api/status` (viewer token
required; `local` prints one). The status API includes a `fleet` block with
fleet-wide requests, errors and rates, and per-worker progress from
heartbeats. The dashboard charts RPS, errors/s and p95 live next to the
worker table. Fleet p95 there is the slowest worker's last-second p95, an
upper bound, since percentiles can't be merged; the HTML report uses exact
merged histograms.

## Prometheus and Grafana

![Grafana dashboard: run overview](images/grafana-overview.png)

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

- [deploy/grafana/pulseforge-dashboard.json](../deploy/grafana/pulseforge-dashboard.json)
  (uid `pulseforge-run`, Grafana 11+): rows for the run overview (PASS/FAIL
  against `slo_p95` and `slo_error`, RPS, error rate, p95, p99, Apdex, VUs,
  failed journeys, checks passed, data rate, dropped arrivals, scheduler
  lag, workers), throughput and errors, latency (percentiles, bucket
  heatmap, Apdex, latency against load), journeys and checks, the
  distributed fleet (per-worker RPS, p99, load share, in flight), generator
  health (scheduler lag against the 2 ms gate, drops, bytes) and a per-step
  table. Variables: datasource, run, scenario, step, worker, apdex_t,
  apdex_f, slo_p95, slo_error. Run starts are annotations.
- [deploy/grafana/provisioning](../deploy/grafana/provisioning) (data source
  and dashboard provider) and
  [deploy/grafana/docker-compose.yaml](../deploy/grafana/docker-compose.yaml),
  a Prometheus and Grafana demo stack: `docker compose -f
  deploy/grafana/docker-compose.yaml up -d`, run with `--metrics-listen :9464`,
  open http://localhost:3000/d/pulseforge-run. See
  [deploy/grafana/README.md](../deploy/grafana/README.md).
- [deploy/prometheus/pulseforge-rules.yaml](../deploy/prometheus/pulseforge-rules.yaml)
  and [deploy/k8s/prometheusrule.yaml](../deploy/k8s/prometheusrule.yaml):
  alerts for error rate, p99 latency, dropped arrivals and scheduler lag.
