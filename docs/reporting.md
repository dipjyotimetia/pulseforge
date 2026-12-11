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

## HTML report

```bash
pulseforge run scenario.yaml --html report.html
pulseforge local scenario.yaml --processes 4 --html report.html
pulseforge report evidence/<run> --html report.html   # rebuild from evidence
```

The report is one offline file with no scripts or network access. It holds:

- the verdict, run id, scenarios, start time, duration and worker count
- requests, throughput, error rate and p50/p95/p99
- objectives and validity signals in ms, % and /s, with pass or fail
- charts over time: throughput and errors, latency p50/p95/p99 (all steps and
  per step), error status codes, errors by class and scheduler lag
- a per-step table (count, rate, errors, min, mean, p50 to p99.9, max, APDEX)
- status codes, error classes, generator counters, journey failures and checks
- a per-worker table for distributed runs (requests, errors, p99, clock
  offset, failovers)

`report` accepts a single-run evidence directory, a fleet `merged/`
directory, or the run directory above it. `--apdex-t` sets the APDEX
threshold (default 500ms; tolerating is 4x that).

Interval length scales with the run, about 120 points (1s to 10s apart).
Distributed runs merge every worker's intervals by time, after correcting
each worker's clock offset.

## Machine-readable output

| Output | Flag | Contents |
| --- | --- | --- |
| `summary.json` | always, in the evidence dir | `summary/v1`: verdict, exit code, per-metric percentiles in ms, counters, status codes, error classes, thresholds, validity. Single runs and fleet `merged/` dirs use the same schema. |
| JUnit XML | `--junit FILE` | One testcase per threshold and validity signal |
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

Scrape: start workers (or `run`) with `--metrics-listen :9464`. The
provisioner does this for Kubernetes workers and exposes a port named
`metrics`; `provision --service-monitor` renders a ServiceMonitor, and
[deploy/k8s/servicemonitor.yaml](../deploy/k8s/servicemonitor.yaml) is an
example. Use `honor_labels: true` so the `run` and `worker` labels survive.
`worker --metrics-linger` (default 15s) keeps the endpoint up after the run so
the last scrape isn't lost.

Push: `--prom-remote-write URL` sends every 5s and once more at the end, which
suits short-lived pods. Add auth with `--prom-remote-write-header
'Authorization=Bearer ...'`.

Shipped assets:

- [deploy/grafana/pulseforge-dashboard.json](../deploy/grafana/pulseforge-dashboard.json):
  import into Grafana 10+. Variables: datasource, run, scenario, step, worker.
  Panels: RPS by step, error rate, status codes, p50/p95/p99 from
  `histogram_quantile`, VUs, in-flight, dropped arrivals, scheduler lag, bytes.
- [deploy/prometheus/pulseforge-rules.yaml](../deploy/prometheus/pulseforge-rules.yaml)
  and [deploy/k8s/prometheusrule.yaml](../deploy/k8s/prometheusrule.yaml):
  alerts for error rate, p95 over SLO, dropped arrivals and scheduler lag.
