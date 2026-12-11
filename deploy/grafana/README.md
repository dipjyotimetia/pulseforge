# PulseForge Grafana dashboard

`pulseforge-dashboard.json` (uid `pulseforge-run`) shows a PulseForge run
from its Prometheus metrics, live while it runs and afterwards. It needs
Grafana 11 or later and any Prometheus-compatible data source (Prometheus,
Mimir, Thanos, VictoriaMetrics).

![Run overview](../../docs/images/grafana-overview.png)

![Latency: percentiles against the SLO, bucket heatmap, per-step p95 and p99, Apdex, latency against load](../../docs/images/grafana-latency.png)

![Distributed fleet: per-worker throughput, p99, load share, in flight and error ratio](../../docs/images/grafana-fleet.png)

![Generator health: scheduler lag against the 2 ms gate, dropped arrivals, bytes and concurrency](../../docs/images/grafana-generator-health.png)

![Request phases: mean time per phase stacked, p95 per phase, a step x phase table, waiting against receiving, data received and sent by scenario](../../docs/images/grafana-phases.png)

## Try it

For a full stack with realistic data (mock services under a mixed-protocol
load test, plus Jaeger for the exemplars' traces), use
[deploy/demo](../demo/README.md). This directory's stack watches runs you
start on the host:

```sh
docker compose -f deploy/grafana/docker-compose.yaml up -d
pulseforge demo-server --listen 127.0.0.1:8080 &
pulseforge run plan.yaml --metrics-listen :9464 --metrics-linger 15s
open http://localhost:3000/d/pulseforge-run
```

The stack runs Prometheus 3 (port 9090, scraping `host.docker.internal:9464`
to `:9468` every 5s, with the alert rules from
`deploy/prometheus/pulseforge-rules.yaml` loaded) and Grafana (port 3000,
anonymous viewer access, `admin`/`admin` to edit). Runs that Prometheus
cannot scrape can push instead:
`--prom-remote-write http://localhost:9090/api/v1/write`.

A distributed run on one machine: `pulseforge local plan.yaml --processes 3
--metrics-listen-base :9465` gives worker i the metrics port 9465+i (add
`--otel-endpoint` for traces and exemplars). Or start the controller (off
port 9090, which Prometheus uses) and the workers yourself, each with its
own metrics port:

```sh
export PULSEFORGE_SECRET=$(openssl rand -hex 32)
pulseforge controller plan.yaml --workers 3 --auto --listen 127.0.0.1:7070 &
for i in 1 2 3; do
  pulseforge worker plan.yaml --controller 127.0.0.1:7070 --subject worker-$i \
    --metrics-listen :946$((i + 4)) &
done
```

## Into an existing Grafana

- `provisioning/datasources/prometheus.yaml`: a Prometheus data source. Set
  `url`, and keep `timeInterval` equal to your scrape interval. For
  exemplars, scrape with OpenMetrics and enable exemplar storage on your
  Prometheus (see below).
- `provisioning/dashboards/pulseforge.yaml`: a file provider that loads every
  dashboard in `/var/lib/grafana/dashboards/pulseforge` into a `PulseForge`
  folder. Put `pulseforge-dashboard.json` there.

Or import the JSON by hand (Dashboards > New > Import) and pick the data
source.

## What it shows

| Row | Panels |
| --- | --- |
| Run overview | PASS/FAIL against the `slo_p95` and `slo_error` objectives, throughput, error rate, p95, p99, Apdex, active VUs, failed journeys, checks passed, data rate, dropped arrivals, scheduler lag p99, workers, plan and version |
| Throughput & errors | requests/s by step, errors/s by class and status, error ratio against the SLO, responses by status |
| Latency | p50/p90/p95/p99 against the SLO, a heatmap of the latency buckets, p95 and p99 by step, Apdex over time, latency against load |
| Journeys & checks | journey duration percentiles, outcomes per second, check pass rate per check, VUs by scenario, check failures |
| Distributed fleet | requests/s, p99, load share, in flight and error ratio per worker |
| Generator health | scheduler lag p99 against the 2 ms validity gate, its distribution, dropped arrivals, bytes sent and received, in flight and VUs |
| Per-step breakdown | a table of requests, RPS, error %, mean, p50, p95 and p99 per step over the time range |
| Request phases | mean time per phase (blocked, dns, connect, tls, sending, waiting, receiving), stacked; p95 per phase; a step x phase table of mean times; waiting (time to first byte) against receiving; data received and sent by scenario |

Overview stats and the table cover the selected time range (`$__range`);
graphs use `$__rate_interval`. Percentiles merge every worker's buckets
before `histogram_quantile`, so they are fleet percentiles, not averages of
per-worker percentiles. They are estimates within one bucket; the exact
values are in the evidence bundle, `summary.json` and the HTML report.

The request phases row reads `pulseforge_request_phase_seconds`: the mean
of a phase is `rate(_sum) / rate(_count)`, so the stacked means add up to
about the mean request latency. A thick connect or tls band means
connections are not being reused; a thick blocked band means requests wait
for a pool connection or stream.

Exemplars: the latency graphs (percentiles, heatmap, p95 and p99 by step,
latency against load, p99 by worker) request exemplars. With tracing on
(`--otel-endpoint`), pulseforge puts a `trace_id` exemplar on the
request-duration buckets when Prometheus scrapes OpenMetrics. The demo
stack is set up for it: `prometheus.yaml` lists OpenMetrics first in
`scrape_protocols` and `docker-compose.yaml` starts Prometheus with
`--enable-feature=exemplar-storage`. To jump from an exemplar to its trace,
uncomment `exemplarTraceIdDestinations` in
`provisioning/datasources/prometheus.yaml` and point it at your tracing data
source (Tempo, Jaeger).

Variables: `run` (latest first), `scenario`, `step`, `worker`, `apdex_t` and
`apdex_f` (Apdex satisfied and frustrated thresholds; bucket bounds, since
Apdex is computed from the buckets), `slo_p95` (ms) and `slo_error` (%).
Each run's start is an annotation, from
`pulseforge_run_start_timestamp_seconds`.

The metrics are described in [docs/observability.md](../../docs/observability.md).
`deploy/deploy_test.go` checks that every query uses metrics and labels that
`internal/engine/export` exports.

## Regenerate and test

The checked-in Grafana export owns the layout, panel IDs and formatting.
Run these commands from the repository root after changing the queries in
`generate.py`. The generator updates all 67 panel targets by panel ID and
query letter, retaining the dashboard UID and provisioning paths.

```sh
python3 deploy/grafana/generate.py
python3 deploy/grafana/generate.py --check
python3 deploy/grafana/test_queries.py
go test ./deploy
```

The query tests require Prometheus 3's `promtool` on PATH. They parse the
main and mock-truth panel queries and evaluate selected results against two
unequal workers and an idle interval. The Go tests check the exporter metric
and label contract.

Use the same run, workers and steps when comparing Grafana with evidence.
SLO tiles show **NO DATA** without observations. Apdex weights the latency
score by the successful request fraction, following the HTML report. Set
`apdex_f` to four times `apdex_t` and use the same T as `--apdex-t`.
The two thresholds must be available bucket bounds. Prometheus extrapolates
counter increases between scrapes and interpolates quantiles within buckets.
Use the recorded verdict for CI decisions, especially for short runs and
runs with few scheduler samples.
