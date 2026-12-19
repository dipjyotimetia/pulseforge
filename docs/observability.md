# Observability

What a typhon run exposes while it runs and leaves behind when it ends:
the Prometheus endpoint, Prometheus remote-write, OTLP metrics and traces,
`summary.json`, JUnit, the per-request output and run history.

The evidence bundle (`counters.pb`, `histograms/`, `intervals/NNN.pb`) stays
the source of truth for the verdict and for over-time charts. Everything here
is derived from the same measurements.

## Prometheus metrics

`typhon run --metrics-listen 127.0.0.1:9464` (and `typhon worker
--metrics-listen :9464`) serves `GET /metrics` in the Prometheus text format
(version 0.0.4). A scrape whose `Accept` header prefers
`application/openmetrics-text` gets OpenMetrics 1.0.0 instead (see
[Exemplars](#exemplars)). It is unauthenticated, like most exporters; bind it
to loopback or a private interface.

Every series carries `run` (the run id) and `worker` (the worker id in a
distributed run, `local` for a standalone run).

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `typhon_requests_total` | counter | `scenario`, `step`, `status`, `error_class` | Operations sent. `status` is the protocol status (`200`, `503`, a gRPC code) or `ok`/`error` when the protocol has none. `error_class` is empty for a successful op, otherwise the adapter's class (`http_status`, `timeout`, `transport`, `cut_off`, `generator_fault`, ...). Each op step's error series exist from the start at 0: `status="error"` for every engine error class, and for an HTTP step `status` 401, 403, 404, 429, 500, 502, 503 and 504 with `error_class="http_status"`, so `rate()` and alerts see the first errors. Classes and codes a sidecar reports are bounded per run (64 classes, 32 codes outside HTTP and gRPC); the rest count as `other`. |
| `typhon_request_duration_seconds` | histogram | `scenario`, `step` | Intended-to-completed latency (coordinated-omission corrected: measured from when the request was due, not when it was sent). Buckets: 48 bounds from 250µs to 300s, at most about 1.33x apart up to 5s (0.25, 0.5, 0.75, 1, 1.5, 2, 2.5, 3, 4, 5, 6, 7.5, 10, 12.5, 15, 20, 25, 30, 40, 50, 60, 75, 100, 125, 150, 200, 250, 300, 400, 500, 600 and 750ms, 1, 1.25, 1.5, 2, 2.5, 3, 4, 5, 7.5, 10, 15, 20, 30, 60, 120 and 300s), +Inf. Ops that never completed (a transport error before a response) are counted in `requests_total` but have no duration. A `cut_off` request (unanswered through the whole graceful stop) is observed at the time until the cut, a lower bound. |
| `typhon_request_phase_seconds` | histogram | `scenario`, `step`, `phase` | Time each operation spent in each phase the adapter reported: `blocked`, `dns`, `connect`, `tls`, `sending`, `waiting`, `receiving` (see [contracts/TIMING.md](../contracts/TIMING.md#phases-per-operation-breakdown)), or a protocol-specific name. Its buckets start at 10µs (then the request-duration buckets), so sub-millisecond phases get real quantiles. Connection phases (`dns`, `connect`, `tls`) are 0 for a reused connection and are counted, so their mean is over all requests. At most 16 phase names per process. |
| `typhon_journeys_total` | counter | `scenario`, `outcome` | Journeys by outcome: `completed`, `failed`, `interrupted` (cut off by the hard end), `missed` (due inside the window but never started), `paused` (skipped while the run was paused). All five are exported from the start, at 0. |
| `typhon_vus` | gauge | `scenario` | Journeys executing now (open and closed loop). |
| `typhon_users` | gauge | `scenario` | Closed-loop virtual users active now: started and within the scenario's user target, think time included. The summary's and report's "VUs". 0 for open-loop scenarios. |
| `typhon_in_flight` | gauge | | Operations sent and awaiting a response. |
| `typhon_data_sent_bytes_total` | counter | `scenario` | Request bytes: request line, headers and body. Each active scenario is exported from the start, at 0. |
| `typhon_data_received_bytes_total` | counter | `scenario` | Response bytes: status line, headers and body. |
| `typhon_dropped_arrivals_total` | counter | `scenario` | Arrivals due inside the window that were never started (queue full, `inFlight` ceiling, run cancelled). |
| `typhon_scheduler_lag_seconds` | histogram | | How late the scheduler dispatched each open-loop arrival. Buckets: 50us, 100us, 250us, 500us, 1ms, 1.5ms, 2ms, 3ms, 5ms, 10ms and up to 10s; 2ms is a bound so that the default validity gate (p99 at most 2ms) reads exactly. |
| `typhon_journey_duration_seconds` | histogram | `scenario` | Journey (k6: iteration) duration from its intended start to its end, for completed and failed journeys. Buckets: 5ms, 10ms, 25ms, 50ms, 100ms, 250ms, 500ms, 1s, 2.5s, 5s, 10s, 30s, 60s, 120s, 300s, 600s, +Inf. |
| `typhon_checks_total` | counter | `scenario`, `check`, `result` | Soft check outcomes; `result` is `pass` or `fail`. The plan's checks are exported from the start, at 0. At most 256 check names per process; further names are counted as `check="_other"`. |
| `typhon_run_info` | gauge | `plan`, `version` | Always 1. The plan name and the typhon version. |
| `typhon_run_start_timestamp_seconds` | gauge | | When the run started (a distributed worker: the run's scheduled start), in Unix seconds. |

`step` is the step's name. The compiler binds a metric to every op step, so
an unnamed step gets a generated name, `L<line>_<kind>` (such as `L31_post`),
as in the reports. Only a plan built without the compiler can have a step
with no metric; it is labelled `step_<index>` (its index in the compiled
plan). `scenario` is the scenario's name (`scenario_<index>` in such a
plan).

Byte counts and phases are application-level and come from the adapter
(TLS and HTTP/2 framing are not included). What each built-in adapter counts
and which phases it reports is in
[observability-adapters.md](observability-adapters.md). An out-of-process
adapter reports them on its outcome (`phases_nano`, `bytes_sent`,
`bytes_received`; see `pkg/adaptersdk/`).

The `phase` label is bounded like `step`: its values are the 7 canonical
phase names plus at most 9 protocol-specific names per process; further
names are dropped.

`typhon_journeys_total` has a `worker` label as well, beyond the minimal
label set, so series from different workers never collide under
remote-write.

Example queries:

```promql
# Request rate by step
sum by (scenario, step) (rate(typhon_requests_total[1m]))
# Error ratio
sum(rate(typhon_requests_total{error_class!=""}[1m])) / sum(rate(typhon_requests_total[1m]))
# p95 latency per step, across workers
histogram_quantile(0.95, sum by (le, scenario, step) (rate(typhon_request_duration_seconds_bucket[1m])))
# Mean time to first byte per step
sum by (scenario, step) (rate(typhon_request_phase_seconds_sum{phase="waiting"}[1m]))
  / sum by (scenario, step) (rate(typhon_request_phase_seconds_count{phase="waiting"}[1m]))
# Received throughput by scenario
sum by (scenario) (rate(typhon_data_received_bytes_total[1m]))
```

Classic-bucket percentiles are estimates within one bucket:
`histogram_quantile` interpolates linearly between a bucket's bounds. With
these bounds the estimate is within 2.5% of the exact percentile on average
for lognormal latencies from 1ms to 2s (21% at worst, for a very narrow
spread that falls inside one bucket); the earlier 1-2.5-5-7.5-10 ladder was
off by 19% on average and up to 106%. `internal/engine/export`'s
`TestDurationBucketsQuantileError` holds the line. The cost is series: each
step has 49 bucket series per worker instead of 20. The exact values are in
the evidence bundle and `summary.json`.

Scrape each run once. Prometheus keeps a target scraped under two addresses
(a container's name and the host port it publishes, say) as two series
sets, and every `sum` on the dashboard doubles.

The histograms are classic (`_bucket`, `_sum`, `_count`). Prometheus 3 can
also store them as native histograms with custom buckets
(`convert_classic_histograms_to_nhcb: true` in the scrape config); set
`always_scrape_classic_histograms: true` as well if you use the shipped
dashboard and rules, which read the `_bucket` series.

`deploy/grafana` has a Grafana dashboard built on these metrics, its
provisioning files and a Docker Compose demo stack; see
[deploy/grafana/README.md](../deploy/grafana/README.md).
The tests in `deploy/` gather a fed `internal/engine/export` registry and check every
dashboard and rule expression against it: each `typhon_*` series and
label must be one the registry emits, `rate()` and `increase()` read only
counters (or a histogram's `_bucket`, `_sum` and `_count`),
`histogram_quantile` reads only `_bucket` series aggregated by `le`, and every
dashboard variable is defined and used.

### Exemplars

With tracing on (`--otel-endpoint` with traces, see below), each
`typhon_request_duration_seconds` bucket keeps the trace of its latest
request as an exemplar, so a Grafana latency panel links a slow bucket to a
trace:

```
typhon_request_duration_seconds_bucket{run="r",scenario="browse",step="get",worker="local",le="0.25"} 41 # {trace_id="4bf92f3577b34da6a3ce929d0e0e4736"} 0.212 1765000000.123
```

The trace is the journey's, which the request span shares. Exemplars exist
only in the OpenMetrics format (content type
`application/openmetrics-text; version=1.0.0`, ending in `# EOF`), served
when the scrape asks for it; the classic text format, the default, is
unchanged and carries none. Prometheus negotiates OpenMetrics by default
(`scrape_protocols`) but only stores exemplars with
`--enable-feature=exemplar-storage`. Remote-write does not send exemplars.

### Endpoint lifetime

The endpoint comes up before the first arrival. `--metrics-linger DURATION`
keeps it serving after the run ends, so the last scrape sees final values.
The process waits for the linger (Ctrl-C ends the wait). The default is `0`
for `run` and `15s` for `worker`. A worker uploads its evidence first and then
lingers.

### Breaking change

Earlier versions exported every engine counter as `typhon_<name>_total`
(with doubled suffixes such as `..._total_total`) and latency as the
`typhon_latency_seconds` summary. Those series are gone; use the metrics
above. The full counter table is still in the evidence bundle and
`summary.json`.

## Prometheus remote-write

```
typhon run plan.yaml \
  --prom-remote-write https://prometheus.example/api/v1/write \
  --prom-remote-write-header "Authorization=Bearer $TOKEN" \
  --prom-remote-write-header "X-Scope-OrgID=load-tests"
```

Remote-write 1.0 (snappy-compressed protobuf `WriteRequest`,
`X-Prometheus-Remote-Write-Version: 0.1.0`). It pushes the series above every
`--prom-remote-write-interval` (default 5s) and makes one last push with the
final values when the run ends. Histograms are sent as `_bucket{le=...}`,
`_sum` and `_count` series. A failed push is reported once on stderr, and the
count of failed pushes is printed at the end. A failed push never fails the
run. `worker` accepts the same flags.

## OpenTelemetry (OTLP)

`--otel-endpoint host:port` (with `--otel-insecure` for plain HTTP) sends
OTLP/HTTP metrics and traces. `--otel-metrics=false` sends only the traces,
for a trace backend that takes no OTLP metrics (Jaeger, Tempo) while
Prometheus scrapes `/metrics`. `run`, `worker` and `local` take the same
flags; `local` hands them to every worker process, so a fleet run on one
machine has traces, and with `--metrics-listen-base` exemplars, too.

Metrics are pushed every `--otel-interval` (default 5s) while the run is in
progress:

| Instrument | Kind | Attributes |
| --- | --- | --- |
| `typhon.requests` | counter | `scenario`, `step`, `status`, `error_class` |
| `typhon.request.duration` | histogram, unit `s`, the bucket bounds of the Prometheus histogram | `scenario`, `step` |
| `typhon.request.phase` | histogram, unit `s`, the same bounds | `scenario`, `step`, `phase` |
| `typhon.journeys` | counter | `scenario`, `outcome` |
| `typhon.latency` | histogram, unit `ns`, same bounds in nanoseconds | `series` (plan metric series) |
| `typhon.ops` | counter | `name` (engine counter, pushed as deltas each interval) |

Traces are on by default when an endpoint is set (`--otel-traces=false` turns
them off). Each journey is a span named `journey` with
`typhon.scenario`, `typhon.scenario.index`, `typhon.journey.index`,
`typhon.run` and `typhon.worker`. Each adapter request is a child
client span, named after the method and URL path template, with
`typhon.step`, `typhon.kind`, `http.request.method`, `url.template`
(variables shown as `{var}`) and `typhon.status`, plus
`typhon.error_class` and an error status when the request failed, and
`typhon.phase.<phase>_ms` (float milliseconds, for example
`typhon.phase.waiting_ms`) for each phase the adapter reported. HTTP
requests carry the W3C `traceparent` (and `tracestate`) of their request span,
so the target's traces join the load test's. A `traceparent` header the
scenario sets itself is kept. With tracing off, no spans are created and no
`traceparent` is sent.

## Phase timings and bytes in the evidence

The bundle holds each phase as nanosecond histograms, `phase_nano:<phase>`
over the whole run and `phase_nano:<phase>:<scenario>.<step>` per step, and
the byte counters `bytes.sent` / `bytes.received` plus
`bytes.<scenario>.sent` / `bytes.<scenario>.received`. They merge across a
fleet like the other series and appear in `summary.json` (`metrics` and
`counters`). The rules (canonical names, zeros, the 16-name cap, the 1 µs HDR
floor) are in [contracts/TIMING.md](../contracts/TIMING.md#phases-per-operation-breakdown).

## summary.json

Every run writes `summary.json` (schema `summary/v1`) into its evidence
directory. It is derived from the bundle's files, so it is not listed in
`manifest.json`.

```json
{
  "schema_version": "summary/v1",
  "run": "run-1765000000",
  "verdict": "PASS",
  "exit_code": 0,
  "started_at": "2026-12-11T10:00:00.123Z",
  "duration_s": 62.004,
  "send_window_s": 60.002,
  "drain_s": 2.001,
  "metrics": {
    "browse.get.latency_nano": {
      "count": 1200, "errors": 3, "rate_per_s": 20,
      "min_ms": 1.2, "mean_ms": 8.4, "p50_ms": 7.1, "p90_ms": 12.9,
      "p95_ms": 15.3, "p99_ms": 31.0, "p999_ms": 48.2, "max_ms": 52.0
    }
  },
  "counters": {"ops.total": 1200, "...": 0},
  "status_codes": {"200": 1197, "503": 3},
  "error_classes": {"http_status": 3},
  "thresholds": [{"threshold_id": 0, "metric_key": "browse.get.latency_nano", "statistic": "p99", "observed": 31000000, "limit": 250000000, "comparison": "lte", "passed": true}],
  "validity": [{"signal": "missed_arrival_rate", "observed": 0, "limit": 0.001, "comparison": "lte", "passed": true}]
}
```

`verdict` is `PASS`, `FAIL`, `INVALID` or `ERROR` (exit codes 0 to 3).
`metrics` has one entry per latency series in the bundle, including windowed
threshold series and `scheduler_lag_nano`. `count` is the metric's op count,
`errors` its failed ops, and `rate_per_s` is count divided by the send
window (`send_window_s`: start to the hard end, or to the natural finish).
`duration_s` is the whole collection window, the graceful drain
(`drain_s`) included; summaries of older bundles without a send window
use it for rates. Every field is always present: `passed: false` and
`threshold_id: 0` are written, not omitted. The JSON verdict that `run` and
`report` print on stdout does the same.

For tooling, `internal/engine/summary` provides `FromEvidenceDir(dir)` and
`Write(dir, s)`. `FromEvidenceDir` reads a single-run bundle or a merged
fleet directory (`counters.json`, `histograms/` or `latency.json`, and the
verdict records from `validity.json`/`objectives.json` or an existing
`summary.json`). A directory with no verdict records is reported as `INVALID`.

## JUnit

`typhon run plan.yaml --junit results.xml` writes one test suite:

- one testcase per threshold (`classname="typhon.thresholds"`, named
  `<metric> <statistic> <comparison> <limit>`), failed when the threshold failed;
- one testcase per validity signal (`classname="typhon.validity"`), failed
  when the signal made the run invalid;
- a `verdict` testcase (`classname="typhon.run"`) that fails unless the
  run passed, so failed journeys and tool errors also fail the CI step.

## Per-request output

`--out-requests requests.csv` (or `.jsonl`) writes one row per request:

| Column | Meaning |
| --- | --- |
| `ts` | Completion time, RFC 3339 UTC |
| `scenario`, `step` | As in the metric labels |
| `vu` | The journey's index, unique per scenario across shards (the arrival index for open-loop scenarios); all requests of one journey share it |
| `status`, `error_class` | As in the metric labels |
| `latency_ms` | Intended-to-completed latency; empty (CSV) or `null` (JSONL) for a request with no completion |
| `bytes_sent`, `bytes_recv` | As in the byte counters |
| `worker` | Worker id, or `local` |
| `blocked_ms`, `dns_ms`, `connect_ms`, `tls_ms`, `sending_ms`, `waiting_ms`, `receiving_ms` | The request's canonical phases in milliseconds (3 decimals); empty (CSV) or omitted (JSONL) for a phase the adapter did not report. Protocol-specific phases are not written. |

`--sample-rate 0.1` keeps a random 10% of requests. Rows are written by a
background writer behind a 65,536-row buffer and the request path never
waits for it. If the writer falls behind, rows are dropped and counted: the
run prints a warning and the bundle's `requests_out.dropped` counter holds
the number.

## Worker heartbeats

In a distributed run each worker's heartbeat reports `in_flight_ops` (the
`typhon_in_flight` gauge) and `cpu_utilization`. `cpu_utilization` is the
process CPU time since the previous heartbeat, from getrusage, divided by
wall time and core count (0 to 1). It is 0 on platforms without getrusage
(Windows).

## History

`run --history DIR` appends the run to `DIR/history.jsonl`: run id, start
time, plan name, verdict and exit code, counters, and for each latency metric
its p50, p95 and p99, count, errors and rate. The record's `P99Nanos` is the
worst p99 across metrics. `typhon history list DIR` prints each run with
its metrics in readable units:

```
2026-12-11 10:00:00Z  PASS     run-1765000000  checkout  requests=1200 errors=3
    browse.get.latency_nano          p50=7.1ms p95=15.3ms p99=31.0ms  20.0/s  n=1200 errors=3
```

A directory that does not exist is an error (exit 3). An existing directory
with no history prints `empty`.

## Logs

`run`, `debug`, `local`, `controller` and `worker` take `--log-format text|json`
and `--log-level`. In JSON mode every stderr line is a structured record, and
the controller and workers add lifecycle events, with `run_id` and
`worker_id` fields. See [logging.md](logging.md).
