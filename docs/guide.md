# PulseForge user guide

This guide covers installing PulseForge, writing a scenario, choosing a load
model, reading the verdict, and running distributed. For internals see
[architecture.md](architecture.md).

## Install

- **Binary:** download an archive for your platform from the GitHub release
  page, or `go install github.com/dipjyotimetia/pulseforge/cmd/pulseforge@latest`.
- **Container:** `docker run --rm ghcr.io/dipjyotimetia/pulseforge:latest version`.
  The image is distroless, runs as nonroot, and its entrypoint is `pulseforge`.

`pulseforge version` prints the build.

## A first scenario

```yaml
name: checkout
seed: 1
hardEnd: 60s
allowHosts: [api.example.test]
scenarios:
  - name: browse
    workload: constant:50/s
    overload: Drop          # Drop (default), Queue or Abort
    inFlight: 64            # concurrent journeys this scenario may have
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
  # metric is the index into metrics; limits are in nanoseconds.
  - {metric: 0, statistic: p99, comparison: lte, limit: 250000000, window: steady}
```

```bash
pulseforge validate checkout.yaml
pulseforge run checkout.yaml --out evidence --html report.html
```

Only hosts in `allowHosts` (or `--allow`) are reachable. Every run stops at
`hardEnd`.

## Load models

| Workload | Model | Like |
| --- | --- | --- |
| `constant:N/s` | Open loop, evenly spaced arrivals | k6 constant-arrival-rate, JMeter Throughput Shaping |
| `poisson:N/s` | Open loop, random (seeded) gaps | Realistic independent users |
| `ramp:A-B/s` | Open loop, rate moves from A to B across the arrival budget | |
| `stages:` | Open loop, rate follows a piecewise-linear curve over time | k6 ramping-arrival-rate |
| `vus:N[,think=DUR]` | Closed loop: N users repeat the journey | Locust users, JMeter thread groups, k6 constant-vus |
| `closed:N` | N arrivals at once (or spaced by the think time) | k6 shared-iterations |

Any open-loop workload takes `,weight=W` to scale its rate.

Staged profile: ramp from 0 to 200/s over 2 minutes, hold for 10 minutes,
ramp down over 1 minute.

```yaml
scenarios:
  - name: peak
    startRate: 0/s
    stages:
      - duration: 2m
        target: 200/s
      - duration: 10m
        target: 200/s
      - duration: 1m
        target: 0/s
    inFlight: 512
    steps: [...]
```

Open-loop arrivals are scheduled whether or not earlier ones finished, so a
slow target shows up as latency and missed arrivals instead of quietly
lowering the load (no coordinated omission). Closed-loop users measure what N
concurrent users experience; their iterations do not count toward the
missed-arrival or scheduler-lag gates.

### Concurrency

Journeys run on an executor pool sized from the scenarios' `inFlight`
ceilings (256 for a scenario without one, at most 4096). Override it with
`run --executors N`. A journey still running at the hard end is counted as
`interrupted`, not failed.

### Live metrics

`run --metrics-listen 127.0.0.1:9464` (and `worker --metrics-listen`) serves
Prometheus metrics for the length of the run: every counter as
`pulseforge_<name>_total` and each latency series as the
`pulseforge_latency_seconds` summary (p50 to p99.9).

### Arrival cap

A single run is capped at 10,000 arrivals per scenario unless you pass
`--max-arrivals N --allow-high-load`. The cap guards against typos like
`constant:50000/s`.

## Verdicts and exit codes

| Code | Meaning |
| --- | --- |
| 0 | Valid run, every objective passed |
| 1 | Valid run, an objective (threshold) failed or journeys failed |
| 2 | Invalid run: the generator could not keep its promises (missed arrivals over 0.1%, p99 scheduler lag over 2 ms, a worker lost, and so on) |
| 3 | Tool or configuration error |

The evidence directory holds the plan, counters, HDR histograms per metric,
`validity.json`, `objectives.json` and `summary.json`. `pulseforge report
<dir>` recomputes the summary from it.

## Distributed runs

One controller shards the plan across workers; each worker runs its shard
and uploads evidence; the controller merges histograms and computes one
fleet verdict.

```bash
export PULSEFORGE_SECRET=$(openssl rand -hex 32)
pulseforge controller checkout.yaml --workers 4 --auto \
  --max-arrivals 200000 --allow-high-load \
  --tls-cert server.crt --tls-key server.key
# on each worker host
PULSEFORGE_SUBJECT=$(hostname) pulseforge worker checkout.yaml \
  --controller ctrl:9090 --tls-ca ca.crt
```

On Kubernetes, render Jobs instead:

```bash
kubectl create secret generic pulseforge-auth --from-literal=secret=$PULSEFORGE_SECRET
pulseforge provision checkout.yaml --image ghcr.io/dipjyotimetia/pulseforge:latest \
  --workers 4 --namespace load --tls-secret pulseforge-tls | kubectl apply -f -
```

While a run is live, the controller's address also serves a dashboard at
`/` (paste a token from `pulseforge token --role viewer --subject you`), `GET /api/status` as JSON, and Prometheus gauges at
`/metrics`. Operators can stream the same status with the `Watch` RPC from
any Connect or gRPC client, for example:

```bash
buf curl --protocol grpc --header "Authorization: Bearer $TOKEN" \
  http://ctrl:9090/pulseforge.worker.v0.WorkerControl/Watch
```

The controller Job exits with the fleet verdict code. A worker that dies
mid-run is replaced, but the run is judged invalid (exit 2), because part of
the load was not offered as planned.

## Coming from other tools

`pulseforge import` converts Vegeta targets and simple k6 scripts into a
scenario.
