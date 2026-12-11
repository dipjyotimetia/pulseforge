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
  - {metric: 0, statistic: p99, comparison: lte, limit: 250ms, window: "10s.."}
```

```bash
pulseforge validate checkout.yaml
pulseforge run checkout.yaml --out evidence --html report.html
```

Only hosts in `allowHosts` (or `--allow`) are reachable. Every run stops at
`hardEnd`.

### Requests with headers and bodies

```yaml
      - name: add_to_cart
        op: http
        kind: post            # get, post, put, patch, delete, or request + method
        url: https://api.example.test/cart
        headers:
          Content-Type: application/json
          Authorization: "Bearer {{0}}"
        body: '{"sku": "{{1}}", "qty": 1}'
        timeout: 2s
```

`{{N}}` inserts session slot N (set by `set` steps, captures or data
sources). Every request also carries an `Idempotency-Key` header unique to
the run and operation.

A status of 400 or above fails the operation (and the journey) unless the
step lists it, as in `expectStatus: [200, 404]`. `onError: continue` keeps
the journey going after a failed operation.

### Secrets

Declare secrets once and use them in URLs, headers and bodies with
`{{secret.NAME}}`. Values are read when the run starts, never stored in the
plan or the evidence, and a secret that cannot be read stops the run with
exit 3 before any request is sent.

```yaml
secrets:
  - secret://env/API_TOKEN        # from the environment
  - secret://file/db-password     # from $PULSEFORGE_SECRETS_DIR (default: the scenario's directory)
...
        headers:
          Authorization: "Bearer {{secret.API_TOKEN}}"
```

In a distributed run each worker reads its own environment or secrets
directory, so on Kubernetes mount the Secret into the worker pods.

## Other protocols

| Op | Kinds | Backend |
| --- | --- | --- |
| `http` | get, post, put, patch, delete, request | HTTP/1.1 and HTTP/2 |
| `grpc` | unary | gRPC unary calls |
| `grpcstream` | bidi | gRPC bidirectional streams |
| `websocket` | websocket | WebSocket |
| `kafka` (sidecar) | produce, consume | Kafka (`adapters/kafka`) |
| `pubsub` | publish, pull | In memory; Google Cloud Pub/Sub when `PULSEFORGE_PUBSUB_PROJECT` is set (`PUBSUB_EMULATOR_HOST` for the emulator, `PULSEFORGE_PUBSUB_TOKEN` or the GCE/GKE metadata server for credentials). `group` is the subscription ID. |
| `temporal` | start_workflow, signal, query | In memory; a real cluster's HTTP API when `PULSEFORGE_TEMPORAL_HTTP` is set (with `PULSEFORGE_TEMPORAL_NAMESPACE`, `PULSEFORGE_TEMPORAL_TASK_QUEUE`, `PULSEFORGE_TEMPORAL_API_KEY`) |

The Pub/Sub and Temporal hosts must be in `allowHosts` like any target.

## Load models

| Workload | Model | Like |
| --- | --- | --- |
| `constant:N/s` | Open loop, evenly spaced arrivals | k6 constant-arrival-rate, JMeter Throughput Shaping |
| `poisson:N/s` | Open loop, random (seeded) gaps | Realistic independent users |
| `ramp:A-B/s` | Open loop, rate moves from A to B across the arrival budget | |
| `stages:` | Open loop, rate follows a piecewise-linear curve over time | k6 ramping-arrival-rate |
| `vus:N[,think=DUR][,rampUp=DUR]` | Closed loop: N users repeat the journey, optionally started evenly over `rampUp` | Locust users, JMeter thread groups with ramp-up, k6 constant-vus |
| `users:` with `stages` | Closed loop: the user count follows a piecewise-linear target | k6 ramping-vus, Locust load shapes |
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

Closed-loop users with a ramp: a fixed count started over a ramp-up, or a
user target that follows stages. Users above a falling target finish their
current iteration and stop.

```yaml
scenarios:
  - name: shoppers
    users: {count: 50, rampUp: 30s, think: 1s}
    steps: [...]
  - name: wave
    users:
      start: 0
      think: 500ms
      stages:
        - {duration: 1m, target: 100}
        - {duration: 5m, target: 100}
        - {duration: 30s, target: 0}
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

A scenario whose profile schedules more than 10,000 arrivals is refused
before any load is sent, with the number it would schedule, unless you pass
`--max-arrivals N --allow-high-load` with N at least that number. The cap
guards against typos like `constant:50000/s`. An explicit `--max-arrivals`
below what the profile schedules is honoured, with a warning, and the
arrivals it cuts are counted as `arrivals.truncated` in the evidence and the
summary, so a short run never passes for a full one.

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

### On one machine, or a few, in one command

`pulseforge local` is the lightweight way to go distributed: no Kubernetes,
no secrets to manage. It starts a controller in-process and worker
processes on this machine (one per core, up to 8, by default), shards the
plan across them, merges their evidence and exits with the fleet verdict:

```bash
pulseforge local checkout.yaml --processes 4
```

Separate processes spread the load over cores and each gets its own
connection pools and garbage collector, as Locust's `--processes` does.
To add other machines, give them slots with `--remote`; the command prints
what each machine runs, with a join token good for this run only:

```bash
pulseforge local checkout.yaml --processes 4 --remote 2 --listen 0.0.0.0:9090 --advertise 10.0.0.5:9090
# printed for you, run on each remote machine from a copy of the scenario files:
pulseforge worker --controller 10.0.0.5:9090 --token <join token> --subject <unique name> checkout.yaml
```

Remote machines need the same scenario and data files and the same
PulseForge build; the controller refuses a worker whose build or data
digest differs from the rest of the fleet. A worker process that dies after
the start leaves the others to finish, and the verdict is invalid (exit 2).
The plain-text control traffic of `local` suits a trusted network; for
anything else, use the controller and worker commands below with TLS.

### Controller and workers

One controller shards the plan across workers; each worker runs its shard
and uploads evidence; the controller merges histograms and computes one
fleet verdict.

```bash
export PULSEFORGE_SECRET=$(openssl rand -hex 32)
pulseforge controller checkout.yaml --workers 4 --auto \
  --max-arrivals 200000 --allow-high-load \
  --tls-cert server.crt --tls-key server.key
# where the secret lives, mint one token per worker, so workers never hold it
pulseforge token --role worker --subject worker-1 > worker-1.token
# on that worker host
PULSEFORGE_TOKEN=$(cat worker-1.token) pulseforge worker checkout.yaml \
  --controller ctrl:9090 --tls-ca ca.crt
```

Workers speak ConnectRPC to the controller over HTTP/2 (h2c without TLS).
A worker whose connection drops reconnects with the same identity, and
every heartbeat acknowledgement repeats the run state (started, paused,
stopped), so a command lost with the old connection still takes effect
within a heartbeat.

Heartbeats also measure each worker's clock against the controller's, NTP
style. Workers shift the scheduled start and hard end onto their own clock,
so shards line up even when host clocks disagree. The offsets show in the
dashboard, `/api/status`, `/metrics` and `merged/fleet.json`; pass
`--max-clock-skew 20ms` to make the verdict invalid when a worker's offset
is unmeasured or uncertain by more than that.

On Kubernetes, render Jobs instead:

```bash
kubectl create secret generic pulseforge-auth --from-literal=secret=$PULSEFORGE_SECRET
pulseforge provision checkout.yaml --image ghcr.io/dipjyotimetia/pulseforge:latest \
  --workers 4 --namespace load --tls-secret pulseforge-tls --mint-join-token | kubectl apply -f -
```

Only the controller pod holds the secret. Worker pods hold a join token,
which can do nothing but register workers of this one run; each pod
registers under its pod name and gets a worker token of its own back.
`--mint-join-token` writes the join Secret into the manifests. To keep it out
of them, create it yourself and leave the flag off:

```bash
kubectl create secret generic pulseforge-join \
  --from-literal=token=$(pulseforge token --role join --subject <run id>)
```

The run id is the scenario's `name:` field. Object names carry it
(`pulseforge-<run id>-controller`, `-worker`, `-scenarios`), so several runs
can share a namespace; with `--tls-secret` the certificate must name
`pulseforge-<run id>-controller.<namespace>.svc`. Workers mount only `ca.crt`
from that Secret. Pods run as the image's nonroot user under the
"restricted" Pod Security Standard with a read-only root filesystem, a
PodDisruptionBudget holds off node drains while the run is live, worker pods
lost to a disruption are replaced without using their crash budget, and
finished Jobs are cleaned up after an hour (workers) or a day (controller;
copy its evidence before then, or use `--evidence-claim`).

The scenario files ship in a ConfigMap together with the files they
include and their csv and jsonl data sources, laid out as they are on disk,
so relative paths resolve the same way in the pods (1 MB in all; build
larger data into the image).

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

`pulseforge import <format> <file>` writes a scenario to stdout:

| Format | Input | Notes |
| --- | --- | --- |
| `jmeter` | JMeter `.jmx` | Thread groups become `vus` scenarios (with their ramp-up) and the scheduler duration as the hard end; HTTP samplers keep defaults, header managers in scope, query/form arguments or raw bodies; timers become pauses or think time. Assertions, extractors, `${...}` variables and other unmapped elements are listed as comments. |
| `har` | Browser HAR capture | Replays document and API calls with methods, headers and bodies. `--include-assets` keeps images, CSS, fonts and scripts; `--keep-pauses` replays recorded gaps. Cookies and pseudo-headers are dropped. |
| `k6` | k6 script | `http.get/post/put/patch/del` calls, plus the `vus`, `duration` and `stages` options (stages become a ramping user target). |
| `vegeta` | Vegeta targets | `METHOD url` lines. |

Review imported files before running them: recorded auth headers are copied
as-is.
