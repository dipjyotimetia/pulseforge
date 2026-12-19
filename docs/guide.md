# Typhon user guide

This guide covers installing Typhon, writing a scenario, choosing a load
model, reading the verdict, and running distributed. For internals see
[architecture.md](architecture.md).

## Install

Build from a checked-out revision with the version declared in [go.mod](../go.mod):

```bash
git clone https://github.com/dipjyotimetia/typhon.git
cd typhon
go build -o ./typhon ./cmd/typhon
./typhon version
```

The local lab needs no registry image or release archive. Put the compiled
binary on your PATH (or use its full path) for the `typhon` commands below.

## Try it locally

`typhon demo-server` starts the reference target on
`127.0.0.1:8088` (`--listen` picks another address, `--grpc ADDR` adds a gRPC
echo service). `typhon init DIR` writes a starter `scenario.yaml` and
`.typhon/allow` aimed at it; `--target URL` aims them at your own
service instead. Files that already exist are kept, and init says so.

```bash
typhon demo-server &
typhon init demo && cd demo
typhon run scenario.yaml --html report.html
```

For something closer to a real service, `typhon mock-server` serves a
small shop over several protocols with configured latency and error rates:
an HTTP API (login, products, cart, checkout), a WebSocket chat, gRPC unary
and bidi echo, and the Pub/Sub REST and Temporal HTTP APIs. It records
every request's service time (`/mock/stats`, `/metrics`), and
`typhon mock-server verify` checks a run's `summary.json` against that
record. [deploy/demo](../deploy/demo/README.md) runs it in Docker with a
Kafka broker, a mixed-protocol scenario, Prometheus, Grafana and Jaeger.

## A first scenario

```yaml
name: checkout
hardEnd: 60s
allowHosts: [api.example.test]
scenarios:
  - name: browse
    workload: constant:50/s
    overload: Drop          # Drop (default), Queue or Abort
    inFlight: 64            # concurrent journeys this scenario may have
    steps:
      - name: list
        op: http
        kind: get
        url: https://api.example.test/items
        timeout: 2s
thresholds:
  # Latency limits need a unit (250ms, 2s): a bare number is refused.
  # Counts take numbers, rates 0.01 or 1%.
  - {step: browse/list, p99: "<=250ms", window: "10s.."}
  - {step: browse/list, error_rate: "<1%"}
```

```bash
typhon validate checkout.yaml
typhon run checkout.yaml --out evidence --html report.html
```

Every op step is measured: reports, `summary.json` and Prometheus show
latency, rate and errors for each step without a `metrics:` entry. List a
step under `metrics:` to set a threshold on it or to measure something other
than `latency_nano` (`service_nano`, `ttfb_nano`). An unnamed op step is
reported as `L<line>_<kind>`, such as `L31_post`; name steps to get readable
reports.

Scenario and step names become evidence file names (`<scenario>.<step>.latency_nano`),
so `validate` refuses (PF009) a name with `/`, `\` or a control character, a
scenario and step name pair too long for one file name (238 bytes
together, less a threshold window), and two steps whose `<scenario>.<step>`
coincide (scenario `api.v2` step `list` and scenario `api` step `v2.list`).
Write `GET /items` as `GET_items`; the importers already do.

A journey ends after its last step; `end: true` ends it earlier (before a
`fork` branch's steps, say). A trailing `loop` or `jumpIf` that could run
past the last step is refused with PF002. Each scenario needs `workload`,
`stages` or `users` (PF016). `seed` defaults to 1.

Only hosts in `allowHosts` (or `--allow`) are reachable. Every run stops
scheduling at `hardEnd`; see [Concurrency](#concurrency) for what happens to
journeys still in flight.

A threshold names its step as `scenario/step` (or `scenario:` and `step:`;
a step name unique in the plan needs no scenario) and one statistic with
its limit: `p50`, `p90`, `p95`, `p99`, `p999`, `max`, `mean`, `count`,
`errors` or `error_rate`, written `"<250ms"`, `"<=1%"`, `">100"`.
`measure: service_nano` (or `ttfb_nano`) judges another measure. The long
form, `{metric: N, statistic: p99, comparison: lte, limit: 250ms}` with
`N` an index into `metrics:`, still works. A threshold on a step that ran
no operation fails (`errors`, `error_rate` and the latency statistics
alike) rather than passing on nothing.

`abortOnFail: true` stops the run as soon as the threshold fails, checked
every second, rather than at the end; `abortGrace: 30s` waits that long
into the run before it may abort. An aborted run exits 1 and its summary
says which threshold stopped it.

### Requests with headers and bodies

<!-- fragment -->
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

`{{name}}` inserts a variable: a data column, a capture's `as:` name, a
`set: {var: ...}` or a name under the scenario's `vars:`. The numbered
form `{{N}}` (session slot N) still works. Every request also carries an
`Idempotency-Key` header unique to the run and operation.

Values that come from slots or data are often not safe to paste into a
URL or a JSON body: a search term with `&` splits a query parameter, and a
name with a quote breaks `body: '{"name": "{{0}}"}'`. Three fields encode
the substituted value for where it goes:

<!-- fragment -->
```yaml
      - name: search
        op: http
        kind: get
        url: https://api.example.test/search?page=1
        query: {q: "{{0}}", tag: [new, "{{1}}"]}   # appended, URL-encoded; a list repeats the name
      - name: login
        op: http
        kind: post
        url: https://api.example.test/login
        form: {user: "{{0}}", password: "{{secret.PASSWORD}}"}   # application/x-www-form-urlencoded
      - name: order
        op: http
        kind: post
        url: https://api.example.test/orders
        json: {sku: "{{1}}", qty: 2, gift: false}   # application/json, strings escaped
```

`form` and `json` set `Content-Type` unless `headers` does, and a step has
at most one of `body`, `form` and `json`. In `json`, numbers and booleans
written in the YAML stay numbers and booleans; a substituted value is
always a string.

`multipart` sends `multipart/form-data`: text fields and files read from
beside the scenario (relative paths inside its directory, at most 1 MiB
each, embedded in the plan when it compiles):

<!-- fragment -->
```yaml
      - name: upload
        op: http
        kind: post
        url: https://api.example.test/documents
        multipart:
          title: "Report for {{user}}"
          file: {file: report.pdf, filename: q3.pdf, contentType: application/pdf}
```

A status of 400 or above fails the operation (and the journey) unless the
step lists it, as in `expectStatus: [200, 404]`. `onError: continue` keeps
the journey going after a failed operation.

### Secrets

Declare secrets once and use them in URLs, headers and bodies with
`{{secret.NAME}}`. Values are read when the run starts, never stored in the
plan or the evidence, and a secret that cannot be read stops the run with
exit 3 before any request is sent.

<!-- fragment -->
```yaml
secrets:
  - secret://env/API_TOKEN        # from the environment
  - secret://file/db-password     # from $TYPHON_SECRETS_DIR (default: the scenario's directory)
...
        headers:
          Authorization: "Bearer {{secret.API_TOKEN}}"
```

In a distributed run each worker reads its own environment or secrets
directory, so on Kubernetes mount the Secret into the worker pods.
`secret://env/` refuses names starting with `TYPHON_` (any case): those
hold Typhon's own credentials, such as the worker join token.

## Journey flow, data and checks

A journey runs its steps top to bottom. Each step has exactly one verb, plus
an optional `name` that other steps can target and that labels the step in
the failure breakdown. Expressions are [CEL](https://cel.dev) over the
journey's variables by name.

Variables are declared, never guessed: a data source's columns (`user`
from a CSV header, `n` from a generator), a capture's `as:`, a
`set: {var: ...}`, or a name listed under the scenario's `vars:`. They are
strings. A misspelled name is refused when the scenario compiles. Under the
hood each name is a numbered session slot, and the older `slot0`/`{{0}}`
spelling still works.

```yaml
name: flow
seed: 1
hardEnd: 30s
allowHosts: [api.example.test]
dataSources:
  - {location: "range:1-1000", format: generator, selection: sequential}
scenarios:
  - name: shop
    workload: constant:5/s
    vars: [visits]
    steps:
      - name: login
        op: http
        kind: post
        url: https://api.example.test/login
        json: {user: "u{{n}}"}
        expectStatus: [200]
        captures:
          - {type: json_pointer, rule: /token, as: token}
        checks:
          - 'token != ""'
          - {name: has_token, expr: 'size(token) > 10'}
      - set: {var: visits, value: "0"}
      - name: browse
        loop:
          count: 3
          steps:
            - name: item
              op: http
              kind: get
              url: https://api.example.test/items/{{n}}
              headers: {Authorization: "Bearer {{token}}"}
              onError: continue
            - pause: 1s-3s
      - if: 'n == "1"'
        then:
          - name: first_user
            op: http
            kind: get
            url: https://api.example.test/welcome
        else:
          - pause: 100ms
      - jumpIf: {expr: 'n == "2"', target: done}
      - fork: {entry: audit}
      - name: cart
        check: 'token != ""'
      - join: true
      - name: done
        assert: 'token != ""'
      - end: true
      - name: audit
        op: http
        kind: get
        url: https://api.example.test/audit
      - end: true
thresholds:
  - {metric: checks, statistic: rate, comparison: gte, limit: 99%}
  - {metric: checks.has_token, statistic: rate, comparison: gte, limit: 0.95}
```

| Step | What it does |
| --- | --- |
| `op` | Sends a request (`http`, `grpc`, ...). `kind`, `url`, `headers`, `body`, `timeout`, `expectStatus`, `onError: continue`, `captures`, `checks`. |
| `set` | `{var: name, value: "text"}` or `{var: name, expr: "cel"}` (`slot: N` in place of `var`). |
| `if` | Run `then:` steps when the CEL expression is true, else the optional `else:` steps. |
| `assert` | A CEL expression; false fails the journey (named steps show in the failure breakdown). |
| `check` | A soft assertion: counted, never fails the journey. `checks:` on an `op` step adds checks after the request. |
| `jump` / `jumpIf` | Go to the named step, always or when `expr` is true. |
| `loop` | Run `steps` `count` times. |
| `fork` / `join` | Start a branch at the named `entry` step (it runs to its own `end`); `join: true` waits for the branches (`policy: abort` cancels them instead). |
| `pause` | Wait a duration (`500ms`) or a uniformly drawn time in a range (`1s-3s`). |
| `end` | Finish the journey. |

Expressions can use CEL's standard operators and string functions plus
`sha256`, `hmac_sha256(key, msg)`, `base64_encode`/`base64_decode`,
`hex_encode`/`hex_decode`, `url_encode` (a query value or form field),
`url_path_escape` (one path segment, as in
`set: {var: path, expr: 'url_path_escape(user)'}` before `url: .../users/{{path}}`),
`format_time_unix_nano(ns, layout)`, `uuid_from_seed(a, b, c)` and
`seeded_random(a, b, c)`, and the variables `seed`, `shard` and
`arrival_index`.

**Captures** copy part of a response into a variable (`as: name`): `json_pointer` (`/token`),
`header` (`X-Request-Id`), `regex` (first group) or `body`. A capture that
does not match fails the journey as `capture_missing`.

**Data sources** fill slots before the journey starts: the columns of every
source, in order, take slots 0, 1, 2 and so on. `csv` needs a header row;
`jsonl` uses the keys of the first line; `generator` with `range:A-B` yields
one column (`n`), made on demand, so a range of any size costs no memory.
`selection` is `cycle` (default), `sequential`, `unique` (each row once;
journeys that find none fail as `data_exhausted`, and a closed-loop user
that hits it stops rather than loop on the same failure) or
`random`; `partition` (`shard`, `unique`, `none`, `shared`) controls how
distributed workers split the rows. CSV and JSONL files are read row by
row, and each process keeps only its own shard's rows, so a worker of an
N-way fleet holds about 1/N of a partitioned file.

<!-- fragment -->
```yaml
dataSources:
  - {location: users.csv, format: csv, selection: unique}
includes: [common/hosts.yaml]   # merged into this file; paths stay inside the scenario root
hooks:
  setup: ["./seed-db.sh"]
```

`typhon run` and `typhon local` run `hooks.setup` before the load and
`hooks.teardown` after it, each as a shell command in the scenario's
directory with `TYPHON_RUN_ID` set. A failing setup stops the run with
exit 3; teardown runs even when the load fails. Every teardown hook runs,
even after an earlier one fails. A failed teardown hook is printed as
`teardown hook failed`, and a run that would otherwise exit 0 exits 3, since
the next run would start from an environment this one did not clean up. A
run that already failed keeps its exit code. The verdict and the evidence
bundle are written before teardown and do not change. To ignore a hook's
failure, end its command with `|| true`. `typhon controller` does not run
hooks and warns that it skipped them.

**Checks** are reported as `checks 98.5% (985/1000)` with one line per check
in the run summary. Use the `checks` metric (all checks) or `checks.<name>`
(one named check) in thresholds, with `statistic: rate` (pass fraction) or
`count`. A run whose `checks` threshold is not met exits 1.
A window such as `window: '30s..'` selects checks by their journey's intended
start time. Named checks store counts in `checks.<name>.total` and successes in
`checks.<name>.pass`. The names `pass` and `total` are safe to use.

## Other protocols

| Op | Kinds | Backend |
| --- | --- | --- |
| `http` | get, post, put, patch, delete, request | HTTP/1.1, and HTTP/2 over TLS by default |
| `grpc` | unary | gRPC unary calls: raw bytes (`body`, `message_b64`) or protobuf JSON (`json`) |
| `grpcstream` | bidi | gRPC streams: `mode: bidi` (default), `server` (read until the server ends) or `client` |
| `websocket` | websocket, ws_connect, ws_send, ws_receive, ws_close | WebSocket: one-shot, or a connection kept for the journey |
| `kafka` | produce, consume | Kafka, run in-process. Brokers from `adapters.kafka.brokers` or `TYPHON_KAFKA_BROKERS` |

Google Cloud Pub/Sub (publish, pull) and Temporal (start_workflow, signal,
query) are sidecar adapters in `extensions/`, not part of the core binary:
build them with `make adapters` and declare them under `adapters:`, as
[adapters.md](adapters.md#adapters-in-this-repository) shows. For Pub/Sub,
`group` is the subscription ID.

The Kafka host must be in `allowHosts` like any target. A plan that uses
Kafka without brokers configured stops with exit 3 before any load; with
`--lab` it uses an in-memory stand-in instead and prints a warning.

Fields beyond `url`, `headers` and `body` go in `payload`. String values
are templates like `url`:

<!-- fragment -->
```yaml
      - {op: kafka, kind: produce, payload: {topic: orders, key: "{{0}}", value: '{"sku":"{{1}}"}'}}
      - {op: kafka, kind: consume, payload: {topic: orders, group: checker, count: 1, match: "{{1}}"}, timeout: 5s}
      - {op: grpc, kind: unary, url: '{"target":"api:443","method":"/shop.Cart/Add","json":{"sku":"x"}}'}
```

`consume` captures the first record's `topic`, `partition`, `offset`, `key`
and `value`, plus `messages` and `count`. Consume ops on one topic and
group share a single group member for the run, so an op does not wait for a
group join; each record goes to one op, and only records an op took are
committed. A gRPC `json` request needs the
method's schema: from `adapters.grpc.protoset` (a `FileDescriptorSet` from
`buf build -o x.binpb` or `protoc --include_imports --descriptor_set_out`)
or, by default, the server's reflection service. The response is then in
the `json` capture (`/json/<field>`); `message_b64` keeps the raw bytes.

WebSocket sessions keep one connection per journey (or per `conn` name)
until `ws_close` or the end of the journey:

<!-- fragment -->
```yaml
      - {op: websocket, kind: ws_connect, url: 'wss://chat.example.com/ws', headers: {Authorization: "Bearer {{0}}"}, payload: {subprotocols: [chat.v2]}}
      - {op: websocket, kind: ws_send, body: '{"type":"join"}'}
      - {op: websocket, kind: ws_receive, payload: {match: '"joined"'}, timeout: 5s}
      - {op: websocket, kind: ws_close}
```

`ws_receive` waits for `count` messages (default 1) that contain `match`
(any message without it). `ws_connect` reports the upgrade's `blocked`, `dns`, `connect`, `tls`,
`sending`, `waiting` and `receiving` phases, like an HTTP request; `ws_receive` reports the time since the last send as
`rtt`. `ws_send` takes `binary: true` or `message_b64` for binary frames;
binary messages are captured base64-encoded with `body_encoding: base64`.

### Your own adapters: databases, cloud SDKs, any protocol

Anything not listed above is an adapter you declare in the scenario, a
sidecar in any language that the run starts and routes ops to:

<!-- fragment -->
```yaml
adapters:
  orders-db:
    sidecar: {command: [./bin/typhon-sql]}   # pinned in adapters.lock
    kinds: [query, exec, tx]
    options: {driver: spanner, dsn: 'secret://env/ORDERS_DSN'}
```

Ops then use `op: orders-db, kind: query, payload: {sql: ..., args: ...}`.
A ready-made adapter for any `database/sql` driver (Spanner, PostgreSQL,
MySQL and their managed versions on every cloud) is in
`extensions/sql-adapter`. See [adapters.md](adapters.md) for declaring,
pinning and writing adapters.

### Adapter options and TLS

The `adapters` block sets per-protocol options. Each protocol takes a `tls`
block (for `http`, `grpc`, `grpcstream`, `websocket`, `kafka`), and
`tls.hosts.<host>` overrides it for one host:

<!-- fragment -->
```yaml
adapters:
  http:
    http2: true              # default; false keeps HTTP/1.1 over TLS
    proxy: http://proxy.internal:3128
    defaultTimeout: 30s      # for steps without a timeout (default 60s)
    maxBody: 10485760        # bytes kept for captures (default 1 MiB)
    maxConnsPerHost: 200     # default: no cap
    maxIdleConnsPerHost: 512 # default: the run's concurrency
    transportShards: 8       # connection pools (default: grows with load)
    connectionMode: shared   # or perUser: each user's own connections
    localAddrs: [10.0.0.11, 10.0.0.12]   # source IPs to rotate over
    tls:
      caFile: certs/ca.pem   # relative to the scenario file
      certFile: certs/client.pem   # mutual TLS
      keyFile: certs/client-key.pem
      minVersion: "1.3"      # default 1.2
      hosts:
        legacy.example.com: {serverName: legacy.internal, insecureSkipVerify: true}
  grpc:
    connsPerTarget: 8
    defaultTimeout: 5s
    protoset: protos/api.binpb
    tls: {caFile: certs/ca.pem}   # or tls: true for system roots
  grpcstream: {connsPerTarget: 4, defaultTimeout: 30s, tls: true}
  websocket: {defaultTimeout: 30s, maxMessage: 4194304}
  kafka:
    brokers: [kafka-1:9093, kafka-2:9093]
    tls: {caFile: certs/kafka-ca.pem}
    sasl: {mechanism: SCRAM-SHA-512, username: loadtest, password: secret://env/KAFKA_PASSWORD}
```

A response body over `maxBody` is not an error: the op keeps its status,
the capture holds the first `maxBody` bytes with `truncated: true`, and up
to 64 MiB more is read and discarded so the connection is reused (a longer
body closes it). A non-UTF-8 body is captured base64-encoded with
`body_encoding: base64`. A `Host` header sets the request's Host (virtual
hosts).

HTTP connections:

- **`transportShards`**: the HTTP adapter keeps several connection pools
  and pins each journey (or each closed-loop user, for the run) to one, so
  its connections are reused. Without the option, requests start on one
  pool and spread over one more per 64 requests in flight, never
  shrinking, up to the CPUs the process uses: a low-rate run reuses its
  connections, and a busy one does not contend on one pool's lock. An
  HTTP/2 target sees about one connection per pool in use. A number sets
  that many pools from the start; with `maxConnsPerHost` and no
  `transportShards` one pool is kept, so the cap is exact.
- **`connectionMode: perUser`** gives every closed-loop user (and every
  open-loop journey) connections of its own, like separate browsers. Use
  it for HTTP/2 or gRPC-over-HTTP/2 targets behind a connection-level load
  balancer, where multiplexing every user over a few connections pins the
  load to a few backends. An open-loop journey's connections close when it
  ends (expect a handshake per journey); a user's close when it ramps down
  or finishes. `shared` is the default.
- **`localAddrs`** lists source IP addresses (configured on the
  generator's interfaces) that new connections rotate over, per address
  family. One source IP has about 28,000 ephemeral ports per destination
  with the default Linux range; more addresses hold more connections to
  one target. An invalid address fails the run at start.
- **`maxIdleConnsPerHost`** overrides how many idle connections each pool
  keeps per host (by default, the run's concurrency).

HTTP responses are kept for captures only on steps that need them (their
own captures, or a later `bind:` can read them). gRPC streams spread a
target's streams over `connsPerTarget` connections (1 to 1024, default 4;
a journey's streams share one), like unary gRPC.

## Load models

| Workload | Model | Like |
| --- | --- | --- |
| `constant:N/s` | Open loop, evenly spaced arrivals | k6 constant-arrival-rate, JMeter Throughput Shaping |
| `poisson:N/s` | Open loop, random (seeded) gaps | Realistic independent users |
| `ramp:A-B/s` | Open loop, rate moves from A to B across the arrival budget | |
| `stages:` | Open loop, rate follows a piecewise-linear curve over time | k6 ramping-arrival-rate |
| `vus:N[,think=DUR][,rampUp=DUR][,iterations=K]` | Closed loop: N users repeat the journey, optionally started evenly over `rampUp`, each at most K times when `iterations` is set; `think` may be a range such as `1s-3s` | Locust users, JMeter thread groups with ramp-up and a loop count, k6 constant-vus and per-vu-iterations |
| `users:` with `stages` | Closed loop: the user count follows a piecewise-linear target | k6 ramping-vus, Locust load shapes |
| `closed:N` | A fixed batch: all N arrivals are due at t=0 (a burst), none after. Not a closed loop; `run` warns. For N repeating users use `users: {count: N}` | k6 shared-iterations |

Any open-loop workload takes `,weight=W` to scale its rate. Rates and
weights must be greater than 0 (`ramp:0-50/s` is refused; use `stages:` with
`startRate: 0/s` to ramp up from zero).

In a distributed run each worker of a `poisson:` scenario draws its own
seeded stream at the rate divided by the worker count, so a worker's cost
grows with its own arrivals only. The arrival law is the same, but the
per-arrival times differ from a standalone run with the same seed (and
from earlier releases): compare such runs statistically, not arrival by
arrival. `arrival_index` stays unique across the fleet but can have gaps.
A standalone run is unchanged.

Staged profile: ramp from 0 to 200/s over 2 minutes, hold for 10 minutes,
ramp down over 1 minute.

<!-- fragment -->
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

A run lasts `hardEnd` (30s when the plan sets none, or `--duration`), not
the length of its stages, so give this plan `hardEnd: 13m` or more. When a
scenario's stages or user ramp last longer than the run, `run`, `local`,
`controller` and `provision` print a warning that names the scenario, and
the arrivals designed after the end are counted as `arrivals.beyond_end` in
the evidence and the summary. A short smoke run of a long profile still
passes; to fail it in CI instead, add `--gate arrivals.beyond_end=lte:0`.

A standalone run's clock starts after setup (setup hooks, data loading,
secrets, adapter start-up), so a slow setup does not eat into `hardEnd`.
Setup is still bounded by the run's length (hard end plus graceful stop),
and `run.json` records how long it took as `setup_nano`. A run with an
absolute `hardEnd`, and a fleet worker, keep the deadline they were given,
so setup comes out of it. A run that offered no load at all is invalid
(`no_load_offered`).

Closed-loop users with a ramp: a fixed count started over a ramp-up, or a
user target that follows stages. Users above a falling target finish their
current iteration and stop.

<!-- fragment -->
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

`iterations` caps how many times each user runs the journey:
`users: {count: 50, iterations: 10}` runs each of the 50 users 10 times
and then stops it, so the run ends when every user is done or at
`hardEnd`, whichever comes first. A failed iteration counts as one. The
cap is per user, and in a distributed run each worker caps its own users.
The evidence records `vu_iterations_planned`, and `vu_iterations_not_run`
when the run ended before every iteration started. The summary shows how
many of the planned iterations the capped users ran. A run cut short this
way is not invalid by default; add `--gate vu_iterations_not_run=lte:0` to fail it.
`iterations` goes with `count`, not with `stages`
([ADR-021](adr/ADR-021.md)).

Think time and pauses may be ranges: `think: 1s-3s` on users, or a step
`pause: 1s-3s`, waits a uniformly drawn time in the range (Locust's
`between(1, 3)`). The draws are seeded by the plan's `seed`, so a rerun
waits the same way.

Open-loop arrivals are scheduled whether or not earlier ones finished, so a
slow target shows up as latency and missed arrivals instead of quietly
lowering the load (no coordinated omission). Closed-loop users measure what N
concurrent users experience; their iterations do not count toward the
missed-arrival or scheduler-lag gates.

### Concurrency

Open-loop journeys run on an elastic executor pool. It starts at the sum
of the scenarios' `inFlight` ceilings (at most 256) and adds an executor
whenever an arrival waits with none idle, up to the sum of the `inFlight`
ceilings, plus, for a scenario without one, a limit from the memory limit
(the Go memory limit / 64 KiB, between 1,024 and 100,000; 100,000 when no
limit is known). Executors idle for 5 seconds are retired. `--executors N`
on `run`, `worker` or `local` fixes the pool at N instead. Closed-loop
users each run on their own goroutine and do not use the pool.

How long a handed-over arrival waits for an executor is the
`queue_wait_nano` series, and the `p99_queue_wait` gate (5 ms) makes a run
invalid when it is too long: the target then saw less than the plan. With
the elastic pool that happens only when the pool reached a scenario's
`inFlight` (raise it to about rate x latency) or the generator is short of
CPU (add workers).

At `hardEnd` no new arrival or user iteration starts. Journeys in flight
(and arrivals already handed to the executor queue) get a **graceful stop**,
30s by default, to finish; the run ends as soon as nothing is left. Set it
per scenario with `gracefulStop: 10s` (the run uses the largest) or for the
run with `run --graceful-stop 10s` (`0s` cancels at once). When it expires,
journeys still running are counted as `interrupted` and queued arrivals that
never started as missed (`missed_arrival.hard_end`).

A request still waiting for its answer when the graceful stop expires
(sent before the hard end, unanswered through the whole graceful stop) is
a failed request of error class `cut_off`: it counts in `ops.total`,
`ops.failed`, the step's errors and `error_rate`, Prometheus, OTLP and
`--out-requests`, and its latency is recorded as the time until the cut,
a lower bound. So a target that hangs requests cannot pass with 0%
errors. Every other request the end cuts (with no graceful stop, sent late
in it, or when the run was stopped early by `abortOnFail`, an overload
abort or a signal) is counted only in `ops.cut_off`, outside the request
totals and latency, and shown in the summary as `cut off .. N in flight at
the end, not counted as requests`. `--gate ops.failed.cut_off=lte:N`
bounds the first kind. A distributed run
(`controller`, `worker`, `local`) behaves the same: workers stop new arrivals
at the fleet's hard end, journeys in flight get the plan's graceful stop, and
the controller waits that long after the hard end before it expects uploads.
Only an absolute plan hard end (a Unix-nanosecond `hardEnd`) leaves no graceful
stop.

An op step without a `timeout` gets its adapter's `defaultTimeout` when the
plan sets one (`adapters.http.defaultTimeout`, and so on), else 60s, so a
target that never answers fails the op as `timeout` instead of holding the
journey.

Under `overload: Queue`, an arrival that has to wait for the `inFlight`
ceiling is sent late and counted in `in_flight_ceiling_hit` (a validity
gate), as a drop at the ceiling is under `Drop`.

### Data partitioning

A data source's `partition` decides what each shard of a distributed run
sees: `shard` (the default) deals rows round-robin so shards get disjoint
rows, `unique` splits by the first column's hash after removing duplicates,
and `none` (or `shared`) gives every shard every row. A partitioned source
with fewer rows than shards is loaded with a warning, since some shards get
no rows. `selection: unique` cannot be combined with `partition: none`. A
`generator` range is split by position (value i goes to shard i mod N)
under both `shard` and `unique`: its values are distinct, so the parts are
disjoint and cover the range.

### Live metrics

`run --metrics-listen 127.0.0.1:9464` (and `worker --metrics-listen`) serves
Prometheus metrics during the run: `typhon_requests_total` by scenario,
step, status and error class, the `typhon_request_duration_seconds`
histogram, journeys by outcome, VUs, in-flight ops, bytes sent and received,
dropped arrivals and scheduler lag. Each step's error series exist from the
start at 0, so `rate()` and alerts see the first errors. `--metrics-linger 30s` keeps the endpoint
up after the run so the last scrape sees final values (default 0 for `run`,
15s for `worker`). `--prom-remote-write URL` pushes the same series every 5s
and once at the end. Every run also writes `summary.json` into its evidence
directory; `--junit FILE` writes thresholds and validity signals as JUnit, and
`--out-requests FILE.csv|.jsonl` writes one row per request.
`--otel-endpoint host:port` sends OTLP traces (and metrics, unless
`--otel-metrics=false`) and puts a W3C `traceparent` on requests. Releases
before the current metric set exported `typhon_<counter>_total` and a
`typhon_latency_seconds` summary; those series are gone. Details:
[observability.md](observability.md). `--log-format json` turns stderr into
structured JSON records ([logging.md](logging.md)).

### Arrival cap

A run whose profile schedules more than 100,000,000 arrivals in all (or
whose `--max-arrivals` is above 100,000,000) is refused before any load is
sent, with the number it would schedule, unless you pass
`--allow-high-load`. The cap is a typo guard, not a size limit: a one-hour
soak at 20,000/s (72,000,000 arrivals) runs without the flag, while an
extra zero or two, as in `constant:5000000/s` for 30 seconds, is caught.
In a fleet the cap counts the whole fleet's arrivals. Closed-loop users do
not count toward it. An explicit `--max-arrivals N` caps each scenario at N arrivals:
below what the profile schedules it is honoured, with a warning, and the
arrivals it cuts are counted as `arrivals.truncated` in the evidence and the
summary, so a short run never passes for a full one.

## Verdicts and exit codes

| Code | Meaning |
| --- | --- |
| 0 | Valid run, every objective passed |
| 1 | Valid run, an objective (threshold, enforced SLO) failed, or journeys that no SLO covers failed |
| 2 | Invalid run: the generator could not keep its promises (missed arrivals over 0.1%, p99 scheduler lag over 2 ms, p99 executor queue wait over 5 ms, requests that failed for lack of open files or local ports, more than 5% of journeys interrupted at the hard end, no load offered, a worker lost, and so on) |
| 3 | Tool or configuration error, or a setup or teardown hook failed |

The default validity gates are:

| Signal | Limit | Invalid when |
| --- | --- | --- |
| `missed_arrival_rate` | 0.1% (`--gate ci`: 1%) | arrivals due inside the window that never started |
| `p99_scheduler_lag` | 2 ms (`--gate ci`: 10 ms) | the scheduler handed arrivals over late |
| `p99_queue_wait` | 5 ms (`--gate ci`: 20 ms) | handed-over arrivals waited for a free executor |
| `in_flight_ceiling_hit` | 0 | an arrival met a scenario's `inFlight` ceiling |
| `adapter_backpressure_time_fraction` | 1% | the generator waited for sidecar adapter credits |
| `interrupted_journey_rate` | 5% | journeys were cut off at the hard end with a request the target left unanswered |
| `generator_resource_faults` | 0 | a request failed because this machine ran out of open files or local ports (error class `generator_fault`) |

and, beyond the gates, `no_load_offered` (the plan meant to send load and
nothing was scheduled or started; check that setup does not take the whole
run) and, in a fleet, the worker records below. Those are not gates: a run
that sent nothing cannot pass, so `--gate` cannot turn them off.

Scheduler lag is measured from an arrival's intended time to when the
scheduler hands it to the executor queue; the wait for a free executor is a
separate series, `queue_wait_nano`. With fewer than 100 samples the p99 is
just the largest one, so the lag and queue-wait gates then tolerate a
single sample over the limit (two or more still fail); the reported value
is always the true p99. `interrupted_journey_rate` ignores a single
interrupted journey, and makes a run against a target that never answers
invalid instead of passing. It is the larger of two rates: interrupted over
started journeys for the whole run, and, with a graceful stop, journeys cut
with a hanging request over those started in the last op timeout plus
graceful stop, so a long run's early journeys do not dilute it.

A failed request whose cause is the generator (`EMFILE`, `ENFILE`,
`EADDRNOTAVAIL` or `EADDRINUSE` from Typhon's own dial, socket or file
call) never counts against the target: the run is invalid instead. A
target's error text that says "too many open files" is the target's
failure.

A latency objective (p50 to p999, min, max, mean) on a step whose every
request failed fails, even when the failures were fast: it timed failures
only, so the reason says a latency objective needs successful requests.
With at least one success it reads every sample, failures included. The
summary adds a `└ succeeded only` row with the successful requests'
percentiles under a step with errors, and the HTML report has `p95 ok` and
`p99 ok` columns. A `count` threshold counts every operation of the step,
including failures that never got a latency sample.

The JSON verdict that `run` and `report` print, and `summary.json`, carry
`exit_code`, `invalid`, `objective_fail` (an objective failed) and
`journey_fail` (journeys that no SLO covers failed a run whose objectives
all passed). Read `exit_code` to gate CI. A run stopped by `abortOnFail` is
an objective failure.

The evidence directory holds the plan, counters, HDR histograms per metric,
`validity.json`, `objectives.json` and `summary.json`. `typhon report
<dir>` recomputes the verdict from it and prints it as JSON, `--text`
prints the readable summary again (on stderr), and `report <dir> --html
out.html` writes a self-contained HTML report (charts over time, per-step
latency table, status codes, thresholds; `--apdex-t` sets the APDEX
threshold, default 500ms, and `--title` the page title). It works on a
single-run directory and on a distributed run's
`<evidence-dir>/<plan>-<time>-<suffix>` (or its `merged/`) directory. See
[reporting.md](reporting.md) for everything the report and `summary.json`
hold.

Durations and rates are over the **send window**: from the start to the
hard end (or to the natural finish when every user was done earlier). The
graceful drain after it, while journeys in flight finish, is shown
separately (`+ 2s drain` in the summary header, a "Drain" row in the
report) and is not in any rate. `run.json` records `send_window_nano` and
`drain_nano`, and `summary.json` `send_window_s` and `drain_s`;
`duration_s` stays the whole collection window. Peak in flight and peak
VUs are true high-water marks within each interval, not the readings at
its end.

While a run executes, stderr shows a progress line: elapsed / total,
requests per second and p95 over the last window, errors so far, journeys
in flight and missed arrivals. It refreshes in place on a terminal and
prints every 5 seconds otherwise; `--quiet` turns it off.

### SLOs, error budgets and burn rate

Thresholds judge one statistic. `slos:` states service level objectives
the SRE way: an SLI (good events over valid events), an objective, and
the error budget the objective leaves.

<!-- fragment -->
```yaml
slos:
  - name: pay-availability
    scenario: checkout
    step: pay              # omit to judge the scenario's journeys
    sli: availability      # good: the op (or journey) succeeded
    objective: 99.9%
  - name: pay-latency
    scenario: checkout
    step: pay
    sli: latency           # good: succeeded within threshold
    threshold: 300ms
    objective: 99%
    window: "30s.."        # optional, step SLOs only (skip the warm-up)
  - name: checkout-journeys
    scenario: checkout
    sli: availability
    objective: 99.5%
    enforce: false         # report only
```

Each SLO is an **SLA** by default: missing its objective fails the run
(exit 1) in a standalone and a distributed run alike. `enforce: false`
keeps it as a reported SLO that never fails the run.

Rules the compiler checks:

- `name` is 1 to 64 letters, digits, `_`, `.` or `-`, unique in the plan.
- `scenario` names a scenario; `step`, when set, names one of its op steps.
  Without `step` the SLO judges the scenario's journeys.
- `objective` is above 0% and below 100% (100% leaves no budget), as a
  percentage or a fraction (`0.999`).
- `threshold` is required for `sli: latency` and refused for
  `sli: availability`.
- `window` (such as `30s..` to skip the warm-up) is for step SLOs only.

What counts:

- Valid events are a step's operations, or a scenario's completed and
  failed journeys (interrupted journeys are left out).
- A failed event is never good. For a latency SLI the run counts the
  operations that succeeded within the threshold exactly, in the counter
  `<scenario>.<step>.latency_nano.slo_good.<threshold ns>`.
- An enforced SLO with no valid events fails the run (nothing showed the
  objective was met); a report-only one shows "no data" and passes.

**The error budget replaces "any failure fails the run".** Without SLOs a
single failed journey fails a passing run (exit 1). A scenario that has an
SLO (on itself or on one of its steps, enforced or not) is judged by it
instead: failures within the budget pass. Failed journeys of a scenario
without an SLO still fail the run.

The end-of-run summary, the HTML report and `summary.json` (`slos`) show
for each SLO the attained SLI, the **error budget** ((1 - objective) x
valid events), how much of it the run consumed and when it ran out, and
the **burn rate** (the error rate over the rate the budget allows: 1x spends
exactly the budget over the run) over time.

Two **multi-window burn-rate alerts** follow the Google SRE workbook. An
alert fires when the burn rate over a long window and over a short window
(1/12 of the long one) are both at least its factor:

| Alert | Factor | Long window | Means |
| --- | --- | --- | --- |
| fast | 14.4x | 1/36 of the run | in production this rate pages: it spends a 30-day budget in about 2 days |
| slow | 6x | 1/12 of the run | in production this rate opens a ticket: a 30-day budget in 5 days |

The factors are the workbook's; the windows are fractions of the run (the
workbook's are hours of a 30-day period). So an alert can fire on a run
whose SLO is met: a fast alert that fires has spent at least 40% of the
run's budget in its window, a slow one at least 50%. A window needs at
least 10 valid events to be judged. Alerts are reported, never gates.

### Failures and checks in the summary

The summary splits failed journeys by reason and step, for example:

```text
failures     assert=3, data_exhausted=1
               assert at done (scenario.yaml:42): 3
checks       98.5% (985/1000)
  ok   has_token 100.0% (500/500)
  FAIL slot1 != "" 97.0% (485/500)
```

Reasons are `assert`, `capture_missing`, `op_failed`, `await_timeout`,
`expr_error`, `data_exhausted` and a few engine-level ones; the evidence
counters are `journey.failed.<reason>[@<step>]` and `checks.*`. `op errors`
counts failed requests, including ones a step allowed with
`onError: continue`.

### Run options

| Flag | Effect |
| --- | --- |
| `--duration 2m` | Override the plan's `hardEnd`. |
| `--gate ci` | Loosen the timing gates for shared CI runners: p99 scheduler lag 10 ms, p99 queue wait 20 ms, missed arrivals 1%. |
| `--gate signal=lte:LIMIT` / `--gate signal=off` | Change or drop one validity gate (`missed_arrival_rate`, `p99_scheduler_lag` and `p99_queue_wait` in ns, `in_flight_ceiling_hit`, `adapter_backpressure_time_fraction`, `interrupted_journey_rate`, `generator_resource_faults`), or add one on a counter such as `arrivals.truncated`, `arrivals.beyond_end`, `vu_iterations_not_run`, `ops.cut_off` or `ops.failed.cut_off`; the others keep their defaults. `no_load_offered` and the fleet records (`missing_worker_evidence`, `worker_failover`, `late_worker_start_seconds` and so on) are not gates and cannot be changed this way. |
| `--executors N` | Fix the executor pool at N journeys instead of the elastic default. |
| `--allow-high-load` | Run past the 100,000,000-arrival typo guard. |
| `--allow-low-fd-limit` | Run even when the journeys that each hold a connection do not fit under the open-files limit (see [Running at enterprise scale](#running-at-enterprise-scale)). |
| `--history DIR` | Append the run's summary to `DIR/history.jsonl`; `typhon history list DIR` prints them. |
| `--out DIR` | Evidence directory. A directory that is not empty is refused unless `--force`, so earlier evidence is never mixed in. |
| `--http-debug[=N]` | Print the first N (default 10) HTTP exchanges to stderr, with secrets, credential headers, query parameters and JSON or form fields redacted and bodies cut at 2 KiB. |

Gate limits must be finite. Use `ops.status.<code>` with a nonzero native
status code, `ops.failed.<class>` with a known error class, or
`missed_arrival.<cause>` with a known miss cause. Custom sidecar error classes
outside the built-in list remain in evidence but cannot be used as gates.
`socket_errors` counts failures classified as `transport`, `socket` or
`generator_fault`. The backpressure gate measures the fraction of worker time
spent waiting for adapter credits. Overlapping waits on a worker count once.

Use a dedicated evidence directory. With `--force`, Typhon checks the
previous bundle's file digests and refuses unrelated files. Keep custom reports
outside that directory.

`run`, `validate`, `plan` and `capacity` also accept a compiled `plan.pb`
(from `typhon compile`); its digest is checked before it runs, and it
cannot be combined with YAML files. When the target host is missing from
`allowHosts` and stdin is not a terminal, the run stops with
`targets not allowlisted: HOST (use --allow HOST or add it to allowHosts)`.

## Distributed runs

### On one machine, or a few, in one command

`typhon local` is the lightweight way to go distributed: no Kubernetes,
no secrets to manage. It starts a controller in-process and worker
processes on this machine (one per core, up to 8, by default), shards the
plan across them, merges their evidence and exits with the fleet verdict:

```bash
typhon local checkout.yaml --processes 4
```

Separate processes spread the load over cores and each gets its own
connection pools and garbage collector, as Locust's `--processes` does.
To add other machines, give them slots with `--remote`; the command prints
what each machine runs, with a join token good for this run only:

```bash
typhon local checkout.yaml --processes 4 --remote 2 --listen 0.0.0.0:9090 --advertise 10.0.0.5:9090
# printed for you, run on each remote machine from a copy of the scenario files:
typhon worker --controller 10.0.0.5:9090 --token '<join token>' --subject <unique name> checkout.yaml
```

The printed line is shell-quoted (the join token contains `|`), so paste it
as is and replace only `<unique name>`.

`worker` takes `--lab` like `run`: in-memory stand-ins for Kafka (and the
Pub/Sub and Temporal sidecars) when no real service is configured. `local --lab` passes it to
every worker process. A plan with a sidecar adapter (see
[adapters.md](adapters.md)) needs the adapter binary and `adapters.lock` on
every worker machine too.

Remote machines need the same scenario and data files and the same
Typhon build; the controller refuses a worker whose build or data
digest differs from the rest of the fleet. A worker process that dies after
the start leaves the others to finish, and the verdict is invalid (exit 2)
unless `--max-lost-share` tolerates it (see [Lost workers, quorum and
spares](#lost-workers-quorum-and-spares)).
Local worker processes talk to the controller over loopback only. With
`--remote` (or `--listen` on a non-loopback address) the controller is
reachable from the network: pass `--tls-cert`/`--tls-key` (and
`--tls-client-ca` for mutual TLS), or `local` prints a loud plaintext
warning. The printed join token expires after `--join-ttl` (24h). `local`
also prints a viewer token to paste into the dashboard.

Each run's evidence goes to a directory of its own under `--evidence-dir`
(default `evidence`): `<plan>-<UTC time>-<suffix>/`, with the worker
bundles under `workers/` and the merged evidence under `merged/`, for
example `evidence/checkout-20261219T101500Z-3fa2c01b/merged`. The path is
printed as `merged evidence: ...`. A second run of the same plan never
touches the first one's, and nothing is ever removed, so prune old
directories yourself. Merged `run.json` and `fleet.json` carry that id as
`run_id` and the plan name as `run_name`; `--history` records the id.

`local` takes `run`'s `--duration`, `--gate`, `--allow`, `--lab`, `--html`,
`--apdex-t`, `--history`, `--executors`, `--allow-high-load`,
`--allow-low-fd-limit`, `--out` (a copy of the
merged evidence) and `--force`: as with `run`, a non-empty `--out` is
refused before the run starts unless `--force` replaces an earlier run's
evidence there; `--max-arrivals 0` schedules what the profile needs, as in
`run`. `--metrics-listen-base 127.0.0.1:9465` gives worker process i its own
`/metrics` on port 9465+i, and `--otel-endpoint` (with the other `--otel-*`
flags) is handed to every worker process. Ctrl-C or SIGTERM stops the
load, merges what the workers measured and exits 2 (an interrupted run is
invalid); a second signal quits at once. Worker processes run in their own
process group and die with `local`, even if it is killed outright (Linux).

### Controller and workers

One controller shards the plan across workers; each worker runs its shard
and uploads evidence; the controller merges histograms and computes one
fleet verdict.

```bash
export TYPHON_SECRET=$(openssl rand -hex 32)
typhon controller checkout.yaml --workers 4 --auto \
  --max-arrivals 200000 \
  --tls-cert server.crt --tls-key server.key
# where the secret lives, mint one token per worker, so workers never hold it
typhon token --role worker --subject worker-1 > worker-1.token
# on that worker host
TYPHON_TOKEN=$(cat worker-1.token) typhon worker checkout.yaml \
  --controller ctrl:9090 --tls-ca ca.crt
```

Workers speak ConnectRPC to the controller over HTTP/2 (h2c without TLS).
A worker whose connection drops reconnects with the same identity, and
every heartbeat acknowledgement repeats the run state (started, paused,
stopped), so a command lost with the old connection still takes effect
within a heartbeat.

A worker's lease lasts `--lease-ttl` after its last heartbeat (default:
three heartbeats, at least 5s, plus 1s per 100 workers past 100, at most
15s, so 9s for 500 workers); then its slot fails over and the verdict is
invalid unless `--max-lost-share` tolerates it. `--workers` must be at
least 1. Pausing skips arrivals (and
closed-loop users' iterations, counted as `vu_paused_nano`), so a run that was
paused is invalid (`paused_arrival_rate`) unless the controller runs with
`--allow-pause`. SIGINT/SIGTERM stops the load, merges the
uploads and exits 2; interactive input that ends while the run is live
aborts it. `--gate`, `--html`, `--apdex-t` and `--out` apply to the merged evidence;
`--out` must be empty or new unless `--force` replaces an earlier run's
evidence there, as in `run`, and is checked before the run starts. The
auth secret must be at least 32 bytes. Controller state is in memory: a
controller restart loses the run, except a strict execution started with
`--resume` (see [strict executions](strict-execution.md#controller-restart---resume)).
`controller --resume` without `--execution-id` is refused, because a
legacy run keeps no journal of which worker holds which slot.

After the hard end and the graceful stop the controller waits
`--finish-grace` for the uploads (default 2 minutes plus 250 ms per
worker; `local`: 1 minute plus 250 ms per worker), then finishes with what
arrived and the verdict is invalid. It reads `--max-concurrent-uploads` at
a time (default one per CPU, 4 to 16); the others queue and keep their
place for up to 30 minutes while their workers keep their leases.
Workers upload in 4 MiB chunks, each checked by SHA-256; the controller
checks the worker's lease first and writes the chunks to disk as they
arrive (a strict execution then reads the complete bundle back to check
it). `--max-upload-mib` (256),
`--max-bundle-mib` (1024, decompressed) and `--max-bundle-series` (4096)
bound one worker's bundle. With `--shared-upload-dir DIR` on the
controller and `worker --shared-upload-dir DIR` on workers that mount the
same volume at the same path, a worker writes its bundle there and sends
only a `file://` reference and its SHA-256; the controller reads nothing
outside `DIR`.

Heartbeats also measure each worker's clock against the controller's, NTP
style. Workers shift the scheduled start and hard end onto their own clock,
so shards line up even when host clocks disagree. The controller schedules
the start 2 s after Start (500 ms for a single worker), and each worker
runs its setup (hooks, data loading, adapter start-up) in that lead and
then waits for the shared start. A worker whose setup runs past the start
sends the arrivals already due at once, with their lag from the intended
time counted in scheduler lag; one more than a second late skips them and
the verdict reports `late_worker_start_seconds`. The offsets show in the
dashboard, `/api/status`, `/metrics` and `merged/fleet.json`; pass
`--max-clock-skew 20ms` to make the verdict invalid when a worker's offset
is unmeasured or uncertain by more than that.

On Kubernetes, render Jobs instead:

```bash
kubectl create secret generic typhon-auth --from-literal=secret=$TYPHON_SECRET
typhon provision checkout.yaml --image ghcr.io/dipjyotimetia/typhon@sha256:<digest> \
  --workers 4 --namespace load --mint-join-token --out run.yaml
kubectl apply --server-side -f run.yaml
```

Use `kubectl apply --server-side`: client-side apply copies each object into
an annotation capped at 256 KiB, so a larger scenario ConfigMap fails
(`provision` warns above 256 KiB). `provision` also warns when the image is
not pinned by digest. Warnings and the cleanup command go to stderr and into
the manifest's comment header.

A plan that schedules more than 100,000,000 arrivals in all needs
`provision --max-arrivals N` (with `--allow-high-load` above 100,000,000)
or `--allow-high-load`; without them `provision` warns, because every
worker would refuse its shard.

`provision --min-workers K` and `--spare-workers k` render a quorum start
and standby worker pods (see [Lost workers, quorum and
spares](#lost-workers-quorum-and-spares)); with `--min-workers` the worker
pods are sized for a K-way share. Neither works with `--strict`.

Only the controller pod holds the secret. Worker pods hold a join token,
which can do nothing but register workers of this one run; each pod
registers under its pod name and gets a worker token of its own back.
`--mint-join-token` writes the join Secret into the manifests. To keep it out
of them, create it yourself and leave the flag off:

```bash
kubectl create secret generic typhon-<run id>-join \
  --from-literal=token=$(typhon token --role join --subject <run id>)
```

Join tokens expire (`--ttl`, default 24h; one from `--mint-join-token`
lasts the run's `hardEnd` plus 2h when that is longer, so a replacement pod
can still join a long soak) and carry a per-run nonce that
`typhon token` prints on stderr; give it to the controller as
`--join-nonce` (or `TYPHON_JOIN_NONCE`) so a token minted for an
earlier run of the same name cannot join. `--mint-join-token` does this for
you. Registrations stop at the expected worker count; a replacement gets a
slot only after a holder's lease is lost. `typhon token --ttl` also
gives viewer, operator and worker tokens an expiry.

The run id is the scenario's `name:` field. Object names carry it
(`typhon-<run id>-controller`, `-worker`, `-scenarios`), so several runs
can share a namespace.

For CI, `provision --strict` renders a *strict execution* instead: an
opaque execution id replaces the scenario name as the run id, the
controller claims the execution once on a volume of its own, commits each
worker's bundle and the final verdict there, and `typhon collect` reads
the verdict back even after every pod is gone. Rerunning the same scenario
never clears an earlier execution's evidence. See
[strict executions](strict-execution.md).

Security defaults:

- **TLS.** `provision` generates a throwaway CA and a certificate for
  `typhon-<run id>-controller.<namespace>.svc` into the Secret
  `typhon-<run id>-tls` (the CA key is discarded). The manifest then
  holds a private key, so `--out` writes it owner-only; render a fresh one
  per run. Bring your own with `--tls-secret` (cert-manager layout:
  `tls.crt`, `tls.key`, `ca.crt`). `--insecure-plaintext` keeps the old h2c
  transport and prints a loud warning. Workers mount only `ca.crt`.
- **NetworkPolicy.** The controller and correlator admit only this run's
  worker pods. Workers admit nothing, except metrics scrapers named with
  `--metrics-namespace monitoring` and/or `--metrics-pod-labels
  app.kubernetes.io/name=prometheus` (which may also scrape the controller).
  `--correlator-allow-namespace <ns>` lets the system under test deliver to
  the correlator. Egress is not restricted. `kubectl port-forward` to the
  dashboard still works.
- **Pods** run as the image's nonroot user under the "restricted" Pod
  Security Standard with a read-only root filesystem and no service-account
  token.
- **Resources.** Every container has requests and limits, sized from the
  load. A worker asks for 250m CPU plus 2m per journey in flight or user
  plus 1m per 5 arrivals/s of its share (closed-loop users with a think
  time add their most iterations/s), and memory for its users, journeys,
  arrival rate and interval histograms, up to 8 CPUs and 8Gi; its limit is
  twice the request. The controller's memory grows with the worker count,
  the series and the run length (it merges every worker's evidence), and
  its CPU limit is 2 up to 50 workers, 4 up to 200, 8 beyond. Each Job's
  deadline grows with the run, the worker count and the estimated merge
  time. Override with
  `--worker-resources requests.cpu=2,limits.memory=4Gi` and
  `--controller-resources ...`.
- **Placement and identity.** `--node-selector pool=load`, `--tolerations
  dedicated=load:NoSchedule` (repeatable) and `--priority-class` apply to
  every pod. `--service-account` sets the worker pods' service account for
  IRSA, GKE or Azure Workload Identity (the token is not automounted; the
  identity webhooks project their own).
- **Logs.** Controller and worker pods log JSON records
  (`--pod-log-format text` keeps the human lines); see
  [logging.md](logging.md).
- **Health and metrics.** The controller has TCP readiness and liveness
  probes on its port. Workers serve Prometheus metrics on port 9464 (port
  name `metrics`, label `app.kubernetes.io/name=typhon`).
  `--service-monitor` adds a headless worker metrics Service and a
  Prometheus Operator ServiceMonitor for workers and controller.

Lifetime and cleanup: a PodDisruptionBudget holds off node drains for the
controller and worker pods (both Jobs with a deadline, so a drain is never
blocked for longer than the run). Worker pods lost to a disruption are
replaced without using their crash budget. The correlator is a Job that is
stopped at the run's deadline (it then shows `DeadlineExceeded`, which is
expected). Finished Jobs are removed after an hour (workers, correlator) or
a day (controller). Static YAML cannot point an ownerReference at a Job, so
every object carries `typhon/run-id=<run id>`; delete a run with:

```bash
kubectl delete -n load job,service,configmap,secret,poddisruptionbudget,networkpolicy -l typhon/run-id=<run id>
```

(`provision` prints the exact command, including any claim or ServiceMonitor
it rendered.)

Evidence: the controller writes evidence to an emptyDir, which is gone the
moment the controller container exits. So by default the controller lingers
for `--linger 10m` after the verdict (its dashboard and `/metrics` stay up;
the Job completes, with the verdict code, when the linger ends or the pod
gets SIGTERM). To keep evidence beyond the pod, render a per-run claim with
`--evidence-size 1Gi` or name an existing one with `--evidence-claim`, and
read it from a helper pod that mounts the claim. The image is distroless
(no `tar`), so `kubectl cp` from the controller container does not work.

The scenario files ship in a ConfigMap together with the files they
include and their csv and jsonl data sources, laid out as they are on disk,
so relative paths resolve the same way in the pods (1 MB in all; build
larger data into the image).

While a run is live, the controller's address also serves a dashboard at
`/` (paste a token from `typhon token --role viewer --subject you`), `GET /api/status` as JSON, and Prometheus gauges at
`/metrics`. Operators can stream the same status with the `Watch` RPC from
any Connect or gRPC client, for example:

```bash
buf curl --protocol grpc --header "Authorization: Bearer $TOKEN" \
  http://ctrl:9090/typhon.worker.v0.WorkerControl/Watch
```

The dashboard shows the fleet's true p50, p95 and p99 over the last 10
seconds, merged from latency histograms the workers send with their
heartbeats (within 1.6% of the exact value), next to the worst worker's
p95, and the same per step for the `--live-steps` steps with the most
requests (default 10, at most 100, 0 turns it off). `/api/status` has them
under `fleet` (`p50Nano`, `p95Nano`, `p99Nano`, `steps`), and `/metrics`
as `typhon_controller_fleet_latency_seconds` and
`typhon_controller_fleet_step_latency_seconds`. Workers of an older build
send no histogram, and the fleet percentiles then show `-`. The status is
at most 250 ms old. The verdict always uses the exact merged evidence.

The controller Job exits with the fleet verdict code. A worker that dies
mid-run is replaced, but the run is judged invalid (exit 2), because part of
the load was not offered as planned, unless `--max-lost-share` tolerates
it.

### Lost workers, quorum and spares

By default every lost worker makes a fleet invalid: a slot that failed
over after the start (`worker_failover`) or never uploaded
(`missing_worker_evidence`). Three options trade that for availability on
large fleets, on `controller`, `local` and (the last two) `provision`:

- **`--max-lost-share F`** (0 to below 1) tolerates lost workers while the
  share of the plan's load they owned over the windows with no evidence,
  `lost_load_share` (the worst scenario's), is at most F. A slot that
  never uploaded lost its whole share; one that failed over lost it from
  the start until its replacement took over. The verdict prints
  `tolerated: lost_load_share observed=... limit=...`, and `fleet.json`
  lists the lost windows under `lost`. Nothing measured is scaled up: the
  counts are what the target received from the workers that reported. In
  a strict execution the rest of the fleet then keeps running instead of
  stopping.
- **`--min-workers K`** starts a quorum: when `--register-timeout` passes
  with at least K workers registered, the run starts with them and the
  controller re-shards the whole plan over them (arrivals, users, data
  rows), so the target still sees the full load from fewer generators.
  The verdict records `workers_started` and `fleet.json` `quorum`. Size
  each worker to carry the plan divided by K. Workers of an older build
  are refused while a quorum start is possible. Not with `--execution-id`.
- **Spare workers**: `worker --spare` keeps retrying registration until a
  slot fails over, takes it over as soon as the lease lapses, and exits 0
  when the run ends without it. `local --spare-workers k` and `provision
  --spare-workers k` start k of them. A takeover is still a failover in the
  verdict, so pair spares with `--max-lost-share`. Not with
  `--execution-id`.

Each worker is also judged on its own against the generator-health gates,
so one saturated worker cannot hide in the merged numbers. A worker that
fails one adds a validity record `worker:<id>:<signal>` (shown as
"Worker <id>: <signal>") and the fleet is invalid. Any open-files or port
fault (`generator_resource_faults`), `inFlight` ceiling hit or
backpressure over its limit fails a worker. For `missed_arrival_rate`,
`p99_scheduler_lag` and `p99_queue_wait` a worker fails only when its
count over the limit is too large to be chance for a worker at the
allowed share (a binomial test at 0.1% for the whole fleet), because one
worker of a large fleet holds only a small sample. The merged gates are
judged as well.

A worker checks its share against its own open-files limit right after it
registers, before the start, and leaves with the reason if its share does
not fit (`worker --allow-low-fd-limit` runs anyway); `local` then stops
before the start with exit 3.

### Many runs on one controller: `controller serve`

`typhon controller serve` hosts many runs, for many teams, behind one
listener. Each run is an ordinary single-run controller with its own plan,
run id, secret, tokens, evidence directory and fleet, driven as
`controller --auto` drives one, with the same verdict.

```bash
export TYPHON_SECRET=$(openssl rand -hex 32)
typhon controller serve --listen 0.0.0.0:9090 --tls-cert server.crt --tls-key server.key \
  --evidence-dir /evidence --max-runs 16 --memory-budget-mib 8192
# the admin token: an operator token signed with serve's secret
export TYPHON_ADMIN_TOKEN=$(typhon token --role operator --subject admin)
typhon controller submit checkout.yaml users.csv --controller ctrl:9090 --tls-ca ca.crt \
  --workers 20 --team payments --wait
```

`submit` uploads the scenario and the files it reads (a data source's
`location` must be a relative path among them: an absolute one, or one
that leaves the uploaded files, is refused, and only regular files are
read), and prints the run's
`run_id`, `evidence_id`, `join_token`, `viewer_token` and
`operator_token`. Start the workers with the join token
(`typhon worker --token <join_token> ...`); a token of one run is refused
on every other. `--wait` waits for the verdict and exits with its code.
`typhon controller runs [run-id]` lists runs and `typhon controller cancel
<run-id>` cancels one (the admin token, or the run's operator token). The
run's dashboard is at `/runs/<run-id>/`.

Admission is refused, never queued, past `--max-runs` (16) runs in
progress, `--max-workers-per-run` (1000), or the budgets: each run
reserves its upload buffers (`--max-concurrent-uploads`, default 2, times
`--max-upload-mib`), 64 MiB for its merge and 256 KiB per worker from
`--memory-budget-mib` (8192), and, with `--evidence-budget-mib`, workers
times `--max-upload-mib` of evidence. Finished runs stay listed for
`--retain-for` (24h), at most `--retain-finished` (100); their evidence
stays on disk. `/metrics` has `typhon_serve_*` gauges and each listed run's
controller gauges with a `run` label; because it names every team's runs
it needs a bearer token, the admin token or `--metrics-token` (or
`TYPHON_METRICS_TOKEN`) for a Prometheus scrape. A run's
`/runs/<run-id>/metrics` and `/runs/<run-id>/api/status` need that run's
viewer or operator token (or the admin token); an unknown run gets the
same 401 as a bad token, so run ids cannot be probed. SIGTERM cancels the runs in progress
(a started run is finished partially, invalid). `serve` does not resume
runs after a restart.

## Running at enterprise scale

A wrong number is worse than a missing one, so Typhon reports its own
limits as an invalid run (exit 2) rather than blaming the target. When a
large run comes back INVALID, the reasons name the resource that ran out.
The figures below were measured on a 4-vCPU VM with the target on the same
machine, so they are on the cautious side; measure your own generator
against `typhon mock-server` before a big test.

### Sizing one generator

- **CPU.** The open-loop scheduler sleeps precisely and spins for the last
  few microseconds before each arrival, so above about 30,000 arrivals/s
  per process it holds one core by itself. Plain HTTP costs about one more
  core per 10,000 to 15,000 requests/s. Plan on cores = 1 + rate / 12,000
  for plain HTTP, more with TLS, large bodies, captures or checks (2,000
  users against a 100 ms endpoint sent about 18,000 requests/s with about
  1.4 cores busy). When `p99_scheduler_lag` or `p99_queue_wait` trips at a
  high rate, the generator is out of CPU: add processes or workers.
- **Memory.** About 25 KiB per closed-loop user or journey in flight, plus
  data rows and histograms (sparse: a series costs what its buckets hold).
  In a container with a memory limit, Typhon sets the Go memory limit to
  90% of it unless `GOMEMLIMIT` is set; on a VM or bare host, set
  `GOMEMLIMIT` to about 90% of the memory you give the process. The
  elastic executor pool also takes its ceiling from it (64 KiB per
  journey). Unless `GOGC` is set or the memory limit is under 1 GiB, a
  run also holds a 32 MiB heap reserve that is never written (no resident
  memory), so the garbage collector does not run several times a second
  on a small heap and add to scheduler lag; it counts against
  `GOMEMLIMIT`.
- **Open files.** One per connection: per closed-loop user and per journey
  in flight (rate x latency for an open-loop scenario), plus about 80.
  Every Typhon process raises its soft limit to the hard limit at start
  (macOS: at most 24,576), so raise the hard limit (`ulimit -Hn`, systemd
  `LimitNOFILE`, the container's `nofile`). A run whose users and
  `inFlight` journeys that each hold a connection (WebSocket, HTTP/1.1,
  `connectionMode: perUser`) cannot fit is refused before it starts
  (exit 3) unless `--allow-low-fd-limit`; HTTP that may share HTTP/2
  connections only gets a warning. A request that still hits the limit is a
  `generator_resource_faults` failure and makes the run invalid. The run
  holds back a few descriptors so it can always write its evidence.
- **Local ports.** A source IP has about 28,000 ephemeral ports per
  destination with the default Linux range. `run` warns when the run's
  concurrency is past the range. Widen `net.ipv4.ip_local_port_range`, list
  more source addresses in `adapters.http.localAddrs`, or add generators.
- **Set `inFlight`** on open-loop scenarios to about rate x worst latency
  with headroom: it bounds the executor pool and memory, and the preflight
  can only count what it knows.

Constant 20,000/s against a 100 ms endpoint on one 4-vCPU machine is
INVALID (scheduler lag, queue wait and `generator_resource_faults` at
20,000 open files), not FAIL: the result says the generator, not the
target, ran out.

### When to go distributed

Go wider when one process needs more than its share of a machine: more
cores than the rule above leaves, more connections than its open files or
ports, or more users than its memory. On one large machine, `typhon local
--processes N` first: each process gets its own connection pools and
garbage collector. Past one machine, run a fleet (`typhon local --remote`,
`typhon controller` with workers, or `typhon provision` on Kubernetes) and
size each worker by the rules above for its share of the load. The fleet's
verdict judges every worker on its own as well as the merged evidence, so
one overloaded worker cannot hide.

### Sizing the controller

- **Memory.** About 512 MiB plus, per worker, 4 MiB, 4 KiB per series and
  0.1 KiB per interval, plus room for the bundles it reads at once
  (`--max-concurrent-uploads`, two bundles each). `typhon provision` sizes
  the controller pod this way.
- **CPU and time.** The merge costs about 35 microseconds per interval
  histogram (workers x series x intervals) on one core and runs in
  parallel over the controller's cores (about 13 microseconds on 4
  cores): 500 workers x 46 series x 360 intervals is about 2 minutes on 4
  cores. Give a large fleet's
  controller 4 to 8 cores; `provision` does.
- **Uploads.** `--finish-grace` and the lease TTL grow with the worker
  count by default. For very large bundles, give the controller and the
  workers a shared volume (`--shared-upload-dir`) so only references
  travel.
- **Disk.** Each run adds its worker bundles plus the merged evidence to
  the evidence volume, and nothing is pruned.
- **Losses.** On hundreds of workers, decide up front what a lost worker
  means: `--max-lost-share` with a few `--spare-workers`, or
  `--min-workers` to start without stragglers (see [Lost workers, quorum
  and spares](#lost-workers-quorum-and-spares)).
- **Live view.** `--live-steps` bounds how many steps the dashboard and
  `/metrics` show per-step fleet percentiles for (default 10).

### Many teams

A platform team can run one `typhon controller serve` for everyone: each
submitted run gets its own credentials, evidence directory and fleet, and
admission is refused when `--max-runs`, `--max-workers-per-run`,
`--memory-budget-mib` or `--evidence-budget-mib` would be exceeded, so one
team's test cannot starve the controller for another's. See [Many runs on
one controller](#many-runs-on-one-controller-controller-serve).

## Capacity search

`typhon capacity scenario.yaml --low 10 --high 400 --rounds 6 --window 20s`
finds the knee: the highest constant arrival rate at which the scenario still
passes its thresholds. Each probe runs every scenario at the probed rate for
`--window`, writes its evidence to `--out/probe-NN-RATE`, and halves the
interval. It prints one line per probe and then `knee  A/s passes; B/s
fails`; when every probe passed, `--high` itself was never probed, so it says
no probe failed up to `--high` instead (raise `--high` to find the knee).
Exit 0 when a rate passed, 1 when none did, 2 when a probe was
invalid (the generator could not offer the rate, so the result says nothing
about the target), 3 on a configuration error. `--allow`, `--lab`, `--gate`,
`--force` and `--allow-high-load` work as in `run`.

## Other commands

| Command | What it does |
| --- | --- |
| `typhon compare BASE CANDIDATE` | Compares two evidence directories (latency percentiles per metric, error rate run-wide and per step, throughput over each run's send window, objectives). Exit 1 on a regression: latency or throughput beyond `--tolerance` (10% relative) and `--min-delta` (1ms), or an error rate that rose by more than `--error-tolerance` (one point) or, once it rose by at least 0.1 point with 5 or more errors, more than `--error-relative-tolerance` (1: it doubled); 2 when either run is invalid. |
| `typhon debug FILE` | Runs one journey on one executor and prints each step with its source location. Takes `run`'s flags. |
| `typhon validate FILE` / `plan FILE` | Static checks only; `plan` also prints the digest and table sizes. |
| `typhon compile FILE -o plan.pb` | Writes the compiled plan, which `run`, `validate`, `plan` and `capacity` accept. |
| `typhon adapters add\|list\|verify` | Pins sidecar adapter binaries by digest in `adapters.lock` (`--lock` picks another file). |
| `typhon mcp` | Serves `validate_scenario`, `compile_scenario` and `digest_plan` as MCP tools over stdio, for AI assistants. |
| `typhon mock-server` / `demo-server` | Local targets: see [Try it locally](#try-it-locally). |

## Building plans in Go

`pkg/plan.NewPlan` builds the same plan as the YAML, with the same digest:

```go
p := plan.NewPlan("checkout").HardEnd(30 * time.Second).AllowHosts("api.example.test")
s := p.Scenario("browse").Workload("constant:20/s").Slots(1)
s.HTTP("login", "POST", "https://api.example.test/login").
	Header("Content-Type", "application/json").
	Body(`{"user":"demo"}`).
	ExpectStatus(200).
	CaptureJSON("/token", 0).
	Check("has_token", `slot0 != ""`)
s.HTTP("items", "GET", "https://api.example.test/items").Header("Authorization", "Bearer {{0}}")
p.Threshold("browse", "items", "p99", "lte", "250ms").ChecksThreshold("", "gte", "99%")
built, err := p.Build()
```

`Build` returns a `*planv0.Plan` ready for `run.Execute`, or every
diagnostic the compiler found; `YAML()` shows the equivalent scenario file.
See `ExampleNewPlan` in `pkg/plan` for a complete run.

## Coming from other tools

`typhon import <format> <file>` writes a scenario to stdout:

| Format | Input | Notes |
| --- | --- | --- |
| `jmeter` | JMeter `.jmx` | Thread groups become `vus` scenarios (with their ramp-up) and the scheduler duration as the hard end. HTTP samplers keep defaults, header managers in scope, query/form arguments or raw bodies. User Defined Variables and `${__P(name,default)}` resolve to their values; CSV Data Set Config becomes a `csv` data source bound to slots; regex and JSON extractors become captures; response-code and duration assertions become `expectStatus` and checks; Loop Controllers become `loop` steps; constant timers become pauses and uniform/Gaussian random timers pause ranges. Other controllers are flattened with a note. |
| `har` | Browser HAR capture | Replays document and API calls with methods, headers and bodies, and the recorded status as `expectStatus`. Tokens that a later request sends back (bearer tokens, CSRF values) are captured from the response that issued them. WebSocket entries are listed as notes. `--include-assets` keeps images, CSS, fonts and scripts; `--keep-pauses` replays recorded gaps. Cookies and pseudo-headers are dropped. |
| `k6` | k6 script | `http.get/post/put/patch/del/head/options/request` calls with template literals, string concatenation, `const` values, params objects (headers, `tags.name`) and `JSON.stringify` bodies; `res.json('a.b')` and `res.headers[...]` become captures; the `vus`, `duration` and `stages` options. Anything it cannot evaluate is listed as a note. |
| `vegeta` | Vegeta targets | `METHOD url` lines, the header lines under them, and `@file` bodies (read relative to the targets file). |
| `postman` | Postman collection v2.1 (or v2.0) | Requests in order, folders flattened, with headers, bodies and collection variables substituted. Variables a test script sets from the response (`pm.environment.set("token", jsonData.token)` or a response header) become captures, `pm.response.to.have.status(N)` an `expectStatus`, and bearer, basic and API-key auth become headers. Other script code is listed as a note. |
| `openapi` (or `oas`, `swagger`) | OpenAPI 3 (JSON or YAML) | One step per operation against the first server URL, with path, query and header parameters from their examples or defaults, a body from the example (or built from the schema), and the first 2xx response as `expectStatus`. Security requirements and values without an example are listed as notes. |

Review imported files before running them: recorded auth headers are copied
as-is. The importer lists anything it could not map as comments at the top
of the file.
