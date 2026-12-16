# Adapters for any database, cloud SDK or protocol

typhon runs HTTP, gRPC, WebSocket and Kafka in process. Everything else (a database, a cloud service's SDK, a message bus,
a proprietary protocol) is an **adapter you declare in the scenario**: a
sidecar process, written in any language, that speaks the
[adapter.v0 contract](../contracts/adapter/v0/adapter.proto). The engine
starts it, routes the plan's ops to it, and measures every op the same way
it measures HTTP: intended-start latency, phases, errors by class, SLOs and
thresholds, in local and distributed runs alike.

Nothing in typhon changes to add one. The engine knows an adapter only
by its name in the plan and the kinds its `Describe` offers.

## Adapters in this repository

| Adapter | Kinds | Build | Options |
| --- | --- | --- | --- |
| [Pub/Sub](../extensions/pubsub) | publish, pull | `go build ./extensions/pubsub/cmd/typhon-pubsub` | `project`; `emulator` (host:port) or `endpoint`; `token` (a `secret://` reference), else the GCE/GKE metadata server |
| [Temporal](../extensions/temporal) | start_workflow, signal, query | `go build ./extensions/temporal/cmd/typhon-temporal` | `http` (the frontend HTTP API), `namespace`, `task_queue`, `api_key` (a `secret://` reference) |
| [SQL](../extensions/sql-adapter) | query, exec, tx | its own Go module: `cd extensions/sql-adapter && go build` | `driver` (spanner, pgx, mysql), `dsn` |
| [Echo](../examples/echo-adapter) | echo | Go, Python and TypeScript examples | none |

`make adapters` builds Pub/Sub and Temporal into `bin/`. Without its
backend option (`project`, `http`), a `--lab` run gets an in-memory
stand-in and a warning; any other run stops before load. The backend's host
must be allowlisted like any target. For example:

<!-- fragment -->
```yaml
adapters:
  pubsub:
    sidecar: {command: [./bin/typhon-pubsub]}
    kinds: [publish, pull]
    options: {project: my-project, token: 'secret://env/PUBSUB_TOKEN'}
```

## Declaring an adapter

```yaml
name: orders-load
seed: 1
hardEnd: 5m
allowHosts: [127.0.0.1]   # HTTP targets; the adapter's own connections are not covered

adapters:
  orders-db:                              # the name ops use: op: orders-db
    sidecar:
      command: [./bin/typhon-sql]     # the run starts it...
      # socket: /run/pf/orders-db.sock    # ...or dials one already running
    kinds: [query, exec, tx]              # optional: checked at compile time
    defaultTimeout: 2s                    # ops without their own timeout
    options:                              # passed to the adapter's Prepare
      driver: spanner
      dsn: 'secret://env/ORDERS_DSN'      # resolved at run time, sent as a secret
      max_open_conns: 64

scenarios:
  - name: orders
    workload: constant:200/s
    slots: 1
    steps:
      - name: read
        op: orders-db
        kind: query
        payload: {sql: 'SELECT Id, Sku FROM Orders WHERE Id = @id', args: {id: {int: '{{0}}'}}}
        captures: [{type: json_pointer, rule: /row/Sku, slot: 0}]
      - end: true

slos:
  - {name: read-fast, scenario: orders, step: read, sli: latency, threshold: 20ms, objective: 99.9%}
```

- The name is lowercase letters, digits, `_` or `-` (at most 32 bytes) and
  cannot be a built-in adapter's. If the plan lists `capabilities:`, a
  built-in adapter (such as `http`) must come before it.
- `command` is the program and its arguments. A program with a `/` is
  relative to the plan's directory; a bare name is looked up on `PATH`.
  The engine adds `-socket <path>`: the adapter serves the contract on that
  unix socket. A relative `socket` is also relative to the plan's directory.
- `kinds` is optional. When set, the compiler refuses an op with another
  kind. Every op on the adapter needs a `kind`.
- `options` values are scalars, passed to the adapter's `Prepare` as text.
  A `secret://` value is resolved by the engine and reaches the adapter in
  `PrepareRequest.secrets`, never in its config, the plan or the evidence.
  Names starting with `pf.`, and the settings the run passes to every
  adapter, are reserved: `Prepare` also receives `allow_hosts`, `lab`,
  `synthetic`, `max_idle_per_host` and `default_timeout` (from
  `defaultTimeout`).
- An op's `payload` is sent as JSON exactly as written (templates
  rendered), plus a `url` field (empty unless the step sets `url`). The
  engine adds no headers.
- Ops on a declared adapter are routed by adapter, so its kind names are its
  own: a database's `query` never reaches Temporal.
- Before any load, the run checks that the adapter offers every kind the
  plan uses, and stops with exit 3 if not. A wrong DSN fails the adapter's
  `Prepare` and stops the run the same way.

## Pinning: adapters.lock

A `command` adapter runs with the run's secrets, so it runs only when its
binary is pinned by sha256 in `adapters.lock` next to the plan:

```sh
typhon adapters add --lock adapters.lock orders-db bin/typhon-sql
typhon adapters verify --lock adapters.lock orders-db bin/typhon-sql
```

- An unpinned binary is refused before any load (exit 3); a `--lab` run
  allows it, with a warning. A binary whose digest differs from the pin is
  always refused.
- The run copies the program into a directory private to the run, checks
  the copy's digest and starts the copy, and a restart after a crash
  starts the same copy. Replacing the file after the check changes nothing.
  Because the copy runs from elsewhere, an adapter must not load files
  relative to its own location; pass their paths as arguments.
- The pin covers the program (the first entry of `command`), not its
  arguments or what it loads: pinning `python3` does not pin the script it
  runs. Pin a self-contained binary.
- The lock lives beside the plan, so it proves the binary is the one that
  was pinned, not that the plan itself is trusted. Review plans like code.
- The binary, its digest and the kinds it offered are recorded in the
  evidence bundle's `adapters.json`.

A `socket` adapter is not started by typhon, so it is not pinned: use it
for an adapter you run yourself (a container beside the worker, a debugger).

**What a sidecar can reach.** The adapter inherits the run's environment
without the engine's own `TYPHON_*` variables, so a cloud SDK finds its
usual credentials (`GOOGLE_APPLICATION_CREDENTIALS`, `AWS_*`, `AZURE_*`, a
workload identity) and emulator settings. Its own network connections are
outside typhon's allowlist: the engine passes `allow_hosts` to
`Prepare`, and enforcing it is the adapter's job (`pkg/sqladapter` does
not, as a DSN's host is driver-specific). The database it reaches is the
one its options name.

**Distributed runs.** Each worker starts its own copy of the adapter, so
every worker needs the binary at the same path, and `adapters.lock` beside
the plan. On Kubernetes, `typhon provision` ships `adapters.lock` in the
scenario ConfigMap with the plan; build the adapter into the worker image
and name it by absolute path or `PATH` in `command` (a `./bin/...` path
would point into the ConfigMap, which holds no binaries). With
`typhon local --remote`, copy the binary and the lock to each machine
with the scenario files.

## Databases: pkg/sqladapter

[`pkg/sqladapter`](../pkg/sqladapter/sqladapter.go) is a complete adapter
over Go's `database/sql`, so any database with a Go driver is a few lines of
`main`. [`extensions/sql-adapter`](../extensions/sql-adapter/main.go) builds
one with three drivers, which covers most managed databases on every cloud:

| Driver | Databases |
| --- | --- |
| `spanner` | Cloud Spanner (GoogleSQL and PostgreSQL dialects), its emulator |
| `pgx` | PostgreSQL, Cloud SQL, AlloyDB, Aurora PostgreSQL, Azure Database for PostgreSQL, CockroachDB, YugabyteDB, Neon |
| `mysql` | MySQL, Cloud SQL, Aurora MySQL, Azure Database for MySQL, PlanetScale, TiDB |

It is its own Go module, so the drivers' dependencies stay out of
typhon. Another database (SQL Server, Oracle, Snowflake, BigQuery,
ClickHouse, Databricks, SQLite) is one more blank import and a name in its
`drivers` list.

```sh
# from the repository root; put the binary where the plan's command points
(cd extensions/sql-adapter && go build -o ../../plans/bin/typhon-sql .)
typhon adapters add --lock plans/adapters.lock orders-db plans/bin/typhon-sql
```

Options: `driver` and `dsn` (required), `max_open_conns` (default 0, no
limit: set it below the database's connection limit), `max_idle_conns`
(default 64, so a load test does not reconnect between ops),
`conn_max_lifetime`, `conn_max_idle_time`, `max_rows` (rows kept in
captures, default 100) and `ping: false` to skip the connection check.

| Kind | Payload | Captures |
| --- | --- | --- |
| `query` | `{sql, args, maxRows}` | `rows` (up to maxRows), `row` (the first), `count` (every row read) |
| `exec` | `{sql, args}` | `rows_affected` |
| `tx` | `{statements: [{sql, args, query}], readOnly}` | `results` (one per statement), `count` |

`args` is a list (positional) or a mapping (named). Templates render as
strings, so a templated number in a strictly typed database needs its type:
`{int: '{{0}}'}`, also `float`, `bool`, `string`, `bytes` (base64), `time`
(RFC 3339) and `{null: true}`. Column values come back as JSON: bytes as
text (base64 when not UTF-8), times in RFC 3339, NaN and infinities as
strings.

Every row of a query is read, so its latency includes the transfer. Phases:
`blocked` (waiting for a pooled connection, a sign the pool is too small),
`waiting` (until the first result), `receiving` (reading the rest) and
`commit` for a transaction. Errors are classed `db`, `connection`, `commit`
or `payload`; the Spanner build also reports `aborted`,
`resource_exhausted`, `unavailable`, `deadline_exceeded`, `already_exists`,
`not_found`, `failed_precondition` and `auth`, so lock contention and
capacity limits show apart from bad queries. A `Classifier` does the same
for any other driver.

Against the Spanner emulator:

```sh
docker run -d -p 9010:9010 gcr.io/cloud-spanner-emulator/emulator
export SPANNER_EMULATOR_HOST=localhost:9010
export ORDERS_DSN='projects/p/instances/i/databases/d?autoConfigEmulator=true'
typhon run plan.yaml
```

## Cloud SDKs and anything else

A cloud service that is not a SQL database (DynamoDB, Firestore, Bigtable,
Cosmos DB, S3 or GCS, SQS, Event Hubs, Redis) is the same pattern: a
`Handler` with your kinds, built on the provider's SDK.

In Go, implement [`adaptersdk.Handler`](../pkg/adaptersdk/sdk.go)
(`Describe`, `Validate`, `Prepare`, `Execute`, `Shutdown`) and call
`adaptersdk.Serve` on the `-socket` path the engine passes. The SDK owns the
stream, credits, cancellation and deadlines. Report phases in
`Outcome.PhasesNano` and the bytes moved, and use the provider's error codes
as `ErrorClass`. Credentials come from `Prepare` (secrets) or the SDK's own
default chain (a workload identity, an instance role).

In another language, generate the client from
[`contracts/adapter/v0`](../contracts/adapter/v0/adapter.proto) and serve it
on the unix socket; [examples/echo-adapter/python](../examples/echo-adapter/python)
shows one. Check any adapter with [`pkg/adapterkit`](../pkg/adapterkit/kit.go)
before relying on its numbers.

The contract is versioned (`contracts.Version`) and frozen on the wire for
v0, so an adapter built today keeps working with later engines.
