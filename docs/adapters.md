# Adapters for any database, cloud SDK or protocol

pulseforge runs HTTP, gRPC, WebSocket, Kafka, Pub/Sub and Temporal in
process. Everything else (a database, a cloud service's SDK, a message bus,
a proprietary protocol) is an **adapter you declare in the scenario**: a
sidecar process, written in any language, that speaks the
[adapter.v0 contract](../contracts/adapter/v0/adapter.proto). The engine
starts it, routes the plan's ops to it, and measures every op the same way
it measures HTTP: intended-start latency, phases, errors by class, SLOs and
thresholds, in local and distributed runs alike.

Nothing in pulseforge changes to add one. The engine knows an adapter only
by its name in the plan and the kinds its `Describe` offers.

## Declaring an adapter

```yaml
name: orders-load
seed: 1
hardEnd: 5m
allowHosts: [spanner.googleapis.com]

adapters:
  orders-db:                              # the name ops use: op: orders-db
    sidecar:
      command: [./bin/pulseforge-sql]     # the run starts it...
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
  cannot be a built-in adapter's.
- `options` values are scalars. A `secret://` value is resolved by the
  engine and reaches the adapter in `PrepareRequest.secrets`, never in its
  config, the plan or the evidence.
- An op's `payload` is sent as JSON exactly as written (templates
  rendered). The engine adds nothing to it.
- Ops on a declared adapter are routed by adapter, so its kind names are its
  own: a database's `query` never reaches Temporal.
- Before any load, the run checks that the adapter offers every kind the
  plan uses, and stops with exit 3 if not. A wrong DSN fails the adapter's
  `Prepare` and stops the run the same way.

## Pinning: adapters.lock

A `command` adapter runs with the run's secrets, so it runs only when its
binary is pinned by sha256 in `adapters.lock` next to the plan:

```sh
pulseforge adapters add --lock adapters.lock orders-db bin/pulseforge-sql
pulseforge adapters verify --lock adapters.lock orders-db bin/pulseforge-sql
```

An unpinned binary is refused (a `--lab` run allows it, with a warning). A
binary whose digest differs from the pin is always refused. The binary, its
digest and the kinds it offered are recorded in the evidence bundle's
`adapters.json`.

A `socket` adapter is not started by pulseforge, so it is not pinned: use it
for an adapter you run yourself (a container beside the worker, a debugger).

In a distributed run each worker starts its own copy of the adapter, so the
binary and `adapters.lock` must be in the worker's plan directory (for
Kubernetes, in the worker image or a mounted volume).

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
pulseforge. Another database (SQL Server, Oracle, Snowflake, BigQuery,
ClickHouse, Databricks, SQLite) is one more blank import and a name in its
`drivers` list.

```sh
cd extensions/sql-adapter && go build -o bin/pulseforge-sql .
```

Options: `driver` and `dsn` (required), `max_open_conns`, `max_idle_conns`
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
(RFC 3339) and `{null: true}`.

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
pulseforge run plan.yaml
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
