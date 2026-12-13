# pulseforge-sql: load test any SQL database

A pulseforge sidecar adapter built from [`pkg/sqladapter`](../../pkg/sqladapter/sqladapter.go)
with three `database/sql` drivers:

| `driver` option | Databases |
| --- | --- |
| `spanner` | Cloud Spanner (GoogleSQL and PostgreSQL dialects), the Spanner emulator |
| `pgx` | PostgreSQL, Cloud SQL, AlloyDB, Aurora PostgreSQL, Azure Database for PostgreSQL, CockroachDB, YugabyteDB, Neon |
| `mysql` | MySQL, Cloud SQL, Aurora MySQL, Azure Database for MySQL, PlanetScale, TiDB |

It is a Go module of its own, so the drivers' dependencies stay out of
pulseforge (it uses the pulseforge module in this checkout through a
`replace` directive).

## Build and pin

```sh
cd extensions/sql-adapter
go build -o /path/to/plans/bin/pulseforge-sql .
pulseforge adapters add --lock /path/to/plans/adapters.lock orders-db /path/to/plans/bin/pulseforge-sql
```

The run starts the binary only when `adapters.lock` beside the plan pins
it. Declaring it in a plan, the kinds (`query`, `exec`, `tx`), options and
what it measures are in [docs/adapters.md](../../docs/adapters.md).

## Test

```sh
go test ./...                                   # the emulator test skips
docker run -d -p 9010:9010 gcr.io/cloud-spanner-emulator/emulator
SPANNER_EMULATOR_HOST=localhost:9010 go test ./...
```

With the emulator, a DSN such as
`projects/p/instances/i/databases/d?autoConfigEmulator=true` creates the
instance and database on first use.

## Add a database

Blank-import its `database/sql` driver in [main.go](main.go), add the
driver's name to `drivers`, and, if its errors carry codes worth telling
apart (deadlock, throttling), map them in `classify`. Nothing in pulseforge
changes. SQL Server (`github.com/microsoft/go-mssqldb`), Oracle
(`github.com/sijms/go-ora/v2`), Snowflake, BigQuery, ClickHouse, Databricks
and SQLite all have such drivers.
