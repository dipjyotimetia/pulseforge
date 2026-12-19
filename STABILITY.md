# Stability

Typhon is at **0.x**. This page says what you can build on today and what
may still change. Anything that changes is listed in
[CHANGELOG.md](CHANGELOG.md).

## Stable within 0.x

A 0.x minor release does not break these without a deprecation period of
at least one minor release and a changelog entry:

| Surface | What is promised |
| --- | --- |
| Scenario YAML | Fields documented in [docs/guide.md](docs/guide.md) keep their meaning. New fields are optional. The JSON Schema is [contracts/schemas/scenario.schema.json](contracts/schemas/scenario.schema.json). |
| Exit codes | 0 pass, 1 objective failure, 2 invalid run, 3 tool error (a failed setup or teardown hook counts as one). |
| `summary.json` | `schema_version` is checked; existing keys keep their meaning. |
| CLI | The commands under *Write and run a test*, *Results* and *Distributed runs* in `typhon --help`, and their documented flags, except those marked experimental. |
| Plan contract | `typhon.plan.v0` is frozen on the wire, and the same plan keeps the same digest. |
| Adapter contract | `typhon.adapter.v0` is frozen on the wire, so sidecars built today keep working. |

## Experimental

These work and are tested, but their flags, files or output may change in
a minor release:

- Commands and flags marked *experimental* in `--help`: `capacity`,
  `collect`, `mcp`, `provision --strict` and the strict Kubernetes profile.
- The JMeter, k6 and Vegeta importers (HAR, Postman and OpenAPI are
  stable).
- The Go packages under `pkg/` (`adaptersdk`, `adapterkit`, `plan`,
  `sqladapter`): their APIs follow semantic import versioning only from 1.0.
- The worker wire contract (`typhon.worker.v0`): a fleet runs one Typhon
  release, and Register refuses a worker of another version.
- The evidence bundle layout (`typhon.evidence.v0`): `typhon report` reads
  bundles from the same minor release; older ones load where possible.
- The Prometheus metric names and the Grafana dashboard.

## Internal

Everything under `internal/`, hidden commands (`correlator`,
`demo-server`) and the reference server's echo contract
(`typhon.refserver.v0`) can change at any time.
