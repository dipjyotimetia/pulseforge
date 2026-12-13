# Migrating from PulseForge

PulseForge was renamed to **Typhon** before its first tagged release. The
binary, Go module, container image, metric names, environment variables,
Kubernetes object names and dashboards all use the new name. This page lists
what changed, what still accepts the old name, and what stayed the same on
purpose.

## What still accepts the old name

| Old | New | Compatibility |
| --- | --- | --- |
| `PULSEFORGE_*` environment variables | `TYPHON_*` | Every `TYPHON_X` falls back to `PULSEFORGE_X` when unset, with a one-time warning on stderr. The new name wins when both are set. Both prefixes stay reserved: plans cannot read either through `secret://env`, and neither reaches adapter sidecars. |
| `.pulseforge/allow` next to a scenario | `.typhon/allow` | Read when `.typhon/allow` does not exist. `typhon init` writes `.typhon/allow`. |

## What changed with no alias

Update these by hand. None of them had a tagged release under the old name.

| Old | New |
| --- | --- |
| Go module `github.com/dipjyotimetia/pulseforge` | `github.com/dipjyotimetia/typhon` (also `.../extensions/sql-adapter`) |
| binary `pulseforge`, `cmd/pulseforge` | `typhon`, `cmd/typhon` |
| image `ghcr.io/dipjyotimetia/pulseforge` | `ghcr.io/dipjyotimetia/typhon` |
| Prometheus metrics `pulseforge_*` (including `pulseforge_controller_*` and the mock server's `pulseforge_mock_*`) | `typhon_*` |
| OpenTelemetry meter `pulseforge`, instruments `pulseforge.*`, span attributes `pulseforge.*` | `typhon`, `typhon.*` |
| Prometheus rule groups and alerts (`PulseForgeHighErrorRate`, ...) | `typhon.*`, `TyphonHighErrorRate`, ... |
| Grafana dashboard file and uid | `deploy/grafana/typhon-dashboard.json`, uid `typhon-run` |
| HTTP request header `X-PulseForge-Synthetic` | `X-Typhon-Synthetic`: update any filter in the system under test that drops or tags synthetic traffic |
| JUnit suite and classnames `pulseforge.*` | `typhon.*` |
| Kubernetes names `pulseforge-<run>-*`, label `pulseforge/run-id`, Secret `pulseforge-auth`, namespace default `pulseforge`, mounts under `/etc/pulseforge` and `/var/lib/pulseforge` | `typhon-*`, `typhon/run-id`, `typhon-auth`, `typhon`, `/etc/typhon`, `/var/lib/typhon` |
| adapter names `pulseforge-sql`, `pulseforge-echo` | `typhon-sql`, `typhon-echo` (re-run `typhon adapters add --lock` to re-pin a rebuilt binary) |

Runs started by an old build must be cleaned up with the old label:
`kubectl delete ... -l pulseforge/run-id=<run id>`.

Metric renames break saved queries. During a switch-over, Prometheus can
rename old series at scrape time so dashboards see one name:

```yaml
metric_relabel_configs:
  - source_labels: [__name__]
    regex: pulseforge_(.*)
    target_label: __name__
    replacement: typhon_$1
```

## What stayed the same, on purpose

These names are part of the frozen v0 wire contract or of evidence already
on disk, so changing them would break old peers and old evidence silently:

- Protobuf packages `pulseforge.adapter.v0`, `pulseforge.worker.v0`,
  `pulseforge.plan.v0`, `pulseforge.evidence.v0` and
  `pulseforge.refserver.v0`. They set gRPC and Connect method paths
  (`/pulseforge.worker.v0.WorkerControl/...`), `Any` type URLs and the JSON
  form. Adapter sidecars written against v0 keep working unchanged. Only the
  `go_package` option moved to the new module path; the descriptors are
  otherwise byte-identical. The rename to `typhon.*` belongs with v1 (see
  [contracts/README.md](../contracts/README.md)).
- The mock server's streaming echo service `pulseforge.stream.v0.Echo`.
- Strict-execution record schemas `pulseforge.execution.*/v1` and the
  `pulseforge_version` key in evidence files, so `typhon collect` and
  `typhon report` read evidence written before the rename.
- The conformance sample bundle in `conformance/evidence/sample_bundle`.
