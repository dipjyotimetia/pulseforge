# Black-box load tool comparison (SPEC-06)

Matched settings against `refserver` for throughput, CPU, memory, and error rate. These scripts are **wrappers only** — no AGPL competitor source is vendored (ADR-020).

## Prerequisites

1. Start refserver (defaults `http://127.0.0.1:8088`):

   ```bash
   go build -o bin/refserver ./cmd/refserver
   bin/refserver -http :8088 -grpc :9088
   ```

2. Apply a fixed latency script (example):

   ```bash
   curl -sS -X POST http://127.0.0.1:8088/control/script \
     -H 'Content-Type: application/json' \
     -d '{"latency":{"kind":"fixed","fixed_ns":5000000},"rand_seed":1,"error_rate":0}'
   ```

3. Install whichever tools you want to compare (`vegeta`, `wrk`, `goose`, `k6`). Missing tools print `SKIP` and still write a results template under `bench/results/`.

## Run all wrappers

```bash
export REFSERVER_URL="${REFSERVER_URL:-http://127.0.0.1:8088}"
export DURATION=10s
export RATE=200
./bench/compare/run_all.sh
```

## Publishing results

Fill `bench/results/compare-<tool>-<timestamp>.json` templates with:

| Field | Meaning |
| --- | --- |
| `throughput_rps` | Sustained requests/sec |
| `error_rate` | Fraction of non-2xx responses |
| `p50_ms` / `p99_ms` | Client-observed latency |
| `cpu_percent` | Process or host CPU during steady window |
| `memory_mb` | RSS or working set |
| `host_class` | e.g. `ubuntu-22.04-4vcpu` (document runner) |

For CI stability, repeat five runs on the same host class and compare medians (see SPEC-06).

Ground truth service times: `GET $REFSERVER_URL/control/truth?limit=5000`.