# refserver — ground-truth latency target (SPEC-06)

HTTP and gRPC echo server with a **control API** for scripted service times, stalls, errors, slow bodies, and connection resets. Every handled request appends a ground-truth `service_time_ns` row (handler work excluding client read wait where practical).

## Run

```bash
go build -o bin/refserver ./cmd/refserver
bin/refserver -http :8088 -grpc :9088 -truth-log /tmp/refserver-truth.jsonl
```

| Flag | Default | Purpose |
| --- | --- | --- |
| `-http` | `127.0.0.1:8088` | HTTP + control |
| `-grpc` | `127.0.0.1:9088` | gRPC Echo |
| `-truth-log` | (empty) | Optional JSONL append log |

## Control API

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/control/health` | Liveness |
| POST | `/control/script` | JSON behaviour profile |
| GET | `/control/truth?limit=N` | Recent ground-truth records |

### Script JSON (examples)

Fixed latency:

```json
{"latency":{"kind":"fixed","fixed_ns":5000000},"rand_seed":42,"error_rate":0}
```

Bimodal:

```json
{"latency":{"kind":"bimodal","low_ns":2000000,"high_ns":20000000,"high_weight":0.1},"rand_seed":1}
```

Heavy-tailed:

```json
{"latency":{"kind":"heavy_tailed","median_ns":5000000,"sigma":0.9},"rand_seed":2}
```

Stall all handlers for 500ms from apply time:

```json
{"latency":{"kind":"fixed","fixed_ns":1000000},"stall_for":"500ms"}
```

Slow response body:

```json
{"slow_body":{"enabled":true,"body_bytes":65536,"bytes_per_sec":32768}}
```

## Data plane

| Method | Path | gRPC |
| --- | --- | --- |
| GET/POST | `/http/echo` | `Echo` (`refserver/gen/v0/echo.proto`) |

Errors: HTTP 500 / gRPC `Internal` at `error_rate`. `reset_connection: true` closes the HTTP connection via hijack.

## Accuracy harness

See `bench/accuracy/` — compares open-loop generator percentiles to `/control/truth` plus a measured network baseline.