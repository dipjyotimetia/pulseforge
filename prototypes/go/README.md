# SPEC-07 Go scheduler prototype

Throwaway open-loop scheduler for the engine language gate.

## Build

```bash
make -C prototypes/go build
```

## Run

```bash
# Start local echo (see bench_test) or point -url at httpecho.
bin/pfproto-go -rate 5000 -duration 3s -workers 4 -url http://127.0.0.1:PORT/echo -mode http

# Sidecar (unix echo server)
bin/pfproto-go -rate 1000 -duration 3s -mode sidecar -socket /tmp/pf-echo.sock
```

## Flags

`-rate`, `-duration`, `-workers`, `-url`, `-mode=http|sidecar`, `-socket`, `-arrival=constant|poisson`, `-inflight`, `-deadline`, `-json`

Per-worker HDR histograms feed aggregated p50/p99/p99.9 scheduler lag and arrival latency in the JSON report.