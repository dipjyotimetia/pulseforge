# SPEC-07 Rust scheduler prototype

Equivalent throwaway scheduler to `prototypes/go` (open-loop arrivals, HTTP keep-alive, bounded in-flight drop, per-worker HDR, deadline cancel, unix sidecar).

Requires Rust **1.100** (`rust-toolchain.toml`).

## Build

```bash
make -C prototypes/rust build
```

## Run

```bash
bin/pfproto-rust -rate 5000 -duration 3s -workers 4 -url http://127.0.0.1:PORT/echo -mode http -json /tmp/rust.json
```