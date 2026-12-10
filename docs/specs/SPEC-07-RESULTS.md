# SPEC-07 results (smoke gate on CI/cloud VM)

**Date:** 2026-12-10  
**Harness:** `prototypes/gate` (`make gate` or `prototypes/gate/run_gate.sh`)  
**Host class:** Cloud CI VM, Linux amd64, **4 logical CPUs** (not SPEC-07 formal hardware)

## Methodology

1. Build `prototypes/go/cmd/pfproto` and `prototypes/rust` (`pfproto-rust`, Rust 1.88).
2. Local HTTP echo (`prototypes/echolib`) and minimal Unix-socket echo (sidecar smoke, not full adapter gRPC).
3. Open-loop **constant** arrivals, HTTP/1.1 keep-alive, bounded in-flight **drop**, per-worker HDR merge, 50 ms op deadline.
4. Rates **1k** and **5k** ops/s, **3 s** per run, **3 runs** averaged (formal SPEC-07: **5 runs** on **two 8-vCPU dedicated** hosts at 1k / 10k / 50k).
5. ADR-018 gate applied; memory criterion marked **inconclusive** when `inflight < 10k` (100k-session target not reachable in smoke).

## Raw summary (HTTP, 5k target, 3-run average)

| Language | Achieved ops/s | p99.9 scheduler lag (ns) | p99.9 arrival latency (ns) | VmRSS (bytes) |
|----------|----------------|--------------------------|------------------------------|---------------|
| Go       | 4998           | 1 234 687                | 1 656 063                    | 13 663 232    |
| Rust     | 5000           | 72 591                   | 114 575                      | 4 252 672     |

Peak **ops/s/core** (4 cores): Go **1249**, Rust **1250** — no 1.25× throughput win.

**80% load** comparison (4k ops/s target): Rust p99.9 scheduler lag **268 µs** vs Go **1.24 ms** (Rust wins lag criterion).

## Sidecar overhead (1k ops/s smoke)

| | Go added p50 (ns) | Go added p99 (ns) | Rust added p50 (ns) | Rust added p99 (ns) |
|--|-------------------|-------------------|---------------------|---------------------|
| Unix echo vs HTTP | −30 208 | −52 480 | −2 096 | +19 008 |

Negative values are within measurement noise at this rate; both paths stay **well below** the 2 ms p99 scheduler-lag budget on smoke. Formal ADR-003 numbers require the Unix **gRPC adapter** path at 1k/10k/50k.

## ADR-018 gate (smoke)

| Criterion | Rust wins? |
|-----------|------------|
| ≥1.25× sustainable ops/s/core | No |
| ≤0.5× p99.9 scheduler lag @ 80% load | **Yes** |
| ≤60% memory @ 100k sessions | Inconclusive (smoke inflight cap) |

**Rust wins counted:** 1 of 3 → **`engine_language`: `go`**

**Confidence:** `provisional_smoke_ci_vm` — dedicated-host matrix required before rescinding provisional status.

## Provisional M1 decision

**Engine language for M1:** **Go** (per smoke gate). Re-run `make gate` on formal hosts before locking Rust; Rust showed materially lower scheduler lag on smoke but did not clear the throughput bar.

## Effort estimate (formal matrix)

| Activity | Estimate |
|----------|----------|
| Provision 2× 8-vCPU dedicated hosts, pinning, echo sidecars | 4–6 engineer-hours |
| 5-run matrix (Go + Rust × 3 rates × HTTP + sidecar) | 6–8 engineer-hours |
| Analysis, ADR update, artifact commit | 2–3 engineer-hours |
| **Total** | **12–17 engineer-hours** |

## Artifacts

- `prototypes/gate/results/decision.json`
- `prototypes/gate/results/avg_*_http_*.json`
- Per-run JSON under `prototypes/gate/results/`