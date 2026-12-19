# Typhon architecture

Condensed architecture for the plan-driven load and journey engine. Normative detail lives in [specs](specs/INDEX.md), [ADRs](adr/), and contract protos.

## System context

```mermaid
flowchart LR
  YAML[YAML_or_SDK] --> Compiler
  Compiler --> Plan[Plan_digest]
  Plan --> Controller
  Controller --> Workers
  Workers --> Engine[Scheduler_Interpreter]
  Engine --> AdapterHost
  AdapterHost --> Builtins[HTTP_gRPC_builtin]
  AdapterHost --> Sidecars[UDS_gRPC_sidecar]
  Engine --> Correlator
  Workers --> Evidence[Evidence_bundle]
```

**Standalone mode (M1):** one `typhon` binary embeds controller, worker, and correlator with strict import boundaries ([ADR-015](adr/ADR-015.md)).

**Distributed mode (M3+):** one controller coordinates leased worker slots. In strict runs, workers prepare the engine and acknowledge their current grants before the controller commits a common future start. Strict evidence outlives compute, and with `controller --resume` a restarted controller rehydrates a strict execution from its journal and finishes it while the workers keep their load ([ADR-026](adr/ADR-026.md)); a legacy run's controller state is in memory only. See [strict execution](strict-execution.md) for the roster, evidence and remaining provider boundaries.

**Multi-run controller:** `typhon controller serve` hosts many runs behind one listener, each an unchanged single-run controller with its own secret, run-scoped tokens and evidence directory; worker calls are routed by the run their token names, and admission is refused when the run cap or the memory or evidence budget is exhausted ([ADR-030](adr/ADR-030.md)).

## Components

| Component | Package / path | Responsibility |
| --- | --- | --- |
| Compiler | `internal/compiler/` | YAML/SDK → validated Plan protobuf + digest + source map |
| Controller | `internal/controller/` | Run lifecycle, policy, leases (M3), worker assignment |
| Worker run loop | `internal/engine/run` | Wires scheduler, executor pool, closed-loop users, adapters, recorder and bundle for one shard |
| Scheduler | `internal/engine/scheduler` | Open-loop arrival generation (constant, Poisson, ramp, stages) and overload policy |
| Interpreter | `internal/engine/interp` | Opcode VM over the Plan's step table, FORK/JOIN, captures |
| Correlator | `internal/engine/correlator` | Match async events to open `AWAIT` handles via capture keys |
| Adapter host | `internal/engine/host` | Sessions, credits, Execute/Subscribe framing |
| Built-in adapters | `internal/adapters/http`, `internal/adapters/grpc`, `internal/adapters/grpcstream`, `internal/adapters/ws`, `internal/adapters/driver` | In-process shims implementing the Adapter contract. Pub/Sub and Temporal are sidecars in `extensions/` |
| Sidecar adapters | `internal/adapters/kafka`, user binaries | gRPC over a Unix socket ([ADR-003](adr/ADR-003.md)). `run` serves the Kafka adapter in-process on a private socket; `cmd/kafka-adapter` is the same adapter as a separate binary |
| Recorder | `internal/engine/record` | Timestamps, HDR histograms, validity counters |
| Live metrics | `internal/engine/export`, `internal/engine/otel` | Prometheus `/metrics` and remote-write, OTLP metrics and traces ([observability.md](observability.md)) |
| Reports | `internal/engine/summary`, `internal/engine/report` | `summary.json`, JUnit, the end-of-run summary and the HTML report ([reporting.md](reporting.md)) |
| Evidence bundle | `internal/engine/bundle` | Writes the evidence directory ([SPEC-14](specs/SPEC-14.md)) |
| Verdict engine | `internal/engine/verdict` | Validity gates and objectives from counters and histograms ([SPEC-14](specs/SPEC-14.md)) |
| CLI | `internal/cli/` | Every `typhon` command: `run`, `local`, `controller`, `worker`, `provision`, `report`, `capacity`, `import`, `mock-server` and the rest ([guide.md](guide.md)) |
| Provisioner | `internal/provisioner/` | Kubernetes manifests/jobs for distributed runs (M3) |
| refserver | `cmd/refserver`, `internal/refserver` (proto in `refserver/gen/v0`) | Ground-truth latency HTTP/gRPC target ([SPEC-06](specs/SPEC-06.md)); `typhon demo-server` serves it |
| Mock server | `internal/mockserver/` | Multi-protocol system under test with server-side truth (`typhon mock-server`, [deploy/demo](../deploy/demo/README.md)) |
| Contracts | `contracts/` | Plan, Adapter, Evidence, Worker v0 protos + TIMING.md; compatibility rules in [contracts/README.md](../contracts/README.md) |
| Conformance | `conformance/` | Cross-language contract tests |
| Plan SDK | `pkg/plan` | Go plan authoring with digest parity (a TypeScript SDK is not started) |
| Adapter SDK | `pkg/adaptersdk`, `pkg/adapterkit` | Write a Go sidecar adapter; check any adapter against contract v0 |
| Declared adapters | `internal/extadapter`, `pkg/sqladapter` | Sidecars a plan declares (`adapters.<name>.sidecar`), pinned in adapters.lock and routed by adapter id; a database/sql adapter for any SQL database |

### Dependency rules (enforced in build)

| Module | May import |
| --- | --- |
| Scheduler / interpreter / recorder | Plan types, timing helpers — **no** protocol clients |
| Adapter host | Adapter contract, Plan operation descriptors |
| Built-in / sidecar adapters | Adapter contract only |
| Controller | Plan, Worker, Evidence APIs — not adapter internals |

## Worker internals

One worker process (or goroutine pool) per assigned scenario shard:

```
┌─────────────────────────────────────────────────────────┐
│ Worker                                                   │
│  ┌──────────────┐    ┌────────────────┐   ┌──────────┐ │
│  │ Scheduler    │───▶│ Interpreter VM │──▶│ Adapter  │ │
│  │ (open-loop)  │    │ (opcodes)      │   │ host     │ │
│  └──────────────┘    └───────┬────────┘   └────┬─────┘ │
│                              │                  │       │
│                       ┌──────▼──────┐    ┌──────▼─────┐ │
│                       │ Correlator  │    │ Built-in / │ │
│                       │ (awaits)    │    │ sidecar    │ │
│                       └─────────────┘    └────────────┘ │
│  ┌──────────────┐                                       │
│  │ Recorder     │◀── monotonic timestamps per op       │
│  └──────────────┘                                       │
└─────────────────────────────────────────────────────────┘
```

**Scheduler:** priority queue of intended arrival times; supports constant rate, Poisson, index ramps and time-based `stages`; applies scenario `OverloadPolicy` when queue or in-flight limits hit ([ADR-011](adr/ADR-011.md)). Dispatched arrivals go to one shared queue served by an elastic executor pool, so journeys run concurrently: it starts at the scenarios' `inFlight` ceilings (at most 256), grows whenever an arrival is queued with no idle executor, up to the `inFlight` ceilings (or a memory-derived limit for a scenario without one), and retires executors idle for 5 s; `run --executors N` fixes it instead ([ADR-023](adr/ADR-023.md)). The wait in that queue is the `queue_wait_nano` series and the `p99_queue_wait` gate ([ADR-022](adr/ADR-022.md)). In a distributed run a Poisson scenario's shard draws its own seeded stream at the rate divided by the shard count, in time blocks so a late replacement seeks to its start in O(1) ([ADR-029](adr/ADR-029.md)). Journeys the hard end cuts off count as `interrupted`, not failed; a request the target left unanswered through the whole graceful stop counts as a failed request of class `cut_off`, and other requests cut at the end only in `ops.cut_off`.

**Closed-loop users:** a `vus:N[,think=DUR]` scenario bypasses the arrival scheduler. N users each run the journey back to back until the hard end, or at most K times each with `,iterations=K` ([ADR-021](adr/ADR-021.md)). In a distributed run the users are spread over every worker (each worker takes its share, whatever open-loop scenario it was given). Their iterations are counted as `vu_iterations` and stay out of the open-loop missed-arrival and scheduler-lag signals.

**Interpreter:** deterministic opcode loop over `Steps` table; manipulates session registers, captures, and fork/join trees; evaluates CEL subset expressions between steps ([ADR-006](adr/ADR-006.md)).

**Adapter host:** maintains adapter sessions. The engine's own adapters (http, grpc, grpcstream, websocket, driver) run inline on the journey's goroutine with no credit window, since the executors and users that call them already bound their concurrency ([ADR-023](adr/ADR-023.md)). Sidecars get `ExecuteFrame` messages under a credit window (at least **256** credits, more for a run with more concurrency); the host enforces deadlines and grace and surfaces backpressure to validity counters. Errors from the generator's own resources (`EMFILE`, `ENFILE`, `EADDRNOTAVAIL`, `EADDRINUSE` from its own dial, socket or file call) are error class `generator_fault`, which makes a run invalid rather than failed.

**Correlator:** indexes `AWAIT_REG` / `AWAIT` handles by correlation keys produced in-plan ([ADR-016](adr/ADR-016.md)); resumes interpreter when matching adapter events arrive.

## Plan model

Authoring compiles to `contracts/plan/v0/plan.proto`. Logical tables:

| Table | Purpose |
| --- | --- |
| `Header` | Format version, digest algorithm, metadata |
| `Capabilities` | Max sessions, adapters allowed, capture limits |
| `Scenarios` | Named scenario, arrival process, overload policy, thresholds |
| `Steps` | Opcode stream per scenario |
| `Templates` | Reusable step subsequences |
| `Expressions` | CEL subset for guards and computed fields |
| `Captures` | Extract fields from responses/events into registers |
| `Metrics` | Histogram/counter definitions for evidence |
| `DataSources` | External data feeds (CSV, generators) |
| `Thresholds` | Objective definitions tied to TIMING.md denominators |
| `SourceMap` | YAML ↔ plan offsets for diagnostics |

### Opcodes (v0)

| Opcode | Meaning |
| --- | --- |
| `OP` | Dispatch adapter operation (method + payload ref) |
| `AWAIT_REG` | Register correlation key for subsequent await |
| `BIND` | Bind capture/register from prior outcome |
| `AWAIT` | Suspend until correlator delivers matching event |
| Stream ops | `STREAM_OPEN`, `STREAM_SEND`, `STREAM_RECV`, `STREAM_CLOSE` |
| `SET` | Write register / metric label |
| Jumps | Conditional and unconditional PC updates |
| `LOOP` | Bounded loop over step range |
| `FORK` / `JOIN` | Parallel scenario branches with join semantics |
| `PAUSE` | Scheduler idle window (think time) |
| `ASSERT` | Fail scenario if expression false |
| `TXN_BEGIN` / `TXN_END` | Group ops for atomic evidence counters |
| `END` | Terminate scenario |

**Digest:** canonical JSON → SHA-256 ([ADR-005](adr/ADR-005.md)).

## Timing ([SPEC-02](specs/SPEC-02.md))

Per operation on **host monotonic** clock ([ADR-007](adr/ADR-007.md)):

| Timestamp | When recorded |
| --- | --- |
| `intended` | Scheduler commits arrival |
| `dispatched` | Adapter host accepts work |
| `first_byte` | First response/stream chunk |
| `completed` | Outcome finalized |

| Measure | Definition |
| --- | --- |
| Scheduler lag | `dispatched − intended` |
| Operation latency (headline) | `completed − intended` ([ADR-009](adr/ADR-009.md)) |
| Service / adapter latency | `completed − dispatched` (and first-byte variants) |
| Arrival latency | Intended-to-intended spacing vs target process |

**Overload policies:** `Drop`, `Queue` (bounded), `Abort`. Objective denominators use **scheduled** ops ([ADR-010](adr/ADR-010.md)).

**Default validity limits (starting points):** missed-arrival 0.1%; p99 scheduler lag 2 ms; generator CPU 80%; adapter backpressure 1%; subscription lag 1 s; clock offset 5 ms between hosts.

## Adapter lifecycle

Sidecar and built-in adapters implement the same gRPC-shaped API ([ADR-014](adr/ADR-014.md)):

```
Describe → Validate(plan fragment) → Prepare(run config)
    → Sessions(open) → Execute / Subscribe (stream) → Shutdown
```

| Phase | Notes |
| --- | --- |
| `Describe` | Kind, capabilities, config schema ([ADR-008](adr/ADR-008.md)) |
| `Validate` | Reject plan operations this adapter cannot perform |
| `Prepare` | Allocate clients, topic handles, connection pools |
| `Sessions` | Session-scoped state (cookies, consumer group, stubs) |
| `Execute` | Unary/stream frames: `ExecuteFrame` → `OutcomeFrame` |
| `Subscribe` | Long-lived ingestion feeding correlator |
| `Shutdown` | Release resources; must be idempotent |

**Credits:** adapter returns outstanding credit count; host stops sending when window exhausted (at least 256, sized from the run's concurrency). **Liveness:** if stats heartbeats miss three intervals, host cancels and records validity fault. **Capture limit:** 64 KiB per capture unless plan mandates redaction.

**Transport:** Unix-domain gRPC by default ([ADR-003](adr/ADR-003.md)); optional shared-memory transport may be added without proto breakage if benchmarks require it.

## Evidence bundle layout

A directory per run (a distributed worker uploads it to the controller as a zip; [ADR-013](adr/ADR-013.md), [contracts/evidence/v0/spec.md](../contracts/evidence/v0/spec.md)):

```
manifest.json            # file paths + SHA-256 hashes
run.json                 # run facts: run id, verdict exit code, timings
plan.pb                  # exact plan bytes executed
counters.pb              # named counters
histograms/<series>.pb   # HDR V2 bytes inside evidence.v0.Histogram ([ADR-012](adr/ADR-012.md))
intervals/<n>.pb         # time-bounded counter snapshots
journeys.pb              # journey outcome totals
validity.json            # verdict + reasons vs TIMING.md limits
objectives.json          # threshold verdicts vs Plan thresholds
environment.json         # runtime notes, including partial distributed merges
shards.json              # shard assignment
adapters.json            # adapters used
samples.jsonl            # optional sample lines
ambiguous.jsonl          # optional ambiguous correlations
summary.json             # derived after sealing (summary/v1); not in the manifest
```

A compiled plan stores `hardEnd` as a digest-stable duration in `Header.hard_end_unix_nano` when the value is below the Unix-nano floor. Standalone runs turn that duration into one absolute wall deadline at start. The worker proto can carry the same absolute deadline on `StartScenario.hard_end_unix_nano`.

Validator recomputes manifest digests and both verdict objects. Rate and scheduler-lag gates are recomputed from `scheduled`, `missed`, and the `scheduler_lag_nano` histogram. Tampering fails closed.

In a distributed run each run's evidence goes to a directory of its own, `<evidence>/<plan>-<UTC time>-<4 hex>/` (a strict execution's is its execution id), with the worker uploads under `workers/`; nothing earlier is removed, so a long-lived evidence volume grows with every run until you prune it. The controller's `Finish` merges every worker upload into its `merged/`: `counters.json` (summed counters), `histograms/<series>.pb` (HDR histograms merged per series), and `latency.json` (count, min, p50, p90, p99, p99.9, max per series, read from the merged histograms). Fleet percentiles always come from the merged distribution, never from averaging per-worker percentiles. The merge reads histograms from their encoded bytes, buckets in parallel, and reads worker intervals back from the stored bundles a window at a time, so controller memory does not grow with run length times workers. `merged/intervals/` puts each worker snapshot's counters into the merged time buckets it overlaps, split in proportion to the overlap (the series still sums exactly to the run totals); gauges (`in_flight`, `vus`, `active.*`) take each worker's latest reading in a bucket, summed over workers; peaks (`in_flight_peak`, `vus_peak`, `gen_open_files`, `gen_heap_bytes`) take each worker's maximum, summed over workers, and `gen_gc_pause_max_nano` the largest worker's. A snapshot's latency histograms cannot be split, so each goes whole to the bucket it overlaps most. `merged/worker_intervals.json` holds every worker's `ops.total` and `ops.failed` per merged bucket (the buckets themselves carry `worker:<id>:ops.total` only for fleets of at most 32 workers).

`Finish` also judges the fleet the way a standalone run is judged and writes `merged/summary.json` (the same `summary/v1` schema as a single run) and `merged/fleet.json`. Validity gates and plan thresholds are recomputed over the merged counters and histograms, and a failed journey on any worker is an objective failure. The run is also **invalid** when the fleet cannot vouch for its evidence: a worker reported a failed validity signal of its own (for example `overload_abort`), a slot never uploaded (`missing_worker_evidence`, only reachable through `FinishPartial`), or a slot changed hands after its first worker died (`worker_failover`, because that worker's share of the load hit the target but was never measured), or, in a strict execution, a worker was lost after the start (`worker_lost`: the rest of the fleet is stopped, see [strict-execution.md](strict-execution.md)). A closed-loop run that was paused is invalid too (`paused_arrival_rate`, unless `--allow-pause`). Each worker is also judged on its own against the generator-health gates (`worker:<id>:<signal>` records), so one saturated worker is not diluted by the rest: a resource fault, an in-flight ceiling hit or backpressure time over its limit fails any worker, while the rate and p99 gates (`missed_arrival_rate`, `p99_scheduler_lag`, `p99_queue_wait`) fail a worker only when its count over the limit is too large to be chance for a worker at the allowed share (a binomial test at 0.1% for the whole fleet, split over every worker and gate), because one worker holds only a small sample of the fleet's load. When the plan declares SLOs, a failed journey of a scenario with an SLO is judged by that SLO's error budget rather than failing the fleet on its own. Exit codes match standalone: 0 pass, 1 objective fail, 2 invalid, 3 tool error.

## Run state machine (controller)

```
                    ┌──────────┐
                    │ Created  │
                    └────┬─────┘
                         │ validate plan + policy
                         ▼
                    ┌──────────┐
               ┌───│ Validated│
               │   └────┬─────┘
               │        │ start
               │        ▼
               │   ┌──────────┐     pause    ┌────────┐
               │   │ Running  │─────────────▶│ Paused │
               │   └────┬─────┘◀─────────────│        │
               │        │ resume             └────────┘
               │        │
               │        │ deadline / operator
               │        ▼
               │   ┌────────────┐
               └──▶│ Finalizing │──┐
                   └────────────┘  │
                         │         │ fault
         ┌───────────────┼─────────┴───────────────┐
         ▼               ▼                         ▼
   ┌──────────┐   ┌──────────┐              ┌──────────┐
   │Completed │   │ Aborted  │              │ Failed   │
   └──────────┘   └──────────┘              └──────────┘
```

**Hard end time** transitions Running → Finalizing regardless of scenario completion ([ADR-019](adr/ADR-019.md)). Evidence fragments flush during Finalizing. The deadline counts from the scheduled start that every worker receives, not from Open, and `Finish` completes a run that is already Finalizing.

**Pause** holds every worker's scheduler. Arrivals whose intended time falls inside the pause are skipped and counted as `paused`, outside both `scheduled` and `missed`, so they do not fire late in a burst on resume and do not count against the arrival-rate gate. The hard end does not move: a pause spends run time.

**Worker slots and failover.** With `--workers N` the controller holds N slots. A worker that registers takes a free slot; when none is free and the run is still validated, running, or paused, it takes over a slot whose worker's lease has lapsed before that worker uploaded. The slot changes hands only once the lease is past its expiry by the worker's lease-check interval, the `--max-clock-skew` bound and a short stop allowance, so the dead worker has stopped its load before the replacement starts; the worker in turn stops early by the uncertainty of its clock-offset estimate. The new lease gets a higher fencing token, so the dead worker's late upload is rejected, and the replacement receives the run's original start and absolute hard end so it runs only the time that is left. A slot whose worker uploaded is never reassigned. Workers retry registration while the controller is unreachable or every slot is held by a live worker; a `worker --spare` keeps retrying until a slot fails over or the run passes its hard end. A failover still makes the fleet invalid unless `--max-lost-share` tolerates the share of the load the lost slots owned over windows with no evidence (`lost_load_share`, [ADR-024](adr/ADR-024.md)). The default lease TTL grows by 1 s per 100 workers past 100 (at most 15 s), so a large fleet's late renewals at the hard end do not fail healthy workers over.

**Unattended runs.** `typhon controller --auto` waits for every slot to register (or, with `--min-workers K`, for the register timeout and at least K, then re-shards the plan over the registered workers through `StartScenario.binding`; [ADR-025](adr/ADR-025.md)), starts, waits for the hard end and all uploads (finishing partially after `--finish-grace`), and exits with the fleet verdict code. `typhon provision` renders a scenario ConfigMap, a controller Service and Job running `--auto`, and a worker Job whose failed pods are replaced (in a strict execution a worker pod is never retried: `backoffLimit: 0`); the ConfigMap also carries the scenarios' includes and data files at their relative paths. Each worker's identity is its pod name. Only the controller holds the secret; workers hold a join token (role `join`, subject the run id) that may only register, and Register answers it with a worker token for that pod.

**Transport.** The controller serves WorkerControl with ConnectRPC handlers on one HTTP port, so the same endpoint answers Connect, gRPC and gRPC-Web clients (workers use the Connect client over HTTP/2; adapters stay on grpc-go over Unix sockets). The same port serves `GET /api/status` (RunStatus as JSON, viewer or operator token), `GET /metrics` (Prometheus fleet gauges) and a live dashboard at `/`. Operators can also stream status with the `Watch` RPC. Status is built at most every 250 ms and shared by every reader. Workers send each heartbeat window's latency as a sparse log-linear histogram (and those of their busiest steps, up to the controller's `--live-steps` limit), which the controller merges into ten one-second slots for true live fleet p50/p95/p99 ([ADR-027](adr/ADR-027.md)). WorkerControl is plaintext (HTTP/1.1 and h2c) unless the controller gets `--tls-cert/--tls-key`; `--tls-client-ca` also requires worker certificates (mutual TLS). Bearer tokens are always checked. `provision --tls-secret` mounts a cert-manager style Secret (`tls.crt`, `tls.key`, `ca.crt`) into both Jobs. Uploads may be up to `--max-upload-mib` (256 MiB by default) and must be a zip with `counters.pb` at the root. Workers stream them in 4 MiB chunks, each with its SHA-256 and the bundle's on the last (`UploadEvidenceStream`; older peers send one message), or, with a shared `--shared-upload-dir` volume, send a `file://` reference and SHA-256 that the controller reads only inside that directory ([ADR-028](adr/ADR-028.md)). The controller reads `--max-concurrent-uploads` at a time and the rest keep their place in the queue. A worker's newer Session stream replaces its older one, and frames a failed send took are redelivered.

**Arrival budget.** Each worker refuses a run whose scenarios schedule more than 100,000,000 arrivals in all (counted at the fleet rate, not the shard share) unless the cap is lifted: `controller --max-arrivals N` (with `--allow-high-load` when N is above 100,000,000) sends a fleet-wide budget with `StartScenario` that lifts it, and `worker --allow-high-load` lifts it for one worker.

## Lease state machine (worker, M3)

```
Pending ──grant──▶ Active ──renew──▶ Active
                    │                │
                    │ expire/revoke  │
                    ▼                ▼
                Released          Expired
```

`internal/controller/` is the in-memory run manager. It grants fenced leases, checks caller identity, and serves WorkerControl. `internal/provisioner/` calibrates replica size from the plan and renders Kubernetes manifests. The correlator can run in-process or as its own role.

## Repository layout

The layout follows the usual Go conventions: binaries in `cmd/`, everything
the binaries are built from in `internal/` (not importable from other
modules), and `pkg/` only for the Go APIs that other projects are meant to
import. The generated contract packages under `contracts/` are public too, and
their import paths are frozen with the v0 wire format.

```text
typhon/
  cmd/
    typhon/            # the typhon binary (every role and command)
    kafka-adapter/         # the Kafka adapter as a standalone sidecar
    refserver/             # ground-truth latency target for the accuracy harness
  pkg/                     # public Go APIs
    adaptersdk/            # write a sidecar adapter in Go (Serve, Handler)
    adapterkit/            # adapter contract conformance kit for any server
    plan/                  # build plans in Go with the same digest as YAML
    sqladapter/            # adapter for any database/sql driver (serve it from a small main)
  contracts/               # v0 protos, generated Go, TIMING.md, JSON schemas
    {plan,adapter,worker,evidence}/v0/
  internal/
    cli/                   # every typhon command (cobra)
    compiler/              # YAML -> Plan protobuf, digest, diagnostics
    controller/            # distributed run manager (WorkerControl, leases)
    provisioner/           # Kubernetes manifests and Jobs
    extadapter/            # sidecar adapters a plan declares, adapters.lock
    engine/{run,scheduler,interp,host,record,bundle,verdict,correlator,data,slo,
            export,otel,opmeta,port,report,summary}/
    adapters/{http,grpc,grpcstream,ws,kafka,driver,
              httpobs,grpcobs}/
    capacity/ history/ importer/ mcp/ mockserver/ refserver/
    canonical/ cel/ evidence/ logging/ netguard/ tlsconf/
  refserver/gen/v0/        # refserver Echo proto (path frozen by buf breaking)
  conformance/{plan,adapter,evidence}/   # contract conformance suites
  examples/echo-adapter/{go,python}/  # reference sidecar adapters
  extensions/sql-adapter/          # database/sql adapter (Spanner, PostgreSQL, MySQL), own module
  extensions/{pubsub,temporal}/    # Pub/Sub and Temporal sidecars (typhon-pubsub, typhon-temporal)
  extensions/sidecar/              # serves an in-process style adapter as a sidecar
  bench/{accuracy,compare,recorder}/     # accuracy harness, black-box comparisons
  deploy/{demo,grafana,prometheus,k8s}/  # demo stack, dashboard, alert rules
  docs/{adr,specs}/
  prototypes/{go,rust,gate}/             # throwaway SPEC-07 language gate
```

## Test layers

| Layer | Path / command | Purpose |
| --- | --- | --- |
| Unit | `go test ./...` | Package-level logic |
| Contract conformance | `make conformance` | Proto fixtures, digests, adapter echoes, evidence validator |
| Accuracy | `bench/accuracy` vs `refserver` | Generator vs ground truth ([SPEC-06](specs/SPEC-06.md)) |
| Competitor compare | `bench/compare` | Black-box CLIs, same scenarios |
| Language gate | `make gate` | SPEC-07 prototypes |
| Integration (M1+) | `internal/cli/` end-to-end tests | Scenarios run through the real CLI against local targets |
| Demo accuracy | `deploy/demo` + `.github/workflows/demo-accuracy.yml` | The Docker demo stack: counts and percentiles against the mock server's record, Prometheus totals against `summary.json` |
| Distributed (M3+) | `internal/controller/` tests + `typhon provision` | Leases, failover, TLS, multi-worker |

CI runs on every PR ([SPEC-01](specs/SPEC-01.md)): Buf lint (STANDARD and COMMENTS), format and FILE-level breaking checks against the base branch, a generated-code freshness check, unit tests under `-race`, conformance, the accuracy harness, `go vet`, gofmt, staticcheck, govulncheck, cross-platform builds and the container image. Changes to the engine, adapters, CLI or Go modules also run the dockerised demo accuracy check (`deploy/demo`). The contract rules are in [contracts/README.md](../contracts/README.md).