# SPEC-22: Worker contract and run manager

**Milestone:** M3  
**Depends on:** SPEC-05, SPEC-16  
**Decisions:** ADR-004, ADR-017

## Scope

A **run manager** owns one run’s lifecycle and speaks the Worker gRPC contract already generated from `contracts/worker/v0/worker.proto`. A worker process registers, heartbeats, receives scenario commands, executes the existing `internal/engine/run` loop for its assignment, and uploads the evidence directory bytes.

Standalone `pulseforge run` is unchanged. Distributed mode is an additional server and client over the same plan and evidence types.

## Interfaces

Package `controller`.

| Type | Contract |
| --- | --- |
| `Phase` | `created`, `validated`, `running`, `paused`, `finalizing`, `completed`, `aborted`, `failed` |
| `Manager` | In-memory run record, plan bytes, worker directory, gRPC `WorkerControlServer` |
| `Open` | Store the plan, require a canonical digest, move `created` → `validated` |
| `Start`, `Pause`, `Resume`, `Abort`, `Finish`, `Fail` | Legal transitions only |
| `Serve` | `grpc.Server` on a `net.Listener` |

`Register` checks `plan_content_digest` against the open run. Mismatch returns `FailedPrecondition`. Success returns `worker_id`, fencing token, lease expiry, and a `RunBinding` (scenario index and heartbeat interval). Shard fields are filled by SPEC-24; until a partition is assigned the binding uses scenario 0, shard 0 of 1.

`Session` is bidi. Worker `WorkerHeartbeat` frames are answered with `HeartbeatAck`. Manager `Start` / `Pause` / `Resume` / `Abort` enqueue `ScenarioCommand` frames for every registered worker of that run. Workers send `ProgressUpdate` and `ScenarioStatus`. `StopWorker` is sent on `Abort` and `Finish`.

`UploadEvidence` writes `bundle_bytes` under `<dir>/<run_id>/workers/<worker_id>/bundle.bin` when the worker’s lease is active (SPEC-23). A URI payload is rejected. The response echoes the stored digest.

Package `controller` worker loop: `RunWorker(ctx, dial, plan, resources)` registers, heartbeats until a start command, calls `run.Execute` with the binding’s scenario shard, then uploads the bundle file.

## Behaviour

Legal transitions:

| From | To |
| --- | --- |
| created | validated |
| validated | running, aborted, failed |
| running | paused, finalizing, aborted, failed |
| paused | running, finalizing, aborted, failed |
| finalizing | completed, failed |

Any other transition returns an error and leaves the phase unchanged. `Finish` from `running` or `paused` enters `finalizing` and then `completed` after evidence already uploaded is retained. `Tick(now)` moves a `running` or `paused` run to `finalizing` when `now` is past the plan hard end (duration taken from `Header.HardEndUnixNano`, or 30s when that field is zero or smaller than a second).

The manager does not import adapter packages. Workers call `run.Execute`; they do not reimplement the interpreter.

## Acceptance

- Table test: every illegal transition is rejected; the happy path reaches `completed`.
- Bufconn gRPC: register with the plan digest, heartbeat ack extends the lease, start command is delivered, evidence upload is accepted, a wrong digest is rejected.
- `Tick` past the hard end leaves the run in `finalizing` or `completed`.

## Tasks

- [ ] Phase machine and plan binding.
- [ ] WorkerControl server on the existing proto.
- [ ] Worker loop that executes `run.Execute` and uploads bytes.
- [ ] Tests over bufconn, no real network bind required beyond `127.0.0.1:0` when bufconn is unavailable.
