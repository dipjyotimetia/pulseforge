# Contracts

Typhon's public interfaces are protobuf packages, all at **v0**
(`contracts/VERSION` = 0.1.0), in the `typhon.` package namespace. The
package name is on the wire (RPC paths, `Any` type URLs).

| Package | File | Between | Transport |
|---|---|---|---|
| `typhon.worker.v0` | [worker/v0/worker.proto](worker/v0/worker.proto) | controller ↔ workers, operators (`Watch`, `RunAdmin`) | Connect, gRPC and gRPC-Web on one port |
| `typhon.adapter.v0` | [adapter/v0/adapter.proto](adapter/v0/adapter.proto) | engine host ↔ sidecar adapters | gRPC over a Unix socket |
| `typhon.plan.v0` | [plan/v0/plan.proto](plan/v0/plan.proto) | compiler → engine, controller → workers (by digest) | binary file, digest-checked |
| `typhon.evidence.v0` | [evidence/v0/evidence.proto](evidence/v0/evidence.proto) | engine → evidence bundle → report, controller | files in a bundle |
| `typhon.refserver.v0` | [../refserver/gen/v0/echo.proto](../refserver/gen/v0/echo.proto) | test target only | gRPC |

Every service, RPC, message, field, enum value and oneof is documented in the
`.proto` files; the generated Go code carries the same comments. Normative
behaviour that does not fit in a comment lives next to each file:
[adapter/v0/spec.md](adapter/v0/spec.md), [plan/v0/spec.md](plan/v0/spec.md),
[evidence/v0/spec.md](evidence/v0/spec.md) and [TIMING.md](TIMING.md).

## Compatibility rules

What is promised differs by package (see [STABILITY.md](../STABILITY.md)):

- **`typhon.adapter.v0`** is the extension point: sidecars in any language
  are built against older copies of `adapter.proto`, so it is frozen on the
  wire.
- **`typhon.plan.v0`** is frozen on the wire too: the plan digest names a
  test across machines and releases.
- **`typhon.worker.v0`** and **`typhon.evidence.v0`** are internal between
  Typhon processes of one release. A fleet runs one engine version: Register
  refuses a worker whose engine version differs from the fleet's. They still
  follow the rules below so that a careless change is caught, but they may
  change in a 0.x minor release with a note in the changelog.

The rules for the frozen packages:

- **Never** renumber, rename, retype or remove a field, enum value, message,
  service or RPC, and never move a type to another file.
- **Add** a field with a new number. Its zero value must mean "the old
  behaviour", because an older peer sends zero (see `RunBinding.vu_shard_count`
  or `HeartbeatAck.state_version` for the pattern). Say what zero means in the
  field's comment.
- **Plan** fields are covered by `Header.content_digest`, a SHA-256 of the
  binary encoding. Each worker compiles the plan itself, and Register refuses a
  worker whose digest (or engine version) differs from the fleet's, so a new
  plan field cannot silently mix builds. Never make the digest skip a field.
- Fields marked *Reserved* or *Informational in v0* are on the wire but no
  current build reads (or writes) them. Do not give them a new meaning in v0;
  a v1 package can drop them.

## How this is enforced

| Check | Where | What |
|---|---|---|
| `buf lint` | CI `buf` job, `make proto-lint` | STANDARD and COMMENTS categories; inline `buf:lint:ignore` comments are refused, so every exception is in [buf.yaml](../buf.yaml) |
| `buf format` | CI `buf` job, `make proto-lint` | canonical formatting |
| `buf breaking` | CI `buf` job (against the PR's base), `make proto-lint` (against `main`) | FILE category: wire, JSON and generated-code compatibility |
| generated code freshness | CI `proto` job, `make proto-check` | regenerates and fails on any diff |
| conformance | CI `conformance` job | adapter, plan and evidence fixtures |

Code generation ([buf.gen.yaml](../buf.gen.yaml),
[buf.gen.connect.yaml](../buf.gen.connect.yaml)) uses local plugins pinned as Go
tool dependencies in `go.mod`, so it is reproducible offline. The Python stubs
for the echo sidecar ([buf.gen.python.yaml](../buf.gen.python.yaml)) use pinned
BSR remote plugins.

## Deliberate departures from Buf's defaults

The lint `except` list in [buf.yaml](../buf.yaml) keeps eight STANDARD rules
off. Each one, if fixed in place, would change something a deployed peer
depends on:

| Rule | Hits | Why it stays off in v0 |
|---|---|---|
| `PACKAGE_VERSION_SUFFIX` | 5 | Buf does not accept `v0` as a version suffix. Renaming the packages changes every gRPC path and every `Any`/registry name. |
| `PACKAGE_DIRECTORY_MATCH` | 5 | Files live under `contracts/<name>/v0/`, not `typhon/<name>/v0/`. Moving them changes descriptor file names, which Go's protobuf registry and FILE breaking checks key on. |
| `SERVICE_SUFFIX` | 3 | `WorkerControl` → `WorkerControlService` changes the RPC path `/typhon.worker.v0.WorkerControl/...`. |
| `RPC_REQUEST_STANDARD_NAME`, `RPC_RESPONSE_STANDARD_NAME`, `RPC_REQUEST_RESPONSE_UNIQUE` | 3, 6, 1 | `Describe` returns `AdapterDescriptor`, `Session` and the streaming RPCs reuse frame types, `Watch` streams `RunStatus`. Binary-compatible to rename, but it breaks generated code for every adapter author. |
| `ENUM_VALUE_PREFIX`, `ENUM_ZERO_VALUE_SUFFIX` | 26, 2 | `Status.OK` and `Opcode.OP` are the zero values and are meaningful. Renaming them changes their JSON names, and adding an `UNSPECIFIED` zero would change what an unset field means. |

Two other Buf recommendations are not used, on purpose:

- **Managed mode** for `go_package`. Buf's managed mode derives the Go package
  name from the last path element (`v0`), while the code imports
  `workerv0`, `adapterv0` and so on. The files keep explicit `go_package`
  options, which also serve sidecar authors who generate with `protoc`.
- **protovalidate** annotations. The controller already validates every
  Register and UploadEvidence request against run state (run id, plan and data
  digests, lease and fencing token), which static field rules cannot express.
  Annotations would add a `buf.build/bufbuild/protovalidate` import to the
  descriptors, so every adapter author in every language would need the
  dependency, and they would change behaviour for requests that are accepted
  today (for example a negative `WatchRequest.interval_nano` is defaulted, not
  refused).

## A v1, when it comes

All of the above is cheap to fix in a new package and expensive to fix in place.
A `typhon.<name>.v1` set would: put files under `proto/typhon/<name>/v1/`,
use `...Service` names and per-RPC `XxxRequest`/`XxxResponse` messages, give every
enum an `..._UNSPECIFIED = 0` value, turn today's string enums (`RunStatus.phase`,
`WorkerStatus.lease`, `OperationKind.interaction_shape`, `Scenario.overload_policy`)
into proto enums, rename the misnamed `*_mono_nano` fields that carry Unix time,
drop the reserved fields, and add protovalidate rules where a field has a static
shape. The controller would serve v0 and v1 side by side for at least one
release so mixed fleets keep working. That needs an ADR first
([GOVERNANCE.md](../GOVERNANCE.md)).
