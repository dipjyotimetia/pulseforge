# SPEC-24: Partitioning and the correlator role

**Milestone:** M3  
**Depends on:** SPEC-18, SPEC-22  
**Decisions:** ADR-016, ADR-017

## Scope

Split a run across workers without double-scheduling a scenario shard, and run correlation as a **role** that owns a subset of keys. The in-process engine from SPEC-18 stays the mailbox. This spec adds assignment math and a loopback HTTP role that workers can dial.

## Interfaces

Package `controller`:

```text
Assign(workers, scenarios) []Assignment
```

`Assignment` is `worker_slot`, `scenario_index`, `shard_id`, `shard_count`. Workers are spread round-robin across scenarios. `shard_count` is how many workers share that scenario. `shard_id` is this worker’s index in that group, starting at 0. `workers < 1` or `scenarios < 1` returns an error. Extra workers beyond `scenarios` share earlier scenarios (shard_count > 1). Fewer workers than scenarios means some workers own more than one assignment; the function returns one assignment per worker slot, covering scenario `slot % scenarios`, and a second pass is not required — uncovered scenarios are assigned by giving worker `i` scenario `i % scenarios` when `workers < scenarios`, and the returned slice length is `max(workers, scenarios)` so every scenario has a shard. When `workers >= scenarios`, length is `workers`.

Package `internal/engine/correlator`:

| API | Contract |
| --- | --- |
| `Role` | Holds `*Engine`, partition count, and this role’s id |
| `Accept(key, payload) bool` | `Deliver` only when `Shard(key, n) == id`; otherwise false and the payload is not queued |
| `Handler() http.Handler` | `POST /v0/deliver`, `POST /v0/await`, `GET /v0/stats` |
| `Client` | `Deliver` and `Await` against that HTTP role |

JSON bodies use `key`, `payload_b64`, `timeout_ms`. Responses use `ok`, `payload_b64`, `error`. Empty key is rejected by the engine.

## Behaviour

- `Accept` uses the SPEC-18 FNV partition. A role never queues a key owned by another partition.
- The HTTP server is a normal `net/http` handler. Tests use `httptest`. No new protobuf.
- Await timeout maps to HTTP 200 with `ok:false` and `error` set to the engine timeout text. A cancelled client context returns that context error from `Client.Await`.
- The worker binding’s `shard_id` and `shard_count` come from `Assign` when the manager has a worker count. `run.Execute` already accepts `ShardID` and `ShardCount`.

## Acceptance

- Three workers and two scenarios produce two shards on one scenario and one shard on the other, with shard ids unique within a scenario.
- Two roles with `n=2` accept complementary keys: a key accepted by one is rejected by the other.
- HTTP deliver then await returns the same bytes.

## Tasks

- [ ] Assignment function and tests.
- [ ] Partitioned role and HTTP client.
- [ ] Manager uses `Assign` when more than one worker is expected.
