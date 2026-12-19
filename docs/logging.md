# Logging

What `typhon run`, `debug`, `local`, `controller` and `worker` write to
stderr, and how to get it as structured logs.

By default, nothing changes from earlier releases: commands print short human
status lines (`warning: ...`, `metrics: http://...`, `typhon local: run
demo, 3 worker process(es)`, the readable run summary). With `--log-format
json` every one of those lines becomes a JSON record, and the controller and
workers add lifecycle events (worker registered, run started, verdict and so
on) with their ids and measurements as fields.

Stdout never changes with the log format. The JSON verdict of `run`, the
`listening ...`, `started ...` and `verdict exit=...` lines of `controller`
and `local`, and every report or summary written to stdout are the same in
both formats, so scripts that read stdout keep working.

## Flags and environment

| Flag | Environment | Values | Default |
| --- | --- | --- | --- |
| `--log-format` | `TYPHON_LOG_FORMAT` | `text`, `json` | `text` |
| `--log-level` | `TYPHON_LOG_LEVEL` | `debug`, `info`, `warn` (or `warning`), `error` | `info` |

The flags are on `run`, `debug`, `local`, `controller` and `worker`. A flag
wins over its environment variable. An unknown value is a tool error (exit 3).

- **text, no level given** (the default): the status lines exactly as before,
  and no lifecycle events.
- **text with `--log-level`** (or `TYPHON_LOG_LEVEL`): the same status
  lines, plus lifecycle events at that level and above as `key=value` lines
  (`time=... level=INFO msg="worker registered" component=controller
  run_id=demo event=worker.registered worker_id=w-1 ...`). `--log-level debug`
  adds heartbeats.
- **json**: stderr is one JSON object per line, nothing else. Status lines
  are records (see below); lifecycle events are records with an `event`
  field. Records under `--log-level` are dropped, status lines included.

`typhon local` passes its log format and level on to the worker
processes it starts. In json format their records are relayed whole (with
`worker_id` added if a record lacks it), not prefixed with `[local-1]`.

`typhon provision` renders the controller and worker pods with
`--log-format json` (`--pod-log-format text` keeps the human lines). Pod
logs combine stdout and stderr, so the controller's stdout lines
(`listening ...`, `started ...`, `verdict exit=...`) still appear there as
plain text next to the JSON records; the `run.started` and `verdict` events
carry the same information as JSON.

## Record fields

Every JSON record has:

| Field | Meaning |
| --- | --- |
| `time` | RFC 3339 time with nanoseconds |
| `level` | `DEBUG`, `INFO`, `WARN` or `ERROR` |
| `msg` | Human text. Fixed for lifecycle events; ids and numbers are never in it. |
| `component` | `run` (`run`/`debug` and the engine's status lines), `controller`, `worker` or `local` (the `local` command's own lines) |
| `run_id` | The run id once it is known: the plan's `name:` for fleet runs (`controller`, `worker`, `local`), the evidence run id (`run-<unix nanos>`) for `run`. Lines printed before the plan is compiled (compiler diagnostics) have none. |
| `worker_id` | On worker records and on controller events about one worker |
| `event` | The lifecycle event name (tables below). Status lines have no `event`. |

Durations are numbers of milliseconds in fields ending in `_ms`
(`lease_ttl_ms`, `duration_ms`); instants are RFC 3339 times
(`scheduled_start`, `hard_end`, `lease_expiry`). Text format uses the same
keys.

### Status lines

A status line becomes a record whose `msg` is the line. A line starting with
`warning: ` or `WARNING: ` is a `WARN` record and one starting with `error: `
an `ERROR` record, without the prefix; others are `INFO`. Terminal escapes
are removed. The live progress line is printed every 5 seconds as an `INFO`
record. The readable end-of-run summary of `run` is one record, `msg` `run
summary`, with the whole table in a `text` field. An error that ends the
command is an `ERROR` record with an `exit_code` field instead of a bare line.
`run --http-debug` dumps are one record per line. A mistake on the command
line itself (an unknown flag, a missing argument) is reported as plain text,
since it is found before logging is set up.

## Lifecycle events

### Controller (`component=controller`)

Used by `typhon controller` and the controller inside `typhon local`.

| Event | Level | Meaning | Fields |
| --- | --- | --- | --- |
| `run.opened` | info | The plan was loaded and validated | `expected_workers`, `hard_end_ms`, `lease_ttl_ms`, `scenarios` |
| `worker.registered` | info | A worker got a slot and a lease | `worker_id`, `slot`, `scenarios` (omitted when it runs the whole plan), `shard`, `shard_count`, `vu_shard`, `vu_shard_count`, `fence` (fencing token number), `lease_ttl_ms`, `join` (registered with a join token), `rejoin` (a worker that already held a slot registered again), `late` (after the start), `engine_version` |
| `worker.register_refused` | warn (info for "no free slot yet", which workers retry) | A registration was refused | `worker_id` (as requested), `code`, `reason` |
| `session.opened` | debug | A worker's first session stream opened | `worker_id`, `session` |
| `worker.reconnected` | info | A worker opened another session stream after its first | `worker_id`, `session` |
| `session.superseded` | info | A newer stream of the same worker replaced an open one | `worker_id`, `session` |
| `session.closed` | debug | A session stream ended | `worker_id`, `session`, `duration_ms`, `reason` |
| `worker.heartbeat` | debug | A heartbeat arrived | `worker_id`, `in_flight`, `cpu`, `clock_offset_ms`, `clock_rtt_ms` |
| `clock.offset` | info (warn when the uncertainty exceeds `--max-clock-skew`) | A worker's clock offset was first measured | `worker_id`, `offset_ms` (controller minus worker), `rtt_ms`, `uncertainty_ms` (rtt/2), `skew_bound_ms` |
| `worker.lost` | warn | A worker's lease expired before it uploaded evidence | `worker_id`, `lease_ttl_ms`, `phase`, `last_heartbeat` |
| `run.quorum_start` | warn | `--min-workers`: fewer workers than expected registered, and Start re-sharded the plan over those that did | `planned_workers`, `started_workers`, `min_workers` |
| `run.rehydrated` | warn | `--resume`: a restarted controller picked up a strict execution from its journal | `resume`, `scheduled_start`, `last_alive`, `outage_ms`, `committed_slots` |
| `lease.expired` | debug | A lease expired after the worker uploaded, or after the run ended | same as `worker.lost` |
| `worker.fenced` | warn | A lease renewal was refused (expired, or the slot moved on); the worker must stop | `worker_id`, `reason` |
| `failover` | warn | A lost worker's slot was given to a new worker | `slot`, `worker_id` (new holder), `previous_worker_id`, `failovers`, `phase` |
| `run.started` | info | Start was sent | `workers`, `scheduled_start`, `hard_end`, `start_lead_ms` |
| `run.paused` / `run.resumed` | info | Operator pause or resume | `allow_pause` (paused) |
| `run.aborted` | warn | The run was aborted | |
| `run.interrupted` | warn | SIGINT/SIGTERM: load stopped, evidence being collected | `workers` |
| `run.worker_lost` | error | strict execution: a worker was lost after start, so the load stopped and the verdict is invalid | `lost_slots`, `workers` |
| `run.failed` | error | The run was marked failed | |
| `serve.run_admitted` | info | `controller serve`: a run was admitted (its tokens are never logged) | `run_id`, `evidence_id`, `team`, `workers`, `memory_reserved_bytes`, `evidence_reserved_bytes` |
| `serve.quorum_start` | warn | `controller serve`: a hosted run's register timeout passed with at least `min_workers` registered | `run_id`, `registered`, `slots`, `min_workers` |
| `serve.run_cancel` | warn | `controller serve`: CancelRun was called for a run | `run_id` |
| `serve.stage_failed` | error | `controller serve`: a submitted plan could not be written to the state directory (the caller is told only that staging failed) | `error` |
| `serve.run_finished` | info | `controller serve`: a hosted run ended and gave back its reservations | `run_id`, `evidence_id`, `verdict`, `exit_code`, `error` |
| `run.finalizing` | info | The hard end passed; waiting for uploads | `hard_end` |
| `upload.received` | info | A worker's evidence was stored | `worker_id`, `bytes`, `fence`, `sha256`, `store_ms` |
| `upload.refused` | warn | An upload was rejected (stale fencing token, expired lease, malformed bundle, ...) | `worker_id`, `bytes`, `fence`, `reason`, `code` (RPC errors) |
| `run.finished` | info (warn when uploads are missing) | Evidence merged and written | `partial`, `uploads`, `slots`, `missing`, `failovers`, `span_ms`, `merge_ms`, `merged_dir` |
| `verdict` | info (warn when the exit code is not 0) | The fleet verdict | `exit_code`, `invalid`, `objective_fail`, `journey_fail`, `invalid_signals`, `failed_objectives` (comma-separated) |

### Worker (`component=worker`)

Used by `typhon worker` and the worker processes of `typhon local`.
Every record carries `run_id` and `worker_id`.

| Event | Level | Meaning | Fields |
| --- | --- | --- | --- |
| `worker.registering` | debug | Dialling the controller | `controller` (URL, without any user info) |
| `worker.register_retry` | info (debug for a spare) | The controller is not up yet or has no free slot; retrying | `code`, `reason`, `backoff_ms` |
| `worker.spare_waiting` | info | `worker --spare`: the worker keeps retrying Register until a slot frees up or the run ends | |
| `worker.spare_unused` | info | `worker --spare`: the run ended before a slot freed up; the worker exits 0 | `reason` |
| `worker.registered` | info | Registered | `scenarios`, `shard`, `shard_count`, `fence`, `heartbeat_ms`, `lease_expiry`, `join` |
| `clock.offset` | info | First clock measurement against the controller | `offset_ms`, `rtt_ms`, `uncertainty_ms` |
| `worker.heartbeat_ack` | debug | A heartbeat was acknowledged | `lease_expiry`, `clock_offset_ms`, `clock_rtt_ms`, `state_version` |
| `session.reconnecting` | warn | The session stream broke; reopening it | `reason`, `attempt`, `backoff_ms` |
| `worker.reconnected` | info | A reopened stream is working again | `reconnects` |
| `session.ended` | error | The session gave up (credentials refused, or the controller unreachable past the retry window) | `reason`, `code` or `down_ms` |
| `worker.preflight_refused` | error | After registering, the worker's share does not fit its own resources (its open-files limit is below the connections its share certainly holds), so it leaves before the start instead of failing after it; also at a quorum start, when the re-sharded share it is given does not fit, before any load | `error` |
| `run.start_received` | info | Start arrived | `scheduled_start`, `hard_end`, `max_arrivals` |
| `run.shard_started` | info | The shard begins (after waiting for the common start) | `start_wait_ms`, `clock_offset_ms`, `shard`, `shard_count` |
| `run.paused` / `run.resumed` | info | Pause state applied | |
| `worker.stop_received` | info | Stop or abort from the controller | `reason` |
| `worker.autonomous` | info | The controller granted autonomy (strict `--resume`): a controller outage does not stop this worker's load before the hard end | `hard_end`, `upload_window_ms` |
| `worker.lease_lost` | error | The lease ran out during the run; load stopped, nothing uploaded | `reason` |
| `run.shard_finished` | info | The engine finished the shard | `duration_ms`, `exit_code` |
| `upload.retry` | warn | An upload failed in transit; retrying | `code`, `reason`, `backoff_ms` |
| `upload.sent` | info | Evidence accepted by the controller | `bytes`, `mode` (`bytes`, `stream` or `file`), `duration_ms` |
| `upload.rejected` | error | The controller refused the evidence | `reason` |

## Secrets

Logs never carry the auth secret, worker or join tokens, or the join nonce.
The code does not log them, and as a safety net every record is filtered:
an attribute named like a credential (`token`, `secret`, `password`,
`authorization`, `*_token`, `*_secret`, `nonce`, ...) is replaced by
`[REDACTED]`, and any text shaped like a Typhon token
(`role:subject:<64 hex>`) or a `Bearer ...` value is replaced in every
message and field.

This also applies to the two lines `typhon local` prints for people: in
json format the dashboard viewer token and the token in the `--remote` join
command come out as `[REDACTED]`. Run `local` in text format to see them (they
go to the terminal, not to a log pipeline).

## Examples

```sh
# Structured logs from a fleet on one machine, info and above:
typhon local --processes 4 --log-format json scenario.yaml 2> run.log.jsonl

# Lifecycle events next to the usual lines, with heartbeats:
typhon controller --log-level debug --workers 2 --secret "$S" scenario.yaml

# Only warnings and errors, as JSON, from the environment:
TYPHON_LOG_FORMAT=json TYPHON_LOG_LEVEL=warn typhon worker --token "$T" scenario.yaml
```

Picking events out of a JSON log:

```sh
jq -c 'select(.event == "worker.lost" or .event == "failover")' run.log.jsonl
jq -r 'select(.event == "verdict") | .exit_code' run.log.jsonl
```
