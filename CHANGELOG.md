# Changelog

All notable changes to Typhon are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[semantic versioning](https://semver.org/) as described in
[STABILITY.md](STABILITY.md).

## Unreleased

First public release candidate.

### Upgrade notes

Behaviour changes that can change a verdict or a script that reads one:

- Two new default validity gates can make a run invalid (exit 2) that
  passed before: `p99_queue_wait` (p99 wait for a free executor, at most
  5 ms; 20 ms with `--gate ci`) and `generator_resource_faults` (any
  request that failed because the generator ran out of open files or
  local ports). A run whose pool could not keep up used to pass while the
  target saw less than the plan; a run that ran out of file descriptors
  used to fail the target for the generator's own limit. Either can be
  changed or dropped like any gate (`--gate p99_queue_wait=lte:20000000`,
  `--gate generator_resource_faults=off`).
- A run that offered no load at all (setup took the whole run, say) is
  invalid as `no_load_offered`. It is not a gate, and `--gate` cannot turn
  it off.
- A latency threshold (p50 to p999, min, max, mean) on a step where every
  request failed now fails: it timed failures only. With at least one
  success it reads every sample, as before.
- Requests the target left unanswered through the whole graceful stop
  count as failed requests of the new error class `cut_off` (in
  `ops.failed`, `error_rate` and `errors` thresholds). Other requests cut
  by the run's end (no graceful stop, sent late in it, or the run stopped
  early) count only in the new counter `ops.cut_off`, outside the request
  totals.
- `objective_fail` in the JSON verdict is now true only when an objective
  failed. Failed journeys that no SLO covers set the new `journey_fail`
  instead. Scripts that read `objective_fail` to catch failed journeys
  should read `exit_code == 1` or `journey_fail`.
- Rates in the summary, report, history and `compare` are over the send
  window (start to the hard end), not the collection window with the
  graceful drain. Throughput reads higher, and correct, for runs with a
  drain.
- A fleet worker is judged on its own against the generator-health gates
  (`worker:<id>:<signal>`): one saturated worker makes the fleet invalid
  even when the merged numbers pass.
- Each `controller` and `local` run writes its evidence to a directory of
  its own, `<evidence-dir>/<plan>-<UTC time>-<suffix>/` (with `workers/`
  and `merged/`), and never removes an earlier one. Scripts that read
  `<evidence-dir>/<plan>/merged` must read the new path (printed as
  "merged evidence: ..."), or use `--out`. `run_id` in merged `run.json`
  and `fleet.json` is that id; the plan name is in `run_name`.
- `typhon compare` also flags an error rate that more than doubles
  (`--error-relative-tolerance 1`) once it rose by at least 0.1 point
  with 5 or more errors, and compares error rates per step.
- The arrival safety cap is 100,000,000 arrivals.
- The open-files refusal is lifted with `--allow-low-fd-limit`, no longer
  with `--allow-high-load`.
- A distributed Poisson scenario draws one random stream per worker, so a
  seed no longer gives the same per-arrival times as a standalone run (or
  an earlier release), and `arrival_index` is unique but may have gaps.
- More connections per target: HTTP spreads over more connection pools
  as concurrency grows, and `grpcstream` uses four connections per target.
  Set `transportShards: 1` or `connsPerTarget: 1` for the old behaviour.

### Added

- [docs/demo-walkthrough.md](docs/demo-walkthrough.md): every report
  read from one real 30-minute run of the demo stack across all seven
  protocols (and a 3-worker run for the fleet views), with the run's
  summaries and `mock-server verify` table in docs/demo-run/. The report
  and Grafana pictures in the README and docs now come from that run.
- `typhon controller serve`: one controller that hosts many runs for
  many teams, each with its own plan, secret, run-scoped tokens, evidence
  directory and fleet. `typhon controller submit` (with `--wait`),
  `controller runs` and `controller cancel` drive it. Admission is refused,
  not queued, past `--max-runs`, `--max-workers-per-run`,
  `--memory-budget-mib` or `--evidence-budget-mib`
  ([ADR-030](docs/adr/ADR-030.md)).
- Lost-worker tolerance: `controller --max-lost-share F` and `local
  --max-lost-share F` keep a fleet valid when the share of the load lost
  workers owned (the new `lost_load_share` record) is at most F. Nothing
  measured is scaled up ([ADR-024](docs/adr/ADR-024.md)).
- Quorum start: `--min-workers K` on `controller`, `local` and `provision`
  starts with the workers that registered (at least K) when
  `--register-timeout` passes and re-shards the whole plan over them; the
  verdict records `workers_started` ([ADR-025](docs/adr/ADR-025.md)).
- Spare workers: `worker --spare`, `local --spare-workers k` and
  `provision --spare-workers k` keep standby workers that take over a
  failed slot as soon as its lease lapses.
- `controller --resume` for strict executions: a restarted controller
  resumes the execution from its journal, workers keep their load through
  the outage, and the verdict records `controller_outage_seconds`
  ([ADR-026](docs/adr/ADR-026.md)). `provision --strict --resume` lets the
  controller Job start a new pod.
- Live fleet percentiles: the controller dashboard, `/api/status`, Watch
  and `/metrics` show the fleet's true p50/p95/p99 over the last 10
  seconds, merged from histograms the workers send with heartbeats, and
  per step for the busiest `--live-steps` steps (default 10)
  ([ADR-027](docs/adr/ADR-027.md)).
- Chunked evidence uploads with per-chunk SHA-256, and `--shared-upload-dir`
  on `controller` and `worker` to upload a `file://` reference on a shared
  volume instead of the bytes ([ADR-028](docs/adr/ADR-028.md)).
- `controller serve --metrics-token` (or `TYPHON_METRICS_TOKEN`): a bearer
  token for scraping its `/metrics`, which otherwise needs the admin
  token. A run's `/runs/<run-id>/metrics` and `/api/status` need a token
  of that run.
- `controller --max-concurrent-uploads`, `--max-upload-mib`,
  `--max-bundle-mib` and `--max-bundle-series`.
- HTTP adapter options `transportShards`, `connectionMode: shared|perUser`
  (connections of its own for each user, for targets behind
  connection-level load balancers), `localAddrs` (source IPs to rotate
  over, past one address's ephemeral ports) and `maxIdleConnsPerHost`;
  `grpcstream` option `connsPerTarget` (default 4).
- `--allow-low-fd-limit` on `run`, `worker` and `local`.
- The summary and HTML report show success-only latency (a "succeeded
  only" row; "p95 ok" and "p99 ok" columns) for steps with errors, and a
  "Drain" row for the graceful drain after the hard end.
- `run.json` records `send_window_nano`, `drain_nano` and `setup_nano`;
  `summary.json` records `send_window_s` and `drain_s`.
- Interval snapshots record `in_flight_peak`, `vus_peak` and generator
  health: `gen_open_files`, `gen_heap_bytes` and `gen_gc_pause_max_nano`.
- `--gate ops.failed.cut_off=lte:N` bounds requests cut off at the end
  that the target left hanging, and `--gate ops.cut_off=lte:N` those cut
  by how the run ended.
- Every process raises its open-files soft limit to the hard limit at
  start, and in a container with a memory limit and no `GOMEMLIMIT` sets
  the Go memory limit to 90% of it.
- A run holds a 32 MiB heap reserve that is never written, unless `GOGC`
  is set or the Go memory limit is under 1 GiB: with the smaller heaps of
  sparse histograms a fleet worker collected garbage about 3.5 times as
  often as before and its scheduler lag tail grew.
- `typhon_request_duration_seconds` gains 120 s and 300 s buckets.
- Named variables in scenarios: data columns by header, `vars:`, captures
  with `as:` and `set: {var: ...}`, used as `{{name}}` in templates and
  `name` in expressions. They compile to the same plan as numbered slots.
- `if:` / `then:` / `else:` steps, and an implicit `end` after a scenario's
  last step.
- Thresholds by step (`{step: shop/login, p99: "<250ms"}`), with
  `abortOnFail` and `abortGrace` to stop a run as soon as a threshold fails.
- `multipart:` HTTP bodies with file parts.
- `typhon run` and `typhon local` run `hooks.setup` and `hooks.teardown`.
- `--gate ci`, a validity profile for shared CI runners.
- Ops on `grpc`, `grpcstream`, `websocket` and `kafka` no longer need a
  `capabilities:` entry.
- `make adapters` builds the Pub/Sub and Temporal sidecars; the demo image
  (`docker build --target demo`) carries them.
- `users: {count: N, iterations: K}` (`vus:N,iterations=K`): each user
  runs the journey at most K times, and the run ends when every user is
  done or at `hardEnd`. Iterations left undone are counted as
  `vu_iterations_not_run`, and the run summary and report show how many
  of the planned iterations the capped users ran
  ([ADR-021](docs/adr/ADR-021.md)).
- A warning when a scenario's `stages:` or user ramp last longer than the
  run, and the `arrivals.beyond_end` counter for the designed arrivals the
  run's end cuts, in the evidence, the summary, the HTML report and as a
  `--gate` signal. `typhon run`, `local`, `controller` and `provision`
  print the warning.
- A GitHub Action (`action.yml`), runnable examples under
  [examples/scenarios](examples/scenarios), SECURITY.md, STABILITY.md and a
  code of conduct.

### Changed

- The local arrival safety cap is 100,000,000 arrivals (was 10,000):
  it is a typo guard, not a size limit.
- The executor pool is elastic by default: it starts at the scenarios'
  `inFlight` ceilings (at most 256) and grows while arrivals queue, up to
  the `inFlight` ceilings or, for a scenario without one, a limit derived
  from the memory limit (100,000 when none is known). The 4,096 cap is
  gone. `--executors N` still fixes the pool.
- Built-in adapters (HTTP, gRPC, gRPC streams, WebSocket) run on the
  journey's goroutine with no adapter credit window, so closed-loop users
  are no longer throttled to 256 at a time. Sidecar adapters keep it.
- A standalone run's clock starts after setup (hooks, data loading,
  adapter start-up), so setup no longer eats into `hardEnd`; setup is
  still bounded by the run's length.
- The open-files preflight counts only journeys that certainly hold a
  connection each (WebSocket, HTTP/1.1, `connectionMode: perUser`); HTTP
  that may multiplex over HTTP/2 only warns. A fleet worker checks its
  share right after it registers, so it leaves before the start, and
  again when a quorum start re-shards the plan over fewer workers.
- Requests and checks are recorded as they complete, not when their
  journey ends, so live metrics, intervals and `abortOnFail` see long
  journeys as they run.
- `interrupted_journey_rate` is judged over the journeys that could still
  be in flight at the hard end, as well as run-wide, so a long run's early
  journeys no longer dilute it.
- `count` thresholds count every operation of the step, failures without
  a latency sample included.
- Prometheus error series (`status="error"` by error class, and HTTP 401,
  403, 404, 429, 500, 502, 503 and 504) exist from the start at 0, so the
  first errors show in `rate()`. Error classes and status codes a sidecar
  reports are bounded per run; the rest count as `other`.
- `controller --finish-grace` defaults to 2 minutes plus 250 ms per worker
  (`local`: 1 minute plus 250 ms per worker), and the default lease grows
  by 1 s per 100 workers past 100, up to 15 s. A queued upload keeps its
  place for up to 30 minutes.
- The controller's dashboard tile that showed the slowest worker's p95 is
  now labelled "Worst worker p95", beside the fleet's p95 and p99
  (`typhon_controller_worst_worker_p95_seconds`).
- Merged fleet time series split each worker's counters across the
  buckets its interval overlaps, so misaligned workers no longer show a
  flat rate as a saw-tooth. Per-worker series moved to
  `merged/worker_intervals.json`.
- `typhon provision` sizes worker and controller pods from the load
  (in-flight journeys, users, arrival rate, series and run length), up to
  8 CPUs and 8Gi per worker, and scales the Jobs' deadlines with the run.
- `controller --resume` without `--execution-id` says why it is refused.
- `typhon compare` prints one error-rate line per step and compares
  throughput over like windows when one run predates send windows.
  `--history` records say which window their rates are over.
- Protobuf packages are `typhon.*.v0` (were `pulseforge.*.v0`).
- `typhon init` writes a shopper journey against `typhon mock-server`.
- APDEX counts every failed request as frustrated, however fast it failed.
- The Temporal and Pub/Sub adapters are sidecar extensions under
  [extensions/](extensions/), no longer built into the `typhon` binary.
  They are configured with adapter options (`project`, `emulator`, `token`;
  `http`, `namespace`, `task_queue`, `api_key`) instead of environment
  variables.
- `typhon --help` groups commands; internal ones are hidden and some are
  marked experimental.

### Removed

- `PULSEFORGE_*` environment variables and `.pulseforge/allow`.
- `TYPHON_PUBSUB_*`, `PUBSUB_EMULATOR_HOST` and `TYPHON_TEMPORAL_*`: use
  the sidecars' adapter options.
- `hooks.sessionInit` (per-journey setup belongs in steps).

### Fixed

- HTML report: a long objective or validity label (such as "Requests
  failed for lack of generator resources (files, ports)") pushed the
  Result column out of its card at 1440 px; the labels now wrap.
- HTML report: the Load balance card said an even split means every
  worker kept up, so a healthy uneven split read as a worker falling
  behind. It now says that shares follow how the plan was split, and that
  a worker that fell behind shows as missed arrivals and a throughput drop.
- The demo plan (deploy/demo/plans/shop.yaml) ran out of data after
  about 15 minutes: its sequential `range:1-100000` source does not wrap,
  so in any longer run every new journey failed as `data_exhausted`. The
  range now lasts for days.
- An open-loop run whose executor pool could not keep up queued arrivals
  and passed while the target saw about half the planned rate; it is now
  invalid on `p99_queue_wait`, and with the elastic pool it keeps up.
- 2,000 closed-loop users against a 100 ms endpoint sent about 2,700
  requests/s and were invalid for adapter backpressure; they now send
  about 18,000/s on 4 cores.
- Requests in flight at the hard end vanished from every count; a target
  that hung 4% of requests passed with 0% errors.
- A step that only failed fast passed its latency objective.
- `summary.json` and `typhon report` said FAIL for a run whose failed
  journeys were all inside an SLO's error budget; every reader now agrees
  with the run, also on `abortOnFail` runs.
- `abortOnFail` no longer aborts on the first failed request.
- Rates were divided by a window that included the graceful drain (38/s
  reported for about 50/s sent).
- Setup that took the whole run (a large CSV with a short `hardEnd`)
  passed with no requests sent.
- "Peak in flight" and "Peak VUs" missed bursts between interval readings;
  they are true high-water marks now.
- A run that ran out of open files counted the failures against the
  target and then could not write its evidence; it now holds descriptors
  back for the bundle and is invalid.
- Only Typhon's own `EMFILE`, `ENFILE`, `EADDRNOTAVAIL` and `EADDRINUSE`
  count as generator faults, never a target's error text.
- A fleet run no longer judges a worker's small sample against the
  fleet's p99 and rate limits by chance: the per-worker rate and p99
  gates fail a worker only when its excess is too large to be chance.
- A second `controller` or `local` run of a plan deleted the first one's
  evidence.
- Large fleets lost tail uploads (workers gave up after a minute in the
  upload queue) and the controller could run out of time merging: the
  merge is about 15 times faster and reads intervals from disk, so its
  memory no longer grows with run length times workers.
- The fleet's longest GC pause was the sum of the workers'; it is the
  largest.
- Memory: histograms are sparse in memory, interval snapshots are not
  held, data files are streamed with only the shard's rows kept, HTTP
  responses are captured only for steps a `bind` can read, and `typhon
  report` loads evidence sparse (a 300-step report: 9.2 GB to under
  300 MB).
- HTTP connection reuse no longer depends on the core count: a low-rate
  run on a many-core machine dialled for most journeys.
- `connectionMode: perUser` users close their connections when they ramp
  down or finish.
- With `localAddrs`, Linux picks the source port per destination
  (`IP_BIND_ADDRESS_NO_PORT`), so one source IP is not limited to about
  28,000 connections across all targets.
- An elastic-pool executor retiring as an arrival was queued could leave
  the arrival waiting for a busy executor.
- DNS names resolve once for all concurrent requests and refresh in the
  background.
- `typhon provision` asked 8 CPUs for 200 closed-loop users; it now asks
  for what they use.
- The Go memory limit follows a cgroup v2 limit set on a parent group.
- A failing teardown hook no longer passes silently. Every teardown hook
  runs even after one fails (`typhon local` used to stop at the first), the
  failure is printed, and a run that would otherwise exit 0 exits 3.
- `arrivals.truncated` is recorded per worker shard, so a fleet's merged
  evidence no longer counts the arrivals an `--max-arrivals` cap cuts once
  per worker. The text summary now shows it.
- A closed-loop user no longer starts one more iteration after the
  schedule's end when the end's timer fires late.
- A fleet worker loaded its data and started its adapters after the
  shared start, and its timeline then began late while the hard end
  stayed fixed: the arrivals it had no time for were never sent or
  counted (2,302 of 2,400 with "0 missed"). Workers now set up during the
  start lead (a single worker gets 500 ms), and a worker that still starts
  a little late sends the arrivals already due with their lag measured.
  Fleet workers no longer stop their own share on `abortOnFail`; the
  fleet's verdict judges those thresholds, as it did for strict runs.
- The column names of a CSV data source are read from regular files only,
  with the header read bounded at 1 MiB, so a device path or a file with
  no newline cannot stall compilation.
- A step that never ran (every journey failed before it) was left out of
  the summary's `LATENCY` table and the HTML report's step count; it is
  listed with "no requests".
- A journey cut off at the end after a tolerated (`onError: continue`)
  failure counted as failed, which could fail a passing run.
