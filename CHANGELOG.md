# Changelog

All notable changes to Typhon are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[semantic versioning](https://semver.org/) as described in
[STABILITY.md](STABILITY.md).

## Unreleased

First public release candidate.

### Added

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

- Protobuf packages are `typhon.*.v0` (were `pulseforge.*.v0`).
- `typhon init` writes a shopper journey against `typhon mock-server`.
- The local arrival safety cap is 1,000,000 arrivals (was 10,000).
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

- A failing teardown hook no longer passes silently. Every teardown hook
  runs even after one fails (`typhon local` used to stop at the first), the
  failure is printed, and a run that would otherwise exit 0 exits 3.
- `arrivals.truncated` is recorded per worker shard, so a fleet's merged
  evidence no longer counts the arrivals an `--max-arrivals` cap cuts once
  per worker. The text summary now shows it.
- A closed-loop user no longer starts one more iteration after the
  schedule's end when the end's timer fires late.
