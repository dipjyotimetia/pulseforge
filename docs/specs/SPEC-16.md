# SPEC-16: CLI and debug run

**Milestone:** M1  
**Depends on:** SPEC-08, SPEC-09, SPEC-10, SPEC-11, SPEC-12, SPEC-13, SPEC-14, SPEC-15  
**Engine:** Go ([ADR-018](../adr/ADR-018.md) provisional)

## Scope

**Standalone CLI** for the full M1 loop: author → validate → compile → run → report. **Debug run** mode for single-session diagnosis. Same embedded **controller + worker + correlator** API surface used later by distributed mode ([ADR-015](../adr/ADR-015.md)).

## Interfaces

| Command | Purpose |
| --- | --- |
| `pulseforge init` | Starter scenario, allowlist template, gitignore |
| `pulseforge validate` | SPEC-08 |
| `pulseforge compile` | SPEC-08 |
| `pulseforge plan` | Inspect digest, tables, capabilities |
| `pulseforge run` | Execute plan against targets |
| `pulseforge debug` | One session, full capture |
| `pulseforge report` | SPEC-14 |
| `pulseforge compare` | Diff two bundles (objectives + validity) |
| `pulseforge adapters list\|add\|verify` | Lockfile and digest verify |

## Behaviour

### `run`

- Embeds controller, worker pool, and in-process correlator stub (until SPEC-18) using the same packages as future worker binary.
- Live terminal view: rate, missed arrivals, p99 sched lag, error count (refresh ≤1 Hz).
- **`--allow-high-load`** bypasses local safety caps with explicit warning.
- **Unlisted targets:** interactive prompt once per host → persist user allowlist ([ADR-019](../adr/ADR-019.md)).

### `debug`

- Exactly **one session**, full **redacted** capture (headers/bodies per policy).
- Per-step timings and source map → **YAML line** for failing extract/assert.
- No cluster permissions required.

### Safety

- Hard run end time enforced.
- Default deny for non-allowlisted hosts.

## Acceptance

- **New user path:** `init` → edit scenario → `run` against bundled refserver docs → **passing report** with only `--help` and README (scripted in `internal/cli/e2e`).
- **Debug pinpoints** failing extraction to **source line** in induced fixture.
- All subcommands return SPEC-14 exit codes on `run`/`report` failures.

## Tasks

- [ ] Cobra (or stdlib) command skeleton and global flags.
- [ ] Embedded run API shared with future worker main.
- [ ] Live terminal metrics view.
- [ ] Debug capture + source-map diagnostics.
- [ ] Adapter lockfile management commands.
- [ ] Local load limits and allowlist persistence.