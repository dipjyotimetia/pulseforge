# SPEC-29: Run history and statistical comparison

**Milestone:** M5  
**Depends on:** SPEC-05, SPEC-16

## Scope

Append-only history of run summaries and a comparison that flags a latency regression. Storage is one JSONL file so a directory can be copied with an evidence bundle. No network database.

## Interfaces

Package `history`.

```text
Record{RunID, AtUnixNano, PlanDigest, ExitCode, P99Nanos, Counters, Samples}
Append(dir, Record) error
List(dir) ([]Record, error)
Compare(baseline, candidate Record, threshold float64) Report
```

`Report` includes counter deltas (`candidate - baseline`), the p99 ratio `candidate/baseline` (0 when baseline p99 is 0), Mann-Whitney `U` and two-sided p-value approximation when both sample slices are non-empty, and `Regression` true when the candidate p99 is greater than baseline p99 by more than `threshold` (default 0.10 when threshold is 0).

`Append` creates `dir/history.jsonl`. `List` ignores blank lines.

## Behaviour

- Samples are latencies in nanoseconds. Mann-Whitney uses the normal approximation with tie correction when either side has at least 1 observation; with both sides empty, U and p are omitted (zero) and `Ranked` is false.
- p-value is clamped to `[0,1]`.
- Comparison does not read the filesystem.

## Acceptance

- Append then list round-trips two records in order.
- A candidate p99 20% above baseline at threshold 0.10 sets `Regression`.
- Equal samples do not set `Regression`.
- `U` counts wins for the candidate sample (pairs where the candidate observation is greater, plus half a tie). When every candidate observation is strictly greater than every baseline observation, `U = nCandidate * nBaseline`.

## Tasks

- [ ] JSONL store.
- [ ] Compare with counter deltas, p99 ratio, and Mann-Whitney.
- [ ] Tests for round-trip and the regression flag.
