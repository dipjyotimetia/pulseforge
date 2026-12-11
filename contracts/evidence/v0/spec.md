# Evidence bundle layout v0

**Contract version:** 0.1.0

A run produces a **bundle directory** with fixed paths. A worker uploads the
same directory as a zip archive (`UploadEvidenceRequest.bundle_bytes`). All
digests are SHA-256.

```text
manifest.json          # Manifest: the index of every other member
plan.pb                # pulseforge.plan.v0.Plan, binary
run.json               # run facts (run id, verdict exit code, timings, ...)
environment.json       # host and build facts
shards.json            # this run's shard and shard count
adapters.json          # adapters used
validity.json          # JSON array of ValidityRecord
objectives.json        # JSON array of ObjectiveRecord
samples.jsonl          # sampled operations, one JSON object per line
ambiguous.jsonl        # operations with an ambiguous outcome
counters.pb            # evidence.v0.Counters for the whole run
journeys.pb            # evidence.v0.JourneyOutcomes
histograms/<series>.pb # one evidence.v0.Histogram per series, sorted by name
intervals/NNN.pb       # one evidence.v0.IntervalSnapshot per window, from 000
```

Files written next to the bundle after it is sealed, such as `summary.json`,
`report.html` and `junit.xml`, and the fleet files a controller writes into a
`merged/` directory (`fleet.json`, `counters.json`, `latency.json`), are not
members and are not in the manifest. See [docs/reporting.md](../../../docs/reporting.md).

## Manifest and digests

- `manifest.json` is the JSON form of `Manifest`, with `snake_case` keys and
  **lowercase hex** for every bytes field (`plan_content_digest`,
  `content_digest`, `bundle_digest`).
- `files` lists every other member, sorted by path, with its `content_digest`
  (SHA-256 of the file's bytes), `size_bytes` and `media_type`
  (`application/octet-stream` in v0).
- `bundle_digest` is SHA-256 over the members' raw 32-byte content digests,
  concatenated in lexicographic path order. `manifest.json` is not a member, so
  there is no self-reference to clear.
- `plan_content_digest` is `Header.content_digest` of `plan.pb`, recomputed per
  [plan/v0/spec.md](../../plan/v0/spec.md).
- Protobuf members are written with deterministic marshalling, so the same
  evidence produces the same bytes and digests.

## File rules

- **histograms** use HdrHistogram V2 **compressed** bytes in
  `Histogram.hdr_compressed`, values in nanoseconds, with the config per ADR-012
  (1 µs–1 h, 3 significant figures).
- **intervals**: the counters of all interval snapshots sum exactly to
  `counters.pb`; the writer refuses a bundle where they do not.
- **validity.json** / **objectives.json** follow the canonical JSON rules from
  plan v0 (field order, no unknown fields, normalised numbers).
- The directory is created atomically: a failed write leaves no partial
  bundle. Secret values never reach a bundle: plans carry secret references,
  and values are resolved only inside the engine.

## Verdict derivation

Validators (`conformance/evidence`) recompute every member digest and the bundle
digest, recompute counters from `intervals/` and compare them to `counters.pb`,
and re-derive **validity** and **objective** pass/fail from the recorded
observations and limits. A tampered member or counter fails validation.
