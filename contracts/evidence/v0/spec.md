# Evidence bundle layout v0

**Contract version:** 0.1.0

A run produces a **bundle directory** (or tar archive) with fixed paths. All digests are SHA-256 unless noted.

```text
manifest.json          # Manifest (JSON mapping of manifest.proto fields)
plan.pb                  # pulseforge.plan.v0.Plan binary
counters.pb              # evidence.v0.Counters
histograms/*.pb            # one evidence.v0.Histogram per series_key
intervals/*.pb             # evidence.v0.IntervalSnapshot per window
journeys.pb                # evidence.v0.JourneyOutcomes
validity.json              # JSON array of ValidityRecord
objectives.json            # JSON array of ObjectiveRecord
```

## File rules

- **manifest.json** lists every other file in `BundleFile` entries with `content_digest` and `size_bytes`. `manifest.bundle_digest` is SHA-256 over the concatenation of member digests in lexicographic path order, excluding `manifest.json` itself until finalized (same pattern as plan digest: clear `bundle_digest`, hash manifest canonical JSON, then set `bundle_digest`).
- **plan.pb** MUST match `manifest.plan_content_digest` (plan header digest algorithm per plan/v0/spec.md).
- **histograms** use HdrHistogram V2 **compressed** bytes in `Histogram.hdr_compressed` with config per ADR-012 (1 µs–1 h, 3 significant figures).
- **validity.json** / **objectives.json** use the canonical JSON rules from plan v0 (field order, no unknowns, normalised numbers).

## Verdict derivation

Validators recompute counters from `intervals/` and compare to `counters.pb`; re-derive **validity** and **objective** pass/fail from recorded observations and limits. Tampered counters MUST fail validation.