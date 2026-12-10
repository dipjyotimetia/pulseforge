# SPEC-05: Evidence contract v0

**Milestone:** M0
**Depends on:** SPEC-02, SPEC-03

## Scope

Evidence bundle layout, histogram encoding, and validator that recomputes verdicts.

## Interfaces

- `contracts/evidence/v0/evidence.proto`
- Bundle layout: `manifest.json`, `plan.pb`, `counters/`, `histograms/`, `intervals/`, `journeys/`, `validity.json`, `objectives.json`, `run.json`, `adapter_stats/`
- HDR V2 histograms (ADR-012)

## Behaviour

Validator re-derives validity and objective verdicts from raw counters; rejects tampered manifests. Capture payload max 64 KiB unless plan requests redaction strategy. No secrets in reference bundle.

## Acceptance

- Sample bundle in `conformance/evidence/fixtures` passes validator.
- Tampered counter fixture fails.
- Contract version **0.1**.

## Tasks

- [ ] Define evidence.proto.
- [ ] Implement validator CLI/test.
- [ ] Author sample bundle.
- [ ] Document HDR merge rules for future M3.

