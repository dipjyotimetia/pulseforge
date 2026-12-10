# SPEC-14: Verdicts, evidence writer and reports

**Milestone:** M1  
**Depends on:** SPEC-03, SPEC-05, SPEC-13  
**Engine:** Go ([ADR-018](../adr/ADR-018.md) provisional)

## Scope

**Judge** a completed run: evaluate **validity** then **objective** thresholds; write an **evidence bundle** with manifest digest; emit human and machine reports. Defines process **exit codes** for CI.

## Interfaces

| Surface | Role |
| --- | --- |
| Evidence writer | Atomic directory or tar bundle per SPEC-05 |
| `pulseforge report <bundle>` | Regenerate HTML + JSON from bundle alone |
| CLI exit codes | `0` pass, `1` objective fail, `2` invalid, `3` tool error |

## Behaviour

### Evaluation order

1. **Validity** — if any validity signal fails configured gates, verdict **invalid** (unless plan says otherwise).
2. **Objectives** — threshold expressions on metrics ([ADR-010](../adr/ADR-010.md)); warm-up window excluded per plan.
3. Optional **abort-on-first-fail** stops scenario early; still writes partial bundle marked incomplete.

### Bundle integrity

- Write to temp path then **atomic rename**.
- Manifest includes content hashes and **bundle digest**.
- No secret values in bundle ([ADR-019](../adr/ADR-019.md)).

### Reports

- **HTML:** single self-contained file for humans.
- **JSON summary:** stable schema version in `evidence/v0`; suitable for CI parsers.

Verifier in `conformance/evidence/` re-validates any engine-produced bundle.

## Acceptance

- Evidence **validator** passes every bundle from integration tests.
- `pulseforge report` on committed golden bundles matches byte-stable JSON summary.
- CI fixtures exercise all **four exit codes**.
- Objective fail vs invalid distinguished in reports.

## Tasks

- [ ] Threshold evaluator (CEL + metric refs).
- [ ] Validity gate evaluator.
- [ ] Bundle writer + manifest digest.
- [ ] JSON summary generator.
- [ ] HTML report template.
- [ ] Exit-code integration tests.