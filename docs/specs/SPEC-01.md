# SPEC-01: Repository bootstrap and governance

**Milestone:** M0
**Depends on:** —

## Scope

Establish the PulseForge repository, governance docs, name checks, and CI skeleton for Milestone 0.

## Interfaces

- `README.md`, `GOVERNANCE.md`, `CONTRIBUTING.md`
- `docs/architecture.md`, `docs/adr/ADR-001`–`ADR-020`, `docs/specs/SPEC-01`–`SPEC-07`, `docs/specs/INDEX.md`
- `docs/NAME_CHECK.md`
- `.github/workflows/ci.yml` with proto, test, conformance, lint jobs

## Behaviour

No application engine code in M0 beyond placeholders. Documentation names two primary users (service teams testing event-driven journeys; platform engineers running capacity tests in CI) and explicit non-goals (not a scripting runtime, tracing product, or unit-test substitute).

## Acceptance

- All listed files present on `main`.
- Name check recorded with npm scoping decision.
- CI workflow valid YAML; jobs match Makefile targets.
- Apache-2.0 `LICENSE` present.

## Tasks

- [ ] Create documentation tree from architecture/decisions/specs exports.
- [ ] Record NAME_CHECK.md (2025-12-10).
- [ ] Add CI workflow skeleton.
- [ ] Review ADR statuses (003, 006, 018 Proposed).

