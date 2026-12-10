# Governance

## License

PulseForge is distributed under the **Apache License, Version 2.0**. See [LICENSE](LICENSE).

## Contract changes

Public interoperability surfaces—Plan, Adapter, Evidence, and Worker protobuf packages, canonical JSON rules, and normative markdown such as `contracts/TIMING.md`—require an **[ADR](docs/adr/)** before merge.

Each ADR records context, decision, rejected alternatives, and consequences. Do not edit accepted ADRs in place; supersede with a new ADR that references the old one.

## Contract versioning

Contracts use **[semantic versioning](https://semver.org/)** per package:

- **0.x** — design may evolve with ADR-backed breaking changes while Milestones 0–5 complete ([ADR-020](docs/adr/ADR-020.md)).
- **1.0** — frozen for that package when an ADR explicitly declares freeze (e.g. Plan 1.0 at [SPEC-31](docs/specs/SPEC-31.md)).

Published contract versions must match conformance fixtures in CI.

## Adapters outside core

Built-in adapters in this repository are maintained by core maintainers. **Third-party and sidecar adapters** are owned by their authors.

An adapter is **listed** in documentation or registry files only after:

1. It implements `contracts/adapter/v0` without extensions that break conformance.
2. It passes the adapter conformance suite (`make conformance` adapter targets).

Core does not vet application logic inside adapters—only wire compatibility and lifecycle behaviour.

## Specifications and milestones

Work is organized into [34 specs](docs/specs/INDEX.md) across milestones M0–M6. Acceptance criteria in each spec define “done” for that slice. Do not start implementation of milestone *N+1* until milestone *N* acceptance tests pass in CI, except for explicitly parallel M0 contract work documented in specs.

## Clean room

Implementation must follow [ADR-020](docs/adr/ADR-020.md): no use of AGPL or source-available competitor **source code** when building PulseForge. Benchmarks use published binaries and documented CLIs only.

## Security reports

Report vulnerabilities privately to the repository owner's security contact listed on GitHub. Do not file public issues for undisclosed security defects.