# Contributing

Thank you for contributing to PulseForge. This project is spec-driven: **acceptance tests in CI define done**.

## Before you open a PR

1. Read [GOVERNANCE.md](GOVERNANCE.md) and the relevant [spec](docs/specs/INDEX.md).
2. If you change a contract or normative timing doc, write or update an [ADR](docs/adr/) first.
3. Run the scoped checks below locally.

## One PR ≈ one spec

Keep pull requests focused on a **single spec** (or a tight task group within one spec). Cross-cutting refactors need their own ADR and spec/amendment.

Examples:

- SPEC-03 work: plan.proto, canonical JSON, plan conformance fixtures only.
- SPEC-04 work: adapter.proto, echo adapters, adapter conformance only.

## Clean room (required)

**Never read AGPL or source-available competitor source code** for PulseForge implementation, including forks of k6, Locust, or similar tools. See [ADR-020](docs/adr/ADR-020.md).

Benchmarking and comparison (SPEC-06) use installed CLIs and black-box behaviour only.

## Commands

From the repository root:

```bash
make proto         # protoc + go generate for contracts/
make test          # go test ./...
make conformance   # go test ./conformance/...
make lint          # go vet ./...
```

Install tooling:

- Go **1.22+**
- `protoc` (protobuf compiler) and Go plugins (`protoc-gen-go`, `protoc-gen-go-grpc`) — `make proto` documents exact invocations in the [Makefile](Makefile).

CI runs the same targets on Ubuntu ([.github/workflows/ci.yml](.github/workflows/ci.yml)).

## Contract code generation

Do not hand-edit generated stubs under language-specific `gen/` trees once generation is enabled. Regenerate with `make proto` and commit outputs when the engine language gate ([SPEC-07](docs/specs/SPEC-07.md)) lands.

## Adapter contributions

Sidecar adapters live in their own repositories or under `adapters/` when in-tree. They must pass adapter conformance before being listed in user-facing docs ([GOVERNANCE.md](GOVERNANCE.md)).

## Commit messages

Use clear, complete sentences. Reference spec IDs where helpful (`SPEC-03: add plan digest fixtures`).

## Code of conduct

Be respectful and constructive. Maintainers may close contributions that bypass governance (missing ADR, mixed specs, or clean-room violations).