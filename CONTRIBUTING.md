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
make proto         # regenerate Go code from contracts/ with Buf
make proto-check   # fail if checked-in generated code is stale
make proto-lint    # buf lint (STANDARD + COMMENTS), buf format, buf breaking vs main
make test          # go test ./...
make test-race     # go test -race ./...
make conformance   # go test ./conformance/... ./pkg/adapterkit/...
make lint          # go vet ./...
make vuln          # govulncheck ./...
```

Install tooling:

- Go **1.27.5** (the version in `go.mod`; CI pins the same).
- Nothing else for contracts: `make proto` runs Buf with `go run` at the version
  pinned in the Makefile, and the protoc plugins (`protoc-gen-go`,
  `protoc-gen-go-grpc`, `protoc-gen-connect-go`) are Go tool dependencies in
  `go.mod`, so generation needs no network after the first module download.
  `make proto-python` (the echo sidecar's Python stubs) uses Buf Schema Registry
  remote plugins and needs network access.

CI runs the same targets on Ubuntu ([.github/workflows/ci.yml](.github/workflows/ci.yml)).

## Contract changes

The contracts under `contracts/` are frozen on the wire at v0. Read
[contracts/README.md](contracts/README.md) before touching a `.proto` file. In short:

- Add fields with new numbers; never renumber, rename, retype or remove one.
- Comment every new element (Buf's COMMENTS lint enforces it) and say what its
  zero value means, because peers on older builds send zero.
- Run `make proto` and commit the generated code; CI's `proto` job fails on stale
  output and the `buf` job fails on any change that breaks the FILE category
  against the PR's base branch.

Do not hand-edit generated `*.pb.go`, `*_grpc.pb.go` or `*.connect.go` files.

## Adapter contributions

Sidecar adapters live in their own repositories or, when in-tree, under `internal/adapters/` (built in) or `examples/` (reference sidecars). Go sidecars build on [`pkg/adaptersdk`](pkg/adaptersdk/doc.go) and check themselves with [`pkg/adapterkit`](pkg/adapterkit/kit.go). They must pass adapter conformance before being listed in user-facing docs ([GOVERNANCE.md](GOVERNANCE.md)).

## Commit messages

Use clear, complete sentences. Reference spec IDs where helpful (`SPEC-03: add plan digest fixtures`).

## Code of conduct

Be respectful and constructive. Maintainers may close contributions that bypass governance (missing ADR, mixed specs, or clean-room violations).