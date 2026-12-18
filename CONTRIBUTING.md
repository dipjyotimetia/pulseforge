# Contributing to Typhon

Thanks for helping. Bug reports, docs fixes, examples, adapters and code
are all welcome. If you are planning something large, open an issue or a
discussion first so we can agree on the shape before you write it.

## Set up

You need Go (the version in [go.mod](go.mod)) and nothing else.

```bash
git clone https://github.com/dipjyotimetia/typhon.git
cd typhon
go build -o ./typhon ./cmd/typhon
./typhon mock-server &              # a local system under test
./typhon init demo && cd demo
../typhon run scenario.yaml --html report.html
```

## Make a change

```bash
go test ./internal/compiler/ -run TestNames   # one package, one test
make test                                    # everything
make lint                                    # go vet; CI also runs gofmt and staticcheck
bash scripts/check.sh                        # build, gofmt, vet, go fix, staticcheck, tests
```

`scripts/check.sh` is what CI's `check` job runs and what a change must pass
before it is done. Slower checks (race detector, govulncheck, buf breaking,
accuracy harness, image build) run in CI only.

- Add a test with the change; for a bug, a test that fails before the fix.
- Keep a pull request to one topic. Small PRs get reviewed faster.
- Update [docs/guide.md](docs/guide.md) and the `--help` text when you
  change behaviour users see, and add a line to [CHANGELOG.md](CHANGELOG.md)
  under *Unreleased*.
- Write commit messages as plain sentences that say what changed and why.

## Where things are

| You want to change | Look in |
| --- | --- |
| The scenario YAML | `internal/compiler` (and `contracts/schemas/scenario.schema.json`) |
| How a run executes and is judged | `internal/engine/run`, `internal/engine/verdict` |
| A built-in protocol | `internal/adapters/<name>` |
| Reports and the summary | `internal/engine/report`, `internal/engine/summary` |
| Distributed runs | `internal/controller`, `internal/provisioner` |
| The CLI | `internal/cli` |

[docs/architecture.md](docs/architecture.md) explains how these fit
together.

## Working with Claude Code

[CLAUDE.md](CLAUDE.md) holds the project rules that are not visible in the
code. `.claude/settings.json` denies destructive git commands and merges, and
in cloud sessions a Stop hook keeps Claude working until `scripts/check.sh`
passes. The `verify` skill (`.claude/skills/verify/`) runs Typhon against the
mock server the way a user would. [REVIEW.md](REVIEW.md) says what a review
should treat as important. Put personal overrides in
`.claude/settings.local.json`, which git ignores.

## Adapters

A new protocol does not need to live in this repository. Write a sidecar
in any language against [the adapter contract](contracts/adapter/v0/adapter.proto);
in Go, [`pkg/adaptersdk`](pkg/adaptersdk/doc.go) does the plumbing and
[`pkg/adapterkit`](pkg/adapterkit/kit.go) checks conformance. Adapters with
heavy dependencies that ship with Typhon live under [extensions/](extensions/),
each its own Go module. See [docs/adapters.md](docs/adapters.md).

## Protobuf contracts

`contracts/` holds the wire contracts. Read
[contracts/README.md](contracts/README.md) before you edit a `.proto`
file: add fields, never renumber or remove them, comment every element, and
run `make proto` to regenerate the Go code. CI checks lint, formatting,
breaking changes and stale generated code. A change to the plan or adapter
contract also needs an [ADR](docs/adr/).

## Clean room

Do not copy code from other load testing tools, and do not read the source
of AGPL or source-available ones (such as k6) while working on Typhon
([ADR-020](docs/adr/ADR-020.md)). Comparing behaviour through their
published binaries is fine.

## Conduct and security

Follow the [code of conduct](CODE_OF_CONDUCT.md). Report security problems
privately as described in [SECURITY.md](SECURITY.md).
