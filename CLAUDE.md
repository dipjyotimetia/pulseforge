# Typhon

Typhon is a load and journey testing tool written in Go. The goal is a
single tool that can replace Locust, JMeter and k6 for distributed
performance testing, so correctness of what it measures and reports matters
more than features: a wrong number is worse than a missing one.

## Done means

A change is done when `bash scripts/check.sh` passes and, for anything a user
can see, you have followed `.claude/skills/verify/SKILL.md`. Include the
output when you report back. CI also runs the race detector, govulncheck,
buf breaking checks, the accuracy harness and the image build, which are too
slow for check.sh.

Run the race tests with `make test-race`, not `go test -race ./...`: the
scheduler lag test has a 2 ms budget and must run alone first, before
instrumented packages compete for the CPU.

## Rules that are not visible in the code

- The protobuf contracts under `contracts/` are frozen at v0 on the wire,
  because external sidecar adapters in other languages are built against
  them. Add fields, never renumber or remove them, comment every element, run
  `make proto` and commit the generated code. Read contracts/README.md first.
- The GitHub repository is still named pulseforge, but the project, binary
  and Go module are Typhon (github.com/dipjyotimetia/typhon). Use Typhon in
  new code and docs.
- Clean room: don't copy code from other load testing tools, and don't read
  the source of AGPL or source-available ones such as k6 (ADR-020), so the
  project can stay Apache-2.0. Comparing behaviour through their binaries is
  fine.
- `prototypes/` holds throwaway spikes. gofmt and staticcheck skip it; don't
  build features on it.
- `extensions/sql-adapter` is its own Go module, so `go test ./...` at the
  root does not cover it; run its tests from that folder when you touch it.
- User-visible changes also update docs/guide.md, the command's `--help`
  text, and CHANGELOG.md under Unreleased, because the docs site is built
  from docs/ and users read `--help` first.
- A change to the plan or adapter contract needs an ADR in docs/adr/.
