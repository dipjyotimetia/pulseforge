# Name availability check

**Date performed:** 10 December 2026  
**Candidate name:** PulseForge (project, binary, Go module `github.com/dipjyotimetia/pulseforge`)

## Results

| Surface | Query | Result |
| --- | --- | --- |
| GitHub repository | `github.com/dipjyotimetia/pulseforge` | **Available** (HTTP 404) |
| GitHub (other) | Search `pulseforge` | Other repos exist (audio visualizers, unrelated domains) — no conflict with load/journey engine |
| npm package | `pulseforge` | **Taken** — unrelated package at version 1.0.0 |
| npm (scoped) | `@pulseforge/sdk` (proposed) | **Use scoped name** for TypeScript SDK |
| Go module | `pkg.go.dev/github.com/dipjyotimetia/pulseforge` | **Available** |
| crates.io | crate name `pulseforge` | **Inconclusive** (HTTP 403 from registry during automated check) — default to crate name `pulseforge-engine` if `pulseforge` is taken when publishing |
| Trademark | US/EU formal search | **Deferred** — informal web search only; no obvious conflict with load-testing software; schedule formal search before public marketing |

## Conclusion

Proceed with **pulseforge** for the project name, CLI binary, and Go module path.

Publish JavaScript/TypeScript packages under a **scoped npm name** (e.g. `@pulseforge/sdk`) to avoid collision with the existing unrelated `pulseforge` package on npm.

Revisit crates.io name at Rust prototype publish time (SPEC-07); prefer `pulseforge-engine` if the bare crate is unavailable.