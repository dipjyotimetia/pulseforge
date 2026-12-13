# Name availability check

**Date performed:** 13 December 2026
**Name:** Typhon (project, CLI binary `typhon`, Go module
`github.com/dipjyotimetia/typhon`, image `ghcr.io/dipjyotimetia/typhon`).
The project was called PulseForge before this; see
[migrating-from-pulseforge.md](migrating-from-pulseforge.md).

## Results

| Surface | Query | Result |
| --- | --- | --- |
| Load-testing tools | web search for a load or perf tool called Typhon | **No conflict.** The nearest is Zalando's *Typhoon* (Erlang, double "o", unmaintained since 2019). |
| Go ecosystem | `github.com/monzo/typhon` | **Name shared, no collision.** Monzo's Typhon is a well-known Go HTTP/RPC library (MIT, v1.1.x). It ships no binary, and Go import paths differ by owner, so nothing clashes; expect search-engine overlap for "go typhon". |
| Other GitHub projects | search `typhon` | Unrelated: Typhon CI (Nix CI in Rust), UK-MAC/Typhon (C++ mesh comms), several dormant language projects. |
| Go module proxy | `proxy.golang.org/github.com/dipjyotimetia/typhon` | Unused (404) until the repository is renamed. |
| Container images | Docker Hub search `typhon` | Unrelated images exist (for example `esolang/typhon`); we publish to `ghcr.io/dipjyotimetia/typhon`, so no clash. |
| npm | `typhon` | **Taken** (an HTTP client for Ory Hydra). Use a scoped name such as `@typhon-load/sdk` if a JavaScript SDK ships. |
| crates.io | `typhon` | **Taken** (a 0.0.1 placeholder from 2021). Use `typhon-engine` if a Rust crate ships. |
| Trademark | formal US/EU search | **Not done.** Run one before public marketing. |

## Conclusion

Use **typhon** for the project, binary, module path and image. Package names
on npm and crates.io need a qualified name.
