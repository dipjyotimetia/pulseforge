# SPEC-08: YAML compiler and static validation

**Milestone:** M1  
**Depends on:** SPEC-03  
**Engine:** Go ([ADR-018](../adr/ADR-018.md) provisional)

## Scope

Turn authored **YAML scenarios** into a validated **Plan** protobuf with stable digest and source map. Support **environment overlays** and **file includes** so teams can layer defaults, env-specific targets, and shared fragments without copy-paste. All compilation is **static**: no network I/O except optional adapter registry lookups for payload schema validation.

Out of scope for this spec: runtime interpretation (SPEC-09), scheduling (SPEC-10), and evidence emission (SPEC-13).

## Interfaces

| Surface | Responsibility |
| --- | --- |
| `contracts/schemas/scenario.schema.json` | JSON Schema for authoring YAML after merge |
| `pulseforge validate <path…>` | Parse, merge overlays/includes, run static checks; exit non-zero on errors |
| `pulseforge compile <path…> -o plan.pb` | Emit Plan bytes + digest + optional canonical JSON |
| `internal/compiler/` library | Same logic as CLI; callable from tests and SPEC-16 embedded run |

Diagnostics MUST cite **file, line, column, and JSON/YAML field path** for every error.

## Behaviour

### Merge order

1. Resolve **includes** depth-first with cycle detection.
2. Apply **overlays** in author-declared order (later keys win).
3. Normalize to the scenario schema document model.

### Payload validation

Each adapter operation payload is validated against the **adapter descriptor schema**:

- Built-in kinds: schema from in-tree registry.
- Sidecar kinds: `Describe` at compile time when `--allow-registry` / CI registry endpoint is configured; otherwise schema hash from `adapters.lock` if present.

### Static checks (fail compile)

| Check | Rule |
| --- | --- |
| Undefined variables | Every template reference and expression identifier resolves |
| Unreachable steps | CFG reachability from scenario entry |
| Unbounded loops | Every `LOOP` has proven finite bound or constant iteration count |
| Awaits without timeouts | Every `AWAIT` / stream receive has deadline or scenario cap |
| Await registration order | `AWAIT_REG` (or equivalent) issued before matching `AWAIT` on every path |
| Unknown metrics | Thresholds and recorder refs use ids present in `Metrics` table |
| Cardinality budget | Label combinations per metric ≤ plan `Capabilities` budget |

Expressions compile to Plan `Expression` table entries using the CEL subset ([ADR-006](../adr/ADR-006.md)). Template strings split into literal and substitution spans for the interpreter renderer.

Digest computation follows canonical JSON + SHA-256 ([ADR-005](../adr/ADR-005.md)); compilation is **byte-identical across OS/arch** for the same inputs.

## Acceptance

- **60 invalid fixtures** in `internal/compiler/testdata/invalid/` — each file triggers **exactly one** reported diagnostic (code + location + field).
- **Plan conformance fixtures** under `conformance/plan/` compile to Plans matching **expected digests** committed in fixtures.
- Cross-platform digest test: Linux amd64 and (CI) macOS arm64 produce identical Plan digests for the golden corpus.
- `pulseforge validate` and library `Compile()` share one code path (no drift).

## Tasks

- [ ] Publish and version `scenario.schema.json` aligned with Plan v0.1.
- [ ] YAML parser with source positions (line/column) preserved into `SourceMap`.
- [ ] Overlay and include merger with cycle detection.
- [ ] Template splitter for literal vs substitution spans.
- [ ] Expression compile to Plan CEL bytecode / table indices.
- [ ] Full static check suite with structured error codes.
- [ ] Golden digest tests + invalid-fixture one-error tests.