# SPEC-03: Plan contract v0

**Milestone:** M0
**Depends on:** SPEC-02

## Scope

Binary plan format, opcode semantics, canonical JSON digest, and expression evaluation rules.

## Interfaces

- `contracts/plan/v0/plan.proto` — tables: Header, Capabilities, Scenarios, Steps, Templates, Expressions, Captures, Metrics, DataSources, Thresholds, SourceMap
- Opcodes: `OP`, `AWAIT_REG`, `BIND`, `AWAIT`, stream ops, `SET`, jumps, `LOOP`, `FORK`/`JOIN`, `PAUSE`, `ASSERT`, `TXN_*`, `END`
- Canonical JSON + SHA-256 digest (ADR-005)
- CEL subset (ADR-006, proposed)

## Behaviour

Decoder rejects unknown fields. Digests stable across encodings. Expression evaluation bounded by step budget. Scenarios carry overload policy and arrival process descriptors referencing TIMING.md.

## Acceptance

- 30 plan fixtures with expected digests checked into `conformance/plan`.
- 200 CEL/expression vectors pass in Go and Rust evaluators.
- Decoder fuzz target runs in CI with fixed iteration budget.
- Package published as contract version **0.1**.

## Tasks

- [ ] Author plan.proto and opcodedocumentation.
- [ ] Implement canonical JSON.
- [ ] Build fixture corpus.
- [ ] Fuzz decoder.
- [ ] Resolve ADR-006.

