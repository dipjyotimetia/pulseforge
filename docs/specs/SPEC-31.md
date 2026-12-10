# SPEC-31: SDK builders and digest parity

**Milestone:** M6  
**Depends on:** SPEC-03, SPEC-08  
**Decisions:** ADR-005

## Scope

A Go plan builder that emits `plan.v0.Plan` and stamps `Header.ContentDigest` with `internal/canonical.Digest`. Two builders fed the same calls produce the same digest. The builder does not parse YAML; the compiler remains the YAML front end. Parity means the builder and `canonical.Digest` agree on the bytes the builder just built.

## Interfaces

Package `sdk/plan`.

```text
New(name string) *Builder
Scenario(workload, policy string, ceiling uint32) *Builder
Step(opcode planv0.Opcode, kind string) *Builder
Expr(cel, resultType string) *Builder
Build() (*planv0.Plan, error)
```

`Build` sets contract version `0.1.0`, seed 1, and the content digest. Empty name returns an error. The first scenario’s `entry_step` is 0. Steps append in call order. `Scenario` may be called once; a second call returns an error at `Build`.

## Behaviour

- Digest is the canonical digest of the plan with the digest field cleared, then written back.
- Rebuilding an identical builder value (same sequence of calls on a fresh builder) yields equal digest bytes.
- Changing a step kind changes the digest.

## Acceptance

- Digest matches `canonical.Digest` of the built plan.
- Two identical builds match.
- A kind change does not match.
- Empty name fails.

## Tasks

- [ ] Builder.
- [ ] Parity tests against `internal/canonical`.
