# Plan contract v0 — canonical form and digest

**Contract version:** `0.1.0` (see `VERSION` in this directory).

## Canonical JSON

When a plan is serialised to JSON for interchange or hashing, producers MUST:

1. Emit object fields in **protobuf field number order** (as listed in `plan.proto`), including repeated fields in array order.
2. **Reject unknown fields** on decode; forward-incompatible extensions require a contract version bump.
3. **Normalise numbers**: integers without unnecessary leading zeros; floating-point values in shortest decimal form that round-trips; no `NaN` or `Infinity`.
4. Use UTF-8 for strings; no BOM.

Binary on the wire remains protobuf; canonical JSON is for human review, fixtures, and cross-language digest parity tests.

## Content digest

`Header.content_digest` is **SHA-256** over the canonical **protobuf** encoding of the full `Plan` message with `header.content_digest` cleared to empty bytes.

1. Clone the plan; set `header.content_digest = ""` (empty).
2. Encode with protobuf (field order and defaults per proto3).
3. `content_digest = SHA256(encoded_bytes)`.

Verifiers MUST recompute and compare before executing a plan.