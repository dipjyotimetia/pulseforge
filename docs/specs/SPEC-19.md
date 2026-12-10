# SPEC-19: Kafka sidecar adapter

**Milestone:** M2  
**Depends on:** SPEC-04, SPEC-11, SPEC-18  
**Decisions:** ADR-003, ADR-008

## Scope

A **sidecar process** that implements adapter contract v0 for Kafka produce and consume. The engine host reaches it over a Unix-domain gRPC socket (`-socket`), the same way it supervises any sidecar. No Kafka cluster is required for tests: the default broker is in-memory. A real cluster is used only when `Prepare` config names brokers.

Streaming gRPC and Pub/Sub are SPEC-28. This spec is produce plus a subscribe stream of consumed records.

## Interfaces

| Kind | Shape | RPC |
| --- | --- | --- |
| `produce` | Send | `Execute` |
| `consume` | Subscribe | `Subscribe` |

Produce payload:

```json
{"topic":"orders","key":"k","value":"v"}
```

`value_b64` may replace `value` when the record is not UTF-8. Outcome `captures_json`:

```json
{"topic":"orders","partition":0,"offset":0,"key":"k"}
```

Subscribe: `channel` is `kafka:<topic>`. `filter_json` is `{"group":"<group>"}`. Each record is one `EventFrame` whose payload is the same JSON envelope plus `value`.

`Prepare` config:

| Key | Meaning |
| --- | --- |
| `broker` | `memory` (default) or `franz` |
| `brokers` | Comma-separated `host:port` list, required for `franz` |
| `client_id` | Optional client id |

Secrets (`sasl.password` and any other secret values) are accepted on `Prepare` and must not appear in descriptors, outcomes, event frames, or logs.

The command `kafka-adapter -socket <path>` listens until SIGINT/SIGTERM. Kind `step` is rejected by `Validate` (ADR-008).

## Behaviour

- Memory broker: records of one topic are appended in order. A consumer group receives each record once. Two groups each receive every record. Offsets start at 0 per topic.
- Produce with an empty topic is `REJECTED`.
- `acks` other than empty or `all` is `REJECTED` (the memory broker is durable for the process only; `all` is the accepted acknowledgement).
- Franz mode constructs a `kgo` client from `brokers`. Tests do not dial a cluster. If brokers are missing, `Prepare` returns not ready.
- Subscribe with a channel that does not start with `kafka:` returns an error.
- Consumed records carry the record key so the correlation engine can index `AWAIT` handles (ADR-016). The sidecar does not import the correlator; it only emits the key on the frame.
- `Shutdown` is idempotent and closes the broker.

## Acceptance

- In-process gRPC: produce then subscribe on the memory broker returns the same key and value.
- Two consumer groups both observe one produced record.
- `Validate` rejects kind `step`.
- A secret supplied to `Prepare` is absent from the describe response and from produce captures.
- `Prepare` with `broker=franz` and no brokers is not ready.

## Tasks

- [ ] Memory broker and franz client wrapper.
- [ ] Adapter server (Describe, Validate, Prepare, Execute, Subscribe, Shutdown).
- [ ] `cmd/kafka-adapter` Unix-socket main.
- [ ] Tests listed in Acceptance, without a live cluster.
