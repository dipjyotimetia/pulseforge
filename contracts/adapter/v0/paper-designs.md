# Adapter v0 paper designs (no schema changes)

Illustrative mappings of real systems onto the Adapter contract. Payloads are JSON in `Operation.payload`; captures use JSON Pointer rules.

## Kafka — produce and consume

**Describe kinds**

| Kind | `interaction_shape` | Notes |
|------|---------------------|--------|
| `kafka.produce` | Send | Key/value/topic in payload |
| `kafka.consume` | Subscribe | `Subscribe` + `EventFrame` for records |

**Produce (`kafka.produce`)**

```json
{"topic":"orders","key":"%slot:1%","value":"%slot:2%","acks":"all"}
```

- One `Operation` per record; `CaptureRule` on metadata offset if needed.
- Session: optional `Sessions` open per cluster id; secrets (`sasl.password`) only in **Prepare**.

**Consume (`kafka.consume`)**

- `SubscribeRequest.channel = "kafka:orders"`, `filter_json` = `{"group":"load-1"}`.
- Adapter maps each record to `EventFrame.payload` (JSON envelope with topic, partition, offset, value).
- Interpreter correlates via plan `AWAIT_REG` / subscription ids.

## gRPC — unary and server stream

**Kinds**

| Kind | Shape |
|------|-------|
| `grpc.unary` | Call |
| `grpc.server_stream` | Stream |

**Unary payload**

```json
{"service":"ledger.Ledger","method":"Post","message":{...}}
```

`Operation.deadline_mono_nano` maps to gRPC deadline; phases in `Outcome.phases_nano` (`dns`, `connect`, `ttfb`).

**Server stream**

1. `grpc.server_stream` `STREAM_OPEN` equivalent: first `Operation` with `interaction_shape` Stream opens call.
2. `STREAM_RECV` implemented as repeated outcomes or Subscribe channel `grpc:stream:{op_id}` emitting `EventFrame` per message.
3. `STREAM_CLOSE` → Cancel with `cancel_bound = op_id`.

## Temporal — workflow execution

**Kinds**

| Kind | Shape |
|------|-------|
| `temporal.start_workflow` | Call |
| `temporal.signal` | Send |
| `temporal.query` | Call |

**Start workflow**

```json
{
  "namespace": "banking",
  "task_queue": "load",
  "workflow_type": "TransferWorkflow",
  "input": {"from":"%slot:1%","to":"%slot:2%","amount":100}
}
```

- **Prepare** supplies TLS cert and API key in `secrets`.
- Outcome `captures_json` holds `workflow_id` and `run_id` for downstream steps.
- Long polls use `deadline_mono_nano` + host cancel; worker reuse via **Sessions** keyed by `task_queue`.