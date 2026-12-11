# Adapter phases and bytes

Each built-in adapter reports, per op, the time spent in request phases
(`Outcome.phases_nano`) and the bytes it put on and took off the wire. The
engine turns these into the `phase_nano:<phase>` histograms, the
`pulseforge_request_phase_seconds` metric, the `*_ms` columns of
`--out-requests` and the `bytes.*` counters (see `observability.md` and
`contracts/TIMING.md`). This page says what each adapter reports and how it
is measured.

## Canonical phases

The names follow k6's `http_req_*` timings:

| Phase | Meaning |
| --- | --- |
| `blocked` | Waiting for a connection or stream slot before the request could start |
| `dns` | Name resolution for a new connection; 0 when the connection was reused |
| `connect` | TCP connect of a new connection; 0 when reused |
| `tls` | TLS handshake of a new connection; 0 when reused |
| `sending` | Writing the request (headers and body) |
| `waiting` | Request written to first response byte (TTFB) |
| `receiving` | First response byte to last byte read |

An adapter reports every phase that applies to its protocol, zeros
included, so averages are over all requests as in k6. It leaves out phases
it cannot measure, rather than reporting them as 0. All values are
nanoseconds. For every adapter the phases of one op are disjoint intervals
inside the op, so they never add up to more than
`completed - dispatched`. Hooks that fire after the op ended (a dial
left running in the background) are clamped to the op's end.

A failed op carries what was measured up to the failure. The step that was
in progress when it failed or timed out runs to the op's end: a request that
timed out waiting for its response has a large `waiting`, one that could not
connect has its `connect` time.

## Summary

| Adapter / kind | Phases | Bytes sent | Bytes received |
| --- | --- | --- | --- |
| `http` (http/https) | all seven | request line, headers, body (each hop) | status line, headers (each hop), body read |
| `http` (file://, lab) | all seven, all 0 | none | none |
| `grpc` (unary) | `blocked`, `connect`, `sending`, `waiting`, `receiving` | framed request message + header fields | framed response message + header and trailer fields |
| `grpcstream` | `blocked`, `connect`, `sending`, `waiting`, `receiving` | framed messages + header fields | framed messages + header and trailer fields |
| `websocket` `ws_connect` | all seven (the HTTP upgrade) | upgrade request head | 101 response head |
| `websocket` one-shot | all seven (upgrade plus the frame exchange) | upgrade head + frame payload | 101 head + reply payload |
| `websocket` `ws_send` | `sending` | frame payload | none |
| `websocket` `ws_receive` | `waiting`, `receiving`, plus extra `rtt` | none | payloads of the messages the op consumed |
| `websocket` `ws_close` | none | none | none |
| `kafka` produce, franz-go broker | `blocked`, `waiting` | record key + value | none |
| `kafka` produce, memory broker | `waiting` | record key + value | none |
| `pubsub`, Google Cloud backend | all seven (its REST calls) | message data | message data |
| `pubsub`, memory broker | `waiting` | message data | message data |
| `temporal`, HTTP API client | all seven (its HTTP calls) | workflow/signal input | query result |
| `temporal`, memory client | `waiting` | workflow/signal input | query result |
| `driver` | none | step input | step output |
| `echo` (Go sidecar) | none | payload | payload |

Built-in adapters report bytes through `internal/engine/opmeta.AddBytes`.
Out-of-process adapters (the `kafka` sidecar, `echo`) set
`Outcome.bytes_sent` and `Outcome.bytes_received` instead. Bytes are
application-level: TLS records, HTTP/2 and WebSocket framing and HPACK
compression are not counted.

## HTTP

Measured with `net/http/httptrace` (`internal/adapters/httpobs`).

| Phase | From | To |
| --- | --- | --- |
| `blocked` | `GetConn` | first DNS, connect or TLS event of a new connection; `GotConn` when the connection was reused |
| `dns` | `DNSStart` | `DNSDone` |
| `connect` | first `ConnectStart` | last `ConnectDone` (several addresses tried count as one connect) |
| `tls` | `TLSHandshakeStart` | `TLSHandshakeDone` |
| `sending` | `GotConn` | `WroteRequest` |
| `waiting` | `WroteRequest` | `GotFirstResponseByte` |
| `receiving` | `GotFirstResponseByte` | the body was read (up to `max_body`, then drained) |

DNS: the adapter resolves names itself (a 5 s cache, and the address checks
of the allowlist) when it authorizes the request, before the transport asks
for a connection, and reports that lookup to the request's trace. The lookup
counts as `dns` when the request then opens a new connection. Before a
reused connection (the cache had expired) it counts as `blocked`, so `dns` is
0 on reuse as in k6. A cached name is not a lookup and reports nothing.

Redirects: one op may follow up to 5 redirects. k6 reports each request of a
redirect chain separately; pulseforge has one op, and reports the sum of each
phase over all the requests of the chain. The intervals of the hops do not
overlap, so the sum still fits in the op. A redirect response's `receiving`
runs from its first byte to the start of the next request (its lookup or
`GetConn`). Bytes count every request and every response head of the chain,
plus a redirect body when its `Content-Length` is known and small enough for
`net/http` to drain it (2 KiB).

Overlap cases are clamped, so none add up beyond the op:

- When the response starts before the request is fully written
  (`Expect: 100-continue`, or a server that answers early), `sending` runs
  to `WroteRequest`, `waiting` is 0, and `receiving` starts at
  `WroteRequest`. With `Expect: 100-continue` the wait for the interim
  `100 Continue` is therefore in `sending`, and the wait for the final
  response after the body is in `receiving`: `httptrace` has no hook for
  the final response's first byte.
- HTTP/2 needs no special case: a request that gets a connection it did
  not dial itself reports the wait as `blocked`, and hooks of a dial that
  lost the race to an idle connection (or fired after `GotConn`) are
  ignored.

`FirstByteMonoNano` is the first response byte of the op's first request,
as before.

## gRPC (unary) and gRPC streams

Measured with a `grpc.StatsHandler` installed on each pooled connection
(`internal/adapters/grpcobs`). The handler keeps the time the connection's
transport last came up; per call it records the stats events of the RPC
started under the op's context. Reflection and other RPCs on the connection
cost one context lookup and are not recorded.

| Phase | From | To |
| --- | --- | --- |
| `connect` | the op needed a connection that was not ready | the transport came up (`ConnBegin`, or the delayed pick completing if later). Only when that happened during the op. Name resolution, TCP, TLS and the HTTP/2 preface are not separated. If the RPC began but the connection never came up: to the RPC's end |
| `blocked` | `Begin` (or the connection ready, if later) | `OutHeader` (stream created): picking a ready transport, waiting for a stream under `MaxConcurrentStreams`, transparent retries |
| `sending` | `OutHeader` | the last `OutPayload` before the first response (unary: the request message; client stream: every message sent before the server answered) |
| `waiting` | that | first `InHeader`, `InPayload` or `InTrailer` |
| `receiving` | first response | `End` (the trailers) |

`dns` and `tls` are not reported: gRPC does not expose them separately.
`connect` is reported to every op that found the connection not ready and
waited for it, not only the one that started the dial. For a bidi stream,
`receiving` covers everything after the first reply, including later
exchanges on the same stream.

Bytes are the `WireLength` of each message (5-byte gRPC prefix plus the
possibly compressed message) plus header fields counted as name + value:
the outgoing metadata, `user-agent`, and the pseudo-headers and
`content-type`/`te` gRPC adds; the response header and trailer metadata.

Unary `FirstByteMonoNano` is now the first response header (it was about the
completion time before). Streams keep the first reply message.

## WebSocket

The handshake is an HTTP request: the adapter traces it with the same
`httptrace` code as the http adapter, so `ws_connect` reports all seven
phases (`waiting` is the wait for `101 Switching Protocols`). The
`handshake` phase it reported before is gone; it equals the op's duration.

- one-shot (`websocket`): the handshake's phases, plus the frame exchange
  added to them as a second request: writing the frame to `sending`, frame
  written to reply read to `waiting`. The library reads a message whole,
  so its first byte is not seen and `receiving` gets nothing for it.
- `ws_send`: `sending` is the frame write.
- `ws_receive`: `waiting` runs from when the op could first expect a reply
  (the session's last `ws_send` finished, or the op's dispatch if that was
  later) to the first wanted message; `receiving` from there to the last.
  A message that was already queued when the op began gives 0. The extra
  phase `rtt` (kept from before) is the round trip from the last `ws_send`
  starting to the last wanted message: it can start before the op, so it
  is not part of the op's phase sum.
- `ws_close`: no phases.

`FirstByteMonoNano` is now the first byte of the 101 for `ws_connect` and
the reply's arrival for the one-shot kind (both were the completion time).

Bytes are frame payload sizes. `ws_receive` counts every message it took
from the inbox, including those it dropped for not matching `match`.
The handshake counts the upgrade request head and the 101 response head.

## Kafka (sidecar)

`produce` reports bytes as `Outcome.bytes_sent` (record key + value; the
adapter sets no headers) once the record was produced. The broker's ack is
not visible, so nothing is received.

With the franz-go broker, a producer hook (`OnProduceRecordPartitioned`)
stamps when the client accepted the record: it had buffer space for it and
knew its partition.

| Phase | From | To |
| --- | --- | --- |
| `blocked` | the produce call | the client accepted the record (buffer back-pressure, partition metadata). A record never accepted is blocked throughout |
| `waiting` | accepted | the broker's ack: linger, the produce request and the broker's work |

`sending` is not reported: franz-go writes many records in one batch, and
exposes no per-record write time. The memory broker accepts and
acknowledges at once, so it reports `waiting` only.

Consumed records reach the engine as subscription events, which carry no
bytes.

## Pub/Sub

Bytes are message data (pulseforge sets no attributes): sent on `publish`,
received on a `pull` that returned a message.

With the Google Cloud (or emulator) backend the REST calls go through
`net/http` and are traced as HTTP requests: all seven phases, summed over the
op's requests (`pull` is a pull and an acknowledge; a token refresh is
included). The memory broker answers in one call: `waiting` only.

## Temporal

Bytes are the payloads visible to the adapter: the workflow or signal
`input` sent, the query result received.

With the HTTP API client the calls are traced as HTTP requests: all seven
phases. The memory client answers in one call: `waiting` only.

## driver and echo

`driver` runs a caller-supplied handler, which is opaque: no phases. Its
bytes are the step input (sent) and output (received), unless the handler
reported bytes itself through `opmeta`.

The Go `echo` sidecar reports its payload as both sent and received on the
outcome, and no phases. The Python sample's generated stubs predate the
`bytes_*` fields and report nothing until they are regenerated
(`make proto-python`).
