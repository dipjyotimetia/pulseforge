# Examples

## Sidecar adapters

[`echo-adapter/`](echo-adapter/) holds the reference echo adapter, one per
language, each serving `pulseforge.adapter.v0.Adapter` over gRPC on a Unix
socket ([contracts/adapter/v0](../contracts/adapter/v0/adapter.proto)):

| Language | Path | Notes |
| --- | --- | --- |
| Go | [`echo-adapter/go`](echo-adapter/go/) | Hand-written against the generated stubs; the conformance suites and engine tests run it |
| Python | [`echo-adapter/python`](echo-adapter/python/README.md) | Stubs from `make proto-python` |

Run the Go one:

```bash
go build -o bin/echo-adapter ./examples/echo-adapter/go
bin/echo-adapter -socket /tmp/pulseforge-echo.sock
```

For a new Go adapter, start from [`pkg/adaptersdk`](../pkg/adaptersdk/doc.go)
instead: it owns credits, sessions, cancellation and stream framing, so a
handler only runs one operation. Check any adapter, in any language, against
the contract with [`pkg/adapterkit`](../pkg/adapterkit/kit.go).

## Scenarios

`pulseforge init` writes a starter scenario. The demo stack's mixed-protocol
plans are in [`deploy/demo/plans`](../deploy/demo/plans/), and the
[user guide](../docs/guide.md) has an example for every feature (each one is
compiled by the test suite).
