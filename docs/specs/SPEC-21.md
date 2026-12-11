# SPEC-21: OpenTelemetry export and trace propagation

**Milestone:** M2  
**Depends on:** SPEC-13, SPEC-16

## Scope

Optional **OpenTelemetry** export of recorder counters and histograms, and **W3C traceparent** injection on adapter operations. Export is off unless a run supplies an OTLP endpoint. Tests use the in-process SDK reader and must not dial a collector.

This is instrumentation, not a tracing product. The engine still records evidence bundles (SPEC-14) whether or not export is enabled.

## Interfaces

Package `internal/engine/otel`:

```text
type Config struct {
    ServiceName string
    Endpoint    string // host:port, empty disables OTLP
    Insecure    bool
}

func NewPipeline(ctx, Config) (*Pipeline, error)
func (p *Pipeline) Shutdown(ctx) error
func (p *Pipeline) RecordCounters(ctx, map[string]uint64)
func (p *Pipeline) RecordLatency(ctx, series string, nanos int64)
func (p *Pipeline) StartSession(ctx, name string) (context.Context, func())
func Inject(trace map[string]string, ctx context.Context) map[string]string
func (p *Pipeline) Collect(ctx) (metricdata.ResourceMetrics, error) // in-process reader
```

`Inject` writes `traceparent` (`00-<trace id>-<span id>-<flags>`) when the context holds a valid span and the map does not already contain `traceparent`. The returned map is a copy. A background context leaves the map unchanged aside from the copy.

## Behaviour

- Meter name `pulseforge`. Counter `pulseforge.ops` with attribute `name` set to the recorder counter name. Histogram `pulseforge.latency` with attribute `series`, unit `ns`.
- `RecordCounters` exports the delta since the previous call for each name so a periodic snapshot is not double-counted. The first call exports the absolute values.
- When `Endpoint` is non-empty, an OTLP HTTP exporter is installed for metrics and traces. `Insecure` selects HTTP without TLS. When `Endpoint` is empty, only the manual reader is installed.
- `Shutdown` flushes and is safe to call twice.
- Spans created by `StartSession` use the pipeline tracer named `pulseforge`.
- No secret values are attached as attributes.

## Acceptance

- `RecordCounters` twice with the same absolute map exports a zero delta the second time, visible through `Collect`.
- `RecordLatency` produces a histogram point for that series.
- `StartSession` plus `Inject` yields a `traceparent` matching `00-<32 hex>-<16 hex>-<2 hex>`.
- `Inject` does not overwrite an existing `traceparent`.
- `NewPipeline` with an empty endpoint does not open a network connection.

## Tasks

- [ ] Meter provider with manual reader and optional OTLP HTTP.
- [ ] Delta counter export and latency histogram.
- [ ] Session spans and traceparent injection.
- [ ] Tests for the acceptance cases using the manual reader only.
