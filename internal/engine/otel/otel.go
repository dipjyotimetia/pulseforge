// Package otel exports run metrics and request spans through OpenTelemetry.
//
// Metrics: per-op counters, a latency histogram and, when the adapter
// reports them, per-phase durations (pulseforge.request.phase) are recorded
// as each op completes and pushed by a periodic reader every
// Config.Interval (5s by default), so a collector sees the run while it is
// in progress, not only at the end. An empty endpoint keeps export inside
// the process so tests never dial a collector.
//
// Traces: with Config.Tracing set, each journey is a span and each adapter
// request is a child span; the request span's W3C traceparent is what the
// adapters send to the target. A request span carries the adapter's phase
// durations as pulseforge.phase.<phase>_ms attributes. With tracing off no
// spans are created and no traceparent is sent.
package otel

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/export"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	oteltrace "go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

const instrumentation = "pulseforge"

// DefaultInterval is the OTLP metric export interval.
const DefaultInterval = 5 * time.Second

// Config selects the service name and an optional OTLP HTTP endpoint.
type Config struct {
	ServiceName string
	Endpoint    string
	Insecure    bool
	// Interval is the OTLP metric push interval. Zero means 5s.
	Interval time.Duration
	// NoMetricExport keeps metrics in-process and sends only spans to
	// Endpoint: for a trace backend (Jaeger, Tempo) that takes no OTLP
	// metrics while Prometheus scrapes /metrics.
	NoMetricExport bool
	// Tracing creates journey and request spans and propagates traceparent.
	Tracing bool
	// SpanExporter, when set, receives spans in addition to (or, without an
	// endpoint, instead of) the OTLP exporter. Tests use an in-memory one.
	SpanExporter sdktrace.SpanExporter
	// Attributes are added to every span and data point's resource.
	Attributes []attribute.KeyValue
}

// Pipeline holds the meter, tracer, and in-process reader for one run.
type Pipeline struct {
	reader   *sdkmetric.ManualReader
	provider *sdkmetric.MeterProvider
	tracerP  *sdktrace.TracerProvider
	tracer   oteltrace.Tracer
	tracing  bool
	ops      metric.Int64Counter
	latency  metric.Int64Histogram
	requests metric.Int64Counter
	duration metric.Float64Histogram
	phase    metric.Float64Histogram
	journeys metric.Int64Counter

	mu   sync.Mutex
	prev map[string]uint64
	stop bool
}

// LatencyBoundsNanos are the pulseforge.latency bucket bounds, the same
// ms-scale ladder as the Prometheus request-duration histogram.
func LatencyBoundsNanos() []float64 {
	out := make([]float64, len(export.DurationBuckets))
	for i, s := range export.DurationBuckets {
		out[i] = s * 1e9
	}
	return out
}

// NewPipeline builds a meter and tracer. Endpoint empty installs only the manual reader.
func NewPipeline(ctx context.Context, cfg Config) (*Pipeline, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	name := cfg.ServiceName
	if name == "" {
		name = instrumentation
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}
	attrs := append([]attribute.KeyValue{semconv.ServiceName(name)}, cfg.Attributes...)
	res, err := resource.New(ctx, resource.WithAttributes(attrs...))
	if err != nil {
		return nil, fmt.Errorf("otel resource: %w", err)
	}
	reader := sdkmetric.NewManualReader()
	mopts := []sdkmetric.Option{
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(reader),
	}
	if cfg.Endpoint != "" && !cfg.NoMetricExport {
		var eopts []otlpmetrichttp.Option
		eopts = append(eopts, otlpmetrichttp.WithEndpoint(cfg.Endpoint))
		if cfg.Insecure {
			eopts = append(eopts, otlpmetrichttp.WithInsecure())
		}
		metricExp, err := otlpmetrichttp.New(ctx, eopts...)
		if err != nil {
			return nil, fmt.Errorf("otel metric exporter: %w", err)
		}
		mopts = append(mopts, sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExp, sdkmetric.WithInterval(interval))))
	}
	provider := sdkmetric.NewMeterProvider(mopts...)
	p := &Pipeline{reader: reader, provider: provider, prev: map[string]uint64{}, tracing: cfg.Tracing}
	if err := p.instruments(provider.Meter(instrumentation)); err != nil {
		_ = provider.Shutdown(ctx)
		return nil, err
	}

	if !cfg.Tracing {
		p.tracer = noop.NewTracerProvider().Tracer(instrumentation)
		return p, nil
	}
	topts := []sdktrace.TracerProviderOption{sdktrace.WithResource(res)}
	if cfg.Endpoint != "" {
		var eopts []otlptracehttp.Option
		eopts = append(eopts, otlptracehttp.WithEndpoint(cfg.Endpoint))
		if cfg.Insecure {
			eopts = append(eopts, otlptracehttp.WithInsecure())
		}
		exp, err := otlptracehttp.New(ctx, eopts...)
		if err != nil {
			_ = provider.Shutdown(ctx)
			return nil, fmt.Errorf("otel trace exporter: %w", err)
		}
		topts = append(topts, sdktrace.WithBatcher(exp))
	}
	if cfg.SpanExporter != nil {
		topts = append(topts, sdktrace.WithSyncer(cfg.SpanExporter))
	}
	p.tracerP = sdktrace.NewTracerProvider(topts...)
	p.tracer = p.tracerP.Tracer(instrumentation)
	return p, nil
}

func (p *Pipeline) instruments(meter metric.Meter) error {
	var err error
	if p.ops, err = meter.Int64Counter("pulseforge.ops",
		metric.WithDescription("Run counters (engine counter table), by name.")); err != nil {
		return err
	}
	if p.latency, err = meter.Int64Histogram("pulseforge.latency",
		metric.WithDescription("Plan metric series values in nanoseconds."),
		metric.WithUnit("ns"),
		metric.WithExplicitBucketBoundaries(LatencyBoundsNanos()...),
	); err != nil {
		return err
	}
	if p.requests, err = meter.Int64Counter("pulseforge.requests",
		metric.WithDescription("Operations sent, by scenario, step, status and error class.")); err != nil {
		return err
	}
	if p.duration, err = meter.Float64Histogram("pulseforge.request.duration",
		metric.WithDescription("Intended-to-completed operation latency."),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(export.DurationBuckets...),
	); err != nil {
		return err
	}
	if p.phase, err = meter.Float64Histogram("pulseforge.request.phase",
		metric.WithDescription("Time an operation spent in each phase reported by the adapter (blocked, dns, connect, tls, sending, waiting, receiving, or protocol-specific)."),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(export.PhaseBuckets...),
	); err != nil {
		return err
	}
	if p.journeys, err = meter.Int64Counter("pulseforge.journeys",
		metric.WithDescription("Journeys by scenario and outcome.")); err != nil {
		return err
	}
	return nil
}

// Tracing reports whether spans are created and traceparent propagated.
func (p *Pipeline) Tracing() bool { return p != nil && p.tracing }

// Shutdown flushes providers. A second call is a no-op.
func (p *Pipeline) Shutdown(ctx context.Context) error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	if p.stop {
		p.mu.Unlock()
		return nil
	}
	p.stop = true
	p.mu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	var err error
	if p.provider != nil {
		err = p.provider.Shutdown(ctx)
	}
	if p.tracerP != nil {
		if e := p.tracerP.Shutdown(ctx); err == nil {
			err = e
		}
	}
	return err
}

// RecordCounters exports the delta of each counter since the previous call.
// The run calls it every export interval and once at the end.
func (p *Pipeline) RecordCounters(ctx context.Context, values map[string]uint64) {
	if p == nil || p.ops == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for name, v := range values {
		prev := p.prev[name]
		var delta uint64
		if v >= prev {
			delta = v - prev
		} else {
			delta = v
		}
		p.prev[name] = v
		if delta == 0 {
			continue
		}
		p.ops.Add(ctx, int64(delta), metric.WithAttributes(attribute.String("name", name)))
	}
}

// RecordLatency records one plan-metric sample in nanoseconds.
func (p *Pipeline) RecordLatency(ctx context.Context, series string, nanos int64) {
	if p == nil || p.latency == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if nanos < 0 {
		nanos = 0
	}
	p.latency.Record(ctx, nanos, metric.WithAttributes(attribute.String("series", series)))
}

// RecordOp counts one operation and, when latencyNanos >= 0, records its
// latency in seconds.
func (p *Pipeline) RecordOp(ctx context.Context, scenario, step, status, errClass string, latencyNanos int64) {
	if p == nil || p.requests == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	set := attribute.NewSet(
		attribute.String("scenario", scenario),
		attribute.String("step", step),
		attribute.String("status", status),
		attribute.String("error_class", errClass),
	)
	p.requests.Add(ctx, 1, metric.WithAttributeSet(set))
	if latencyNanos >= 0 {
		p.duration.Record(ctx, float64(latencyNanos)/1e9, metric.WithAttributes(
			attribute.String("scenario", scenario), attribute.String("step", step)))
	}
}

// RecordPhases records each phase of one operation in the
// pulseforge.request.phase histogram, in seconds, with the scenario, step
// and phase attributes.
func (p *Pipeline) RecordPhases(ctx context.Context, scenario, step string, phases *opmeta.PhaseSet) {
	if p == nil || p.phase == nil || phases == nil || phases.Empty() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sc, st := attribute.String("scenario", scenario), attribute.String("step", step)
	phases.Each(func(name string, nanos int64) {
		p.phase.Record(ctx, float64(nanos)/1e9, metric.WithAttributes(sc, st, attribute.String("phase", name)))
	})
}

// phaseAttrKeys are the span attribute keys of the canonical phases.
var phaseAttrKeys = func() []attribute.Key {
	out := make([]attribute.Key, len(opmeta.Phases))
	for i, name := range opmeta.Phases {
		out[i] = phaseAttrKey(name)
	}
	return out
}()

func phaseAttrKey(phase string) attribute.Key {
	return attribute.Key("pulseforge.phase." + phase + "_ms")
}

// PhaseAttrKey is the request span attribute of a phase:
// pulseforge.phase.<phase>_ms.
func PhaseAttrKey(phase string) attribute.Key {
	if i := opmeta.PhaseIndex(phase); i >= 0 {
		return phaseAttrKeys[i]
	}
	return phaseAttrKey(phase)
}

// PhaseAttributes are an outcome's phases as request span attributes,
// pulseforge.phase.<phase>_ms (float milliseconds). Invalid names are
// skipped, and at most opmeta.MaxPhaseNames are kept.
func PhaseAttributes(phasesNano map[string]int64) []attribute.KeyValue {
	if len(phasesNano) == 0 {
		return nil
	}
	ps := opmeta.PhasesFrom(phasesNano)
	out := make([]attribute.KeyValue, 0, len(phasesNano))
	ps.Each(func(name string, nanos int64) {
		out = append(out, PhaseAttrKey(name).Float64(float64(nanos)/1e6))
	})
	return out
}

// RecordJourney counts one journey outcome.
func (p *Pipeline) RecordJourney(ctx context.Context, scenario, outcome string) {
	if p == nil || p.journeys == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.journeys.Add(ctx, 1, metric.WithAttributes(attribute.String("scenario", scenario), attribute.String("outcome", outcome)))
}

// StartSession starts a journey span named name. The returned function
// ends the span. With tracing off it returns ctx unchanged.
func (p *Pipeline) StartSession(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, func()) {
	if ctx == nil {
		ctx = context.Background()
	}
	if p == nil || !p.tracing || p.tracer == nil {
		return ctx, func() {}
	}
	ctx, span := p.tracer.Start(ctx, name, oteltrace.WithSpanKind(oteltrace.SpanKindInternal), oteltrace.WithAttributes(attrs...))
	return ctx, func() { span.End() }
}

// RequestEnd finishes a request span with the op's status and any extra
// attributes (the op's phases).
type RequestEnd func(status, errClass string, ok bool, attrs ...attribute.KeyValue)

// StartRequest starts a client span for one adapter request, a child of
// the journey span in ctx. With tracing off it returns ctx unchanged.
func (p *Pipeline) StartRequest(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, RequestEnd) {
	if ctx == nil {
		ctx = context.Background()
	}
	if p == nil || !p.tracing || p.tracer == nil {
		return ctx, func(string, string, bool, ...attribute.KeyValue) {}
	}
	ctx, span := p.tracer.Start(ctx, name, oteltrace.WithSpanKind(oteltrace.SpanKindClient), oteltrace.WithAttributes(attrs...))
	return ctx, func(status, errClass string, ok bool, extra ...attribute.KeyValue) {
		if len(extra) > 0 {
			span.SetAttributes(extra...)
		}
		span.SetAttributes(attribute.String("pulseforge.status", status))
		if errClass != "" {
			span.SetAttributes(attribute.String("pulseforge.error_class", errClass))
		}
		if !ok {
			span.SetStatus(codes.Error, errClass)
		}
		span.End()
	}
}

// Collect reads metrics from the in-process reader.
func (p *Pipeline) Collect(ctx context.Context) (metricdata.ResourceMetrics, error) {
	if p == nil || p.reader == nil {
		return metricdata.ResourceMetrics{}, fmt.Errorf("otel: no reader")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var rm metricdata.ResourceMetrics
	if err := p.reader.Collect(ctx, &rm); err != nil {
		return metricdata.ResourceMetrics{}, err
	}
	return rm, nil
}

// Inject copies trace and sets traceparent from ctx when the map does not
// already carry one and ctx holds a valid span.
func Inject(trace map[string]string, ctx context.Context) map[string]string {
	out := make(map[string]string, len(trace)+1)
	maps.Copy(out, trace)
	if _, ok := out["traceparent"]; ok {
		return out
	}
	sc := oteltrace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return out
	}
	out["traceparent"] = fmt.Sprintf("00-%s-%s-%02x", sc.TraceID().String(), sc.SpanID().String(), byte(sc.TraceFlags()))
	if ts := sc.TraceState().String(); ts != "" {
		if _, ok := out["tracestate"]; !ok {
			out["tracestate"] = ts
		}
	}
	return out
}
