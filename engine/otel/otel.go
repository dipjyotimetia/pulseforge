// Package otel exports recorder counters and session spans through OpenTelemetry.
// An empty endpoint keeps export inside the process so tests never dial a collector.
package otel

import (
	"context"
	"fmt"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	oteltrace "go.opentelemetry.io/otel/trace"
)

const instrumentation = "pulseforge"

// Config selects the service name and an optional OTLP HTTP endpoint.
type Config struct {
	ServiceName string
	Endpoint    string
	Insecure    bool
}

// Pipeline holds the meter, tracer, and in-process reader for one run.
type Pipeline struct {
	reader   *sdkmetric.ManualReader
	provider *sdkmetric.MeterProvider
	tracerP  *sdktrace.TracerProvider
	tracer   oteltrace.Tracer
	ops      metric.Int64Counter
	latency  metric.Int64Histogram

	mu   sync.Mutex
	prev map[string]uint64
	stop bool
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
	res, err := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceName(name)),
	)
	if err != nil {
		return nil, fmt.Errorf("otel resource: %w", err)
	}
	reader := sdkmetric.NewManualReader()
	mopts := []sdkmetric.Option{
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(reader),
	}
	var metricExp *otlpmetrichttp.Exporter
	if cfg.Endpoint != "" {
		var eopts []otlpmetrichttp.Option
		eopts = append(eopts, otlpmetrichttp.WithEndpoint(cfg.Endpoint))
		if cfg.Insecure {
			eopts = append(eopts, otlpmetrichttp.WithInsecure())
		}
		metricExp, err = otlpmetrichttp.New(ctx, eopts...)
		if err != nil {
			return nil, fmt.Errorf("otel metric exporter: %w", err)
		}
		mopts = append(mopts, sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExp)))
	}
	provider := sdkmetric.NewMeterProvider(mopts...)
	meter := provider.Meter(instrumentation)
	ops, err := meter.Int64Counter("pulseforge.ops")
	if err != nil {
		_ = provider.Shutdown(ctx)
		return nil, err
	}
	latency, err := meter.Int64Histogram("pulseforge.latency",
		metric.WithUnit("ns"),
		metric.WithExplicitBucketBoundaries(
			1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000,
			1_000_000_000, 10_000_000_000, 60_000_000_000,
		),
	)
	if err != nil {
		_ = provider.Shutdown(ctx)
		return nil, err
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
	tp := sdktrace.NewTracerProvider(topts...)
	return &Pipeline{
		reader:   reader,
		provider: provider,
		tracerP:  tp,
		tracer:   tp.Tracer(instrumentation),
		ops:      ops,
		latency:  latency,
		prev:     map[string]uint64{},
	}, nil
}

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

// RecordLatency records one latency sample in nanoseconds.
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

// StartSession starts a span named name. The returned function ends the span.
func (p *Pipeline) StartSession(ctx context.Context, name string) (context.Context, func()) {
	if ctx == nil {
		ctx = context.Background()
	}
	if p == nil || p.tracer == nil {
		return ctx, func() {}
	}
	ctx, span := p.tracer.Start(ctx, name)
	return ctx, func() { span.End() }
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
	for k, v := range trace {
		out[k] = v
	}
	if _, ok := out["traceparent"]; ok {
		return out
	}
	sc := oteltrace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return out
	}
	out["traceparent"] = fmt.Sprintf("00-%s-%s-%02x", sc.TraceID().String(), sc.SpanID().String(), byte(sc.TraceFlags()))
	return out
}
