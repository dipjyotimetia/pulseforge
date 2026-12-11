package cli

import (
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/export"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
	"github.com/dipjyotimetia/pulseforge/internal/engine/summary"
	"github.com/spf13/cobra"
)

// observeFlags are the run command's observability outputs (see
// docs/observability.md). The worker command registers the subset that
// applies to a shard.
type observeFlags struct {
	linger       time.Duration
	rwURL        string
	rwHeaders    []string
	rwInterval   time.Duration
	otelInterval time.Duration
	otelTraces   bool
	otelMetrics  bool
	outRequests  string
	sampleRate   float64
	junit        string
}

// register adds the flags. full is false for the worker, which has no
// JUnit output (the controller judges the fleet); the worker registers its
// own --otel-endpoint and --otel-insecure.
func (f *observeFlags) register(cmd *cobra.Command, lingerDefault time.Duration, full bool) {
	fs := cmd.Flags()
	fs.DurationVar(&f.linger, "metrics-linger", lingerDefault, "keep /metrics serving this long after the run ends, so a scraper gets the final values")
	fs.StringVar(&f.rwURL, "prom-remote-write", "", "push metrics to this Prometheus remote-write URL during the run, with a final push at the end")
	fs.StringArrayVar(&f.rwHeaders, "prom-remote-write-header", nil, "extra remote-write request header Name=value (repeatable), e.g. Authorization=Bearer ...")
	fs.DurationVar(&f.rwInterval, "prom-remote-write-interval", export.DefaultRemoteWriteInterval, "remote-write push interval")
	fs.StringVar(&f.outRequests, "out-requests", "", "write one row per request to FILE.csv or FILE.jsonl (ts, scenario, step, vu, status, error_class, latency_ms, bytes_sent, bytes_recv, worker)")
	fs.Float64Var(&f.sampleRate, "sample-rate", 1, "fraction of requests --out-requests keeps (0..1)")
	fs.DurationVar(&f.otelInterval, "otel-interval", 5*time.Second, "OTLP metric export interval")
	fs.BoolVar(&f.otelTraces, "otel-traces", true, "with --otel-endpoint: export journey and request spans and send W3C traceparent on requests")
	fs.BoolVar(&f.otelMetrics, "otel-metrics", true, "with --otel-endpoint: also push metrics over OTLP (false sends only spans, for a trace backend such as Jaeger or Tempo)")
	if full {
		fs.StringVar(&f.junit, "junit", "", "write the thresholds and validity signals as JUnit XML to FILE")
	}
}

// observe builds the run's Observe settings. otelEndpoint turns tracing on
// (unless --otel-traces=false).
func (f *observeFlags) observe(otelEndpoint string) (run.Observe, error) {
	o := run.Observe{
		Version:       version(),
		MetricsLinger: f.linger,
		OTELInterval:  f.otelInterval,
		Tracing:       otelEndpoint != "" && f.otelTraces,
		OTELNoMetrics: !f.otelMetrics,
		OutRequests:   f.outRequests,
		SampleRate:    f.sampleRate,
	}
	if f.linger < 0 {
		return o, errors.New("--metrics-linger must not be negative")
	}
	if f.sampleRate < 0 || f.sampleRate > 1 {
		return o, fmt.Errorf("--sample-rate %g: must be between 0 and 1", f.sampleRate)
	}
	if f.rwURL != "" {
		h, err := export.ParseHeaders(f.rwHeaders)
		if err != nil {
			return o, err
		}
		o.RemoteWrite = &export.RemoteWriteConfig{URL: f.rwURL, Headers: h, Interval: f.rwInterval}
	} else if len(f.rwHeaders) > 0 {
		return o, errors.New("--prom-remote-write-header needs --prom-remote-write")
	}
	return o, nil
}

// after writes the JUnit report and holds the process while /metrics
// lingers (or until the command is cancelled).
func (f *observeFlags) after(cmd *cobra.Command, s run.Summary, status io.Writer) error {
	if f.junit != "" && s.BundleDir != "" {
		sum, err := summary.FromEvidenceDir(s.BundleDir)
		if err != nil {
			return fmt.Errorf("--junit: %w", err)
		}
		if err := summary.WriteJUnit(f.junit, sum); err != nil {
			return fmt.Errorf("--junit: %w", err)
		}
	}
	if s.MetricsDone != nil && f.linger > 0 {
		select {
		case <-s.MetricsDone:
		default:
			fmt.Fprintf(status, "metrics: serving for %s more (--metrics-linger)\n", f.linger)
			select {
			case <-s.MetricsDone:
			case <-cmd.Context().Done():
			}
		}
	}
	return nil
}
