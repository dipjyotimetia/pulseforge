package cli

import (
	"slices"
	"testing"
	"time"
)

func TestLocalOTelWorkerArgs(t *testing.T) {
	if got := (&localOTel{traces: true, metrics: true}).workerArgs(); got != nil {
		t.Fatalf("no endpoint: %v", got)
	}
	o := localOTel{endpoint: "collector:4318", insecure: true, traces: true, metrics: false, interval: 2 * time.Second}
	want := []string{"--otel-endpoint", "collector:4318", "--otel-traces=true", "--otel-metrics=false", "--otel-interval", "2s", "--otel-insecure"}
	if got := o.workerArgs(); !slices.Equal(got, want) {
		t.Fatalf("args %v, want %v", got, want)
	}
	// Every flag handed over is one the worker accepts.
	w := newWorker()
	if err := w.ParseFlags(want); err != nil {
		t.Fatalf("worker refuses the handed-over flags: %v", err)
	}
	if v, _ := w.Flags().GetString("otel-endpoint"); v != "collector:4318" {
		t.Fatalf("worker otel-endpoint %q", v)
	}
}

func TestObserveOTelMetricsFlag(t *testing.T) {
	var f observeFlags
	f.otelTraces, f.otelMetrics = true, false
	o, err := f.observe("collector:4318")
	if err != nil {
		t.Fatal(err)
	}
	if !o.Tracing || !o.OTELNoMetrics {
		t.Fatalf("observe %+v", o)
	}
	f.otelMetrics = true
	if o, _ := f.observe("collector:4318"); o.OTELNoMetrics {
		t.Fatal("metrics off by default")
	}
}
