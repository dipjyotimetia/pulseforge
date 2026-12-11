package otel

import (
	"context"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestPhaseAttributes(t *testing.T) {
	attrs := PhaseAttributes(map[string]int64{"dns": 1_500_000, "waiting": 0, "handshake": 250_000, "Bad": 1})
	got := map[string]float64{}
	for _, kv := range attrs {
		got[string(kv.Key)] = kv.Value.AsFloat64()
	}
	want := map[string]float64{"pulseforge.phase.dns_ms": 1.5, "pulseforge.phase.waiting_ms": 0, "pulseforge.phase.handshake_ms": 0.25}
	if len(got) != len(want) {
		t.Fatalf("attrs %v, want %v", got, want)
	}
	for k, v := range want {
		if g, ok := got[k]; !ok || g != v {
			t.Errorf("%s = %v (present %v), want %v", k, g, ok, v)
		}
	}
	if PhaseAttributes(nil) != nil {
		t.Fatal("no phases should give no attributes")
	}
}

func TestRequestSpanCarriesPhases(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	p, err := NewPipeline(context.Background(), Config{Tracing: true, SpanExporter: exp})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	_, end := p.StartRequest(context.Background(), "GET /x")
	end("200", "", true, PhaseAttributes(map[string]int64{"connect": 2_000_000})...)
	spans := exp.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("spans %d", len(spans))
	}
	var found bool
	for _, kv := range spans[0].Attributes {
		if kv.Key == "pulseforge.phase.connect_ms" && kv.Value.Type() == attribute.FLOAT64 && kv.Value.AsFloat64() == 2 {
			found = true
		}
	}
	if !found {
		t.Fatalf("span lacks pulseforge.phase.connect_ms: %v", spans[0].Attributes)
	}
}

func TestRecordPhasesHistogram(t *testing.T) {
	p, err := NewPipeline(context.Background(), Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	ph := opmeta.PhasesFrom(map[string]int64{"dns": int64(3 * time.Millisecond), "waiting": int64(time.Millisecond)})
	p.RecordPhases(context.Background(), "browse", "get", &ph)
	p.RecordPhases(context.Background(), "browse", "get", &ph)
	p.RecordPhases(context.Background(), "browse", "get", nil)
	rm, err := p.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]uint64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "pulseforge.request.phase" {
				continue
			}
			if m.Unit != "s" {
				t.Fatalf("unit %q", m.Unit)
			}
			for _, dp := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				sc, _ := dp.Attributes.Value("scenario")
				st, _ := dp.Attributes.Value("step")
				ph, _ := dp.Attributes.Value("phase")
				if sc.AsString() != "browse" || st.AsString() != "get" {
					t.Fatalf("attributes %v", dp.Attributes)
				}
				counts[ph.AsString()] = dp.Count
				if ph.AsString() == "dns" && (dp.Sum < 0.0059 || dp.Sum > 0.0061) {
					t.Fatalf("dns sum %v", dp.Sum)
				}
			}
		}
	}
	if len(counts) != 2 || counts["dns"] != 2 || counts["waiting"] != 2 {
		t.Fatalf("phase counts %v", counts)
	}
}
