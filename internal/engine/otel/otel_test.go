package otel

import (
	"context"
	"regexp"
	"testing"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestCounterDelta(t *testing.T) {
	ctx := context.Background()
	p, err := NewPipeline(ctx, Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })

	p.RecordCounters(ctx, map[string]uint64{"ops.completed": 3})
	p.RecordCounters(ctx, map[string]uint64{"ops.completed": 3})
	rm, err := p.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sum := counterSum(t, rm, "ops.completed")
	if sum != 3 {
		t.Fatalf("counter sum %d, want 3 (second call is a zero delta)", sum)
	}
}

func TestLatencyHistogram(t *testing.T) {
	ctx := context.Background()
	p, err := NewPipeline(ctx, Config{ServiceName: "pulseforge-test"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	p.RecordLatency(ctx, "scheduler_lag_nano", 1500)
	rm, err := p.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !hasHistogram(rm, "scheduler_lag_nano") {
		t.Fatalf("histogram series missing: %#v", rm)
	}
}

func TestTraceparent(t *testing.T) {
	ctx := context.Background()
	p, err := NewPipeline(ctx, Config{Tracing: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
		if err := p.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	sctx, end := p.StartSession(ctx, "session")
	defer end()
	got := Inject(nil, sctx)
	re := regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`)
	if !re.MatchString(got["traceparent"]) {
		t.Fatalf("traceparent %q", got["traceparent"])
	}
	kept := Inject(map[string]string{"traceparent": "keep"}, sctx)
	if kept["traceparent"] != "keep" {
		t.Fatalf("overwrote traceparent: %q", kept["traceparent"])
	}
	plain := Inject(map[string]string{"a": "b"}, context.Background())
	if plain["a"] != "b" || len(plain) != 1 {
		t.Fatalf("background inject %#v", plain)
	}
}

func counterSum(t *testing.T, rm metricdata.ResourceMetrics, name string) int64 {
	t.Helper()
	var sum int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "pulseforge.ops" {
				continue
			}
			data, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("ops data %T", m.Data)
			}
			for _, dp := range data.DataPoints {
				if dp.Attributes.Len() == 0 {
					continue
				}
				kv, _ := dp.Attributes.Get(0)
				if kv.Key == "name" && kv.Value.AsString() == name {
					sum += dp.Value
				}
			}
		}
	}
	return sum
}

func hasHistogram(rm metricdata.ResourceMetrics, series string) bool {
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "pulseforge.latency" {
				continue
			}
			h, ok := m.Data.(metricdata.Histogram[int64])
			if !ok {
				return false
			}
			for _, dp := range h.DataPoints {
				kv, _ := dp.Attributes.Get(0)
				if kv.Key == "series" && kv.Value.AsString() == series && dp.Count > 0 {
					return true
				}
			}
		}
	}
	return false
}
