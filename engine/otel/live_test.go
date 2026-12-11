package otel

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// With tracing off no span is started, so no traceparent reaches targets.
func TestTracingOffSendsNoTraceparent(t *testing.T) {
	p, err := NewPipeline(context.Background(), Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	sctx, end := p.StartSession(context.Background(), "journey")
	defer end()
	rctx, done := p.StartRequest(sctx, "GET /x")
	defer done("200", "", true)
	if got := Inject(nil, rctx); got["traceparent"] != "" {
		t.Fatalf("traceparent with tracing off: %q", got["traceparent"])
	}
}

// A request span is a child of the journey span, carries step, method, url
// template and status, and the injected traceparent names the request span.
func TestRequestSpanIsChildOfJourney(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	p, err := NewPipeline(context.Background(), Config{Tracing: true, SpanExporter: exp})
	if err != nil {
		t.Fatal(err)
	}
	sctx, endJourney := p.StartSession(context.Background(), "journey", attribute.String("pulseforge.scenario", "browse"))
	rctx, endReq := p.StartRequest(sctx, "GET /items/{id}",
		attribute.String("pulseforge.step", "get"),
		attribute.String("http.request.method", "GET"),
		attribute.String("url.template", "/items/{id}"))
	tp := Inject(nil, rctx)["traceparent"]
	endReq("503", "http_status", false)
	endJourney()
	spans := exp.GetSpans()
	defer p.Shutdown(context.Background())
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2", len(spans))
	}
	req, journey := spans[0], spans[1]
	if req.Parent.SpanID() != journey.SpanContext.SpanID() {
		t.Fatalf("request parent %s, journey %s", req.Parent.SpanID(), journey.SpanContext.SpanID())
	}
	if !strings.Contains(tp, req.SpanContext.SpanID().String()) {
		t.Fatalf("traceparent %q does not name the request span %s", tp, req.SpanContext.SpanID())
	}
	want := map[string]string{"pulseforge.step": "get", "http.request.method": "GET", "url.template": "/items/{id}", "pulseforge.status": "503"}
	for _, kv := range req.Attributes {
		if w, ok := want[string(kv.Key)]; ok && kv.Value.AsString() == w {
			delete(want, string(kv.Key))
		}
	}
	if len(want) > 0 {
		t.Fatalf("missing request attributes %v in %v", want, req.Attributes)
	}
	var scen bool
	for _, kv := range journey.Attributes {
		scen = scen || (kv.Key == "pulseforge.scenario" && kv.Value.AsString() == "browse")
	}
	if !scen {
		t.Fatalf("journey span lacks scenario attribute: %v", journey.Attributes)
	}
}

// Ops are counted and their latency lands in ms-scale buckets.
func TestRecordOpCounterAndHistogram(t *testing.T) {
	ctx := context.Background()
	p, err := NewPipeline(ctx, Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(ctx)
	p.RecordOp(ctx, "browse", "get", "200", "", int64(12*time.Millisecond))
	p.RecordOp(ctx, "browse", "get", "200", "", int64(40*time.Millisecond))
	rm, err := p.Collect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var count int64
	var hist *metricdata.HistogramDataPoint[float64]
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch m.Name {
			case "pulseforge.requests":
				for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
					count += dp.Value
				}
			case "pulseforge.request.duration":
				dps := m.Data.(metricdata.Histogram[float64]).DataPoints
				if len(dps) == 1 {
					hist = &dps[0]
				}
			}
		}
	}
	if count != 2 {
		t.Fatalf("requests = %d, want 2", count)
	}
	if hist == nil || hist.Count != 2 {
		t.Fatalf("duration histogram %+v", hist)
	}
	// 12ms and 40ms must fall in different buckets (old buckets were decades).
	nonEmpty := 0
	for _, c := range hist.BucketCounts {
		if c > 0 {
			nonEmpty++
		}
	}
	if nonEmpty != 2 {
		t.Fatalf("12ms and 40ms share a bucket: bounds %v counts %v", hist.Bounds, hist.BucketCounts)
	}
}

// Metrics reach the collector while the run is in progress, at the
// configured interval, not only at shutdown.
func TestMetricsExportedLiveAtInterval(t *testing.T) {
	var posts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.URL.Path == "/v1/metrics" {
			posts.Add(1)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	ctx := context.Background()
	p, err := NewPipeline(ctx, Config{Endpoint: strings.TrimPrefix(srv.URL, "http://"), Insecure: true, Interval: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(ctx)
	p.RecordOp(ctx, "s", "x", "200", "", 1)
	deadline := time.Now().Add(10 * time.Second)
	for posts.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if posts.Load() == 0 {
		t.Fatal("no OTLP metric export before shutdown")
	}
}
