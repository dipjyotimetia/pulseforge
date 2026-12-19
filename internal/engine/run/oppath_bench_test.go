package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	httpadapter "github.com/dipjyotimetia/typhon/internal/adapters/http"
	"github.com/dipjyotimetia/typhon/internal/engine/host"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// BenchmarkOpPath is one HTTP op through the engine's path (marking port,
// host, HTTP adapter) against a local server, as an executor runs it: a
// deadlined context, the rendered JSON payload, the idempotency key.
// Compare with BenchmarkBareHTTP for the engine's own cost per request.
func BenchmarkOpPath(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"ok":true}`)) }))
	defer srv.Close()
	clock := port.NewSystem()
	h := host.New(host.Options{Clock: clock})
	ad := httpadapter.New()
	ad.SetClock(clock)
	registerBenchHTTP(h, ad)
	p, err := h.Port("http")
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	if err := p.Prepare(ctx, nil, map[string]string{"allow_hosts": "127.0.0.1", "lab": "true", "captures": "on_rules"}); err != nil {
		b.Fatal(err)
	}
	m := newMarkingPort("run-1", map[string]port.AdapterPort{"http": p}, nil)
	payload := []byte(`{"url":"` + srv.URL + `/api/products/1","method":"GET","headers":{"Authorization":"Bearer tok_1"}}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		cctx = opmeta.With(cctx, &opmeta.Op{})
		out, err := m.Execute(cctx, port.ExecuteRequest{SessionKey: "s", OpID: uint64(i + 1), Kind: "get", Payload: payload, DeadlineMono: clock.Mono() + int64(10*time.Second), Clock: clock})
		cancel()
		if err != nil || out.GetNativeCode() != 200 {
			b.Fatalf("out %v err %v", out, err)
		}
	}
}

// BenchmarkBareHTTP is the same request with net/http alone.
func BenchmarkBareHTTP(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"ok":true}`)) }))
	defer srv.Close()
	c := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}}
	b.ReportAllocs()
	for b.Loop() {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/products/1", nil)
		req.Header.Set("Authorization", "Bearer tok_1")
		resp, err := c.Do(req)
		if err != nil {
			b.Fatal(err)
		}
		buf := make([]byte, 64)
		_, _ = resp.Body.Read(buf)
		_ = resp.Body.Close()
	}
}
