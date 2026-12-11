package httpadapter

import (
	"context"
	nethttp "net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

// The adapter must not cap requests in flight per host: 200 concurrent
// requests to a 150ms server all reach it at once.
func TestNoPerHostConnectionCap(t *testing.T) {
	var cur, peak atomic.Int64
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		n := cur.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(150 * time.Millisecond)
		cur.Add(-1)
	}))
	defer srv.Close()
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": hostOf(t, srv.URL)}); err != nil {
		t.Fatal(err)
	}
	const n = 200
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL})
			if out.GetStatus() != adapterv0.Status_OK {
				t.Errorf("status %s", out.GetStatus())
			}
		}()
	}
	wg.Wait()
	if p := peak.Load(); p < n*9/10 {
		t.Fatalf("server saw at most %d of %d requests at once", p, n)
	}
	if el := time.Since(start); el > time.Second {
		t.Fatalf("200 parallel 150ms requests took %s", el)
	}
}
