package export

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// Stop(ctx) is bounded by ctx: it cancels an in-flight periodic push
// instead of waiting out that push's own cfg.Timeout (10s by default), so
// against an endpoint that does not answer, a Stop with a 100ms deadline
// returns promptly and an interrupted run does not hang at exit.
func TestRemoteWriteStopIgnoresCtxDuringPeriodicPush(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{}, 16)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)

	w := StartRemoteWrite(NewRegistry("run", "w"), RemoteWriteConfig{URL: srv.URL, Interval: 10 * time.Millisecond, Timeout: 2 * time.Second})
	select {
	case <-entered: // a periodic push is now in flight
	case <-time.After(2 * time.Second):
		t.Fatal("no periodic push")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	w.Stop(ctx)
	if took := time.Since(start); took > time.Second {
		t.Fatalf("Stop with a 100ms ctx took %v: it waited out the in-flight periodic push's own timeout", took.Round(time.Millisecond))
	}
}
