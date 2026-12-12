package controller

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
)

// A worker configured for TLS never sends its bearer token in cleartext,
// even when --controller is an explicit http:// URL: RunWorker refuses the
// address at startup, and the client refuses the request.
func TestWorkerTLSConfigNeverSendsTokenOverHTTP(t *testing.T) {
	var (
		mu   sync.Mutex
		seen []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if r.TLS == nil {
			seen = append(seen, r.Proto+" "+r.Header.Get("Authorization"))
		}
		mu.Unlock()
		http.Error(w, "no", http.StatusBadRequest)
	}))
	defer srv.Close()

	client, closeIdle := newWorkerClient(srv.URL, &tls.Config{MinVersion: tls.VersionTLS12}, nil)
	defer closeIdle()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ctx = withToken(ctx, "join:nonce|demo|1797000000:"+"ab")
	_, _ = client.Register(ctx, &workerv0.RegisterRequest{RunId: "demo", WorkerInstanceId: "w1"})
	err := RunWorker(ctx, WorkerConfig{Addr: srv.URL, Plan: testPlan("demo", int64(time.Minute), 1), Token: "join:nonce|demo|1797000000:ab", TLS: &tls.Config{MinVersion: tls.VersionTLS12}})
	if err == nil || !strings.Contains(err.Error(), "http://") {
		t.Fatalf("RunWorker with TLS and an http:// controller: %v, want a startup error", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seen) > 0 {
		t.Fatalf("worker configured for TLS sent its bearer token over plaintext: %q", seen)
	}
}
