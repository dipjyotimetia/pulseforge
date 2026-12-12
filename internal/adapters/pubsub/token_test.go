package pubsub

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Regression: the token cache held its mutex across the metadata request,
// so a caller whose context ended still waited for someone else's fetch,
// and the first caller's cancel failed the fetch for everyone. Callers now
// share one fetch and each waits only as long as its own context allows.
func TestMetadataTokenSharedRefresh(t *testing.T) {
	var calls atomic.Int32
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		<-release
		_, _ = io.WriteString(w, `{"access_token":"tok","expires_in":3600}`)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	token := metadataTokenFrom(srv.Client(), srv.URL, time.Now)

	// The first caller starts the fetch and gives up.
	first, cancelFirst := context.WithCancel(t.Context())
	firstErr := make(chan error, 1)
	go func() {
		_, err := token(first)
		firstErr <- err
	}()
	for calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	cancelFirst()
	select {
	case err := <-firstErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled caller = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a cancelled caller waited for the fetch")
	}

	// A caller with a short deadline returns at its deadline.
	short, cancelShort := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancelShort()
	start := time.Now()
	if _, err := token(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("short caller = %v", err)
	}
	if waited := time.Since(start); waited > time.Second {
		t.Fatalf("short caller waited %s for another caller's fetch", waited)
	}

	// The rest share the fetch still in flight.
	var wg sync.WaitGroup
	toks := make([]string, 10)
	errs := make([]error, 10)
	for i := range toks {
		wg.Go(func() { toks[i], errs[i] = token(t.Context()) })
	}
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()
	for i := range toks {
		if errs[i] != nil || toks[i] != "tok" {
			t.Fatalf("caller %d = %q, %v", i, toks[i], errs[i])
		}
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("%d metadata requests, want 1", n)
	}
}
