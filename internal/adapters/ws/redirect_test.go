package ws

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/coder/websocket"
)

type recordingRT struct {
	next  http.RoundTripper
	mu    sync.Mutex
	hosts []string
}

func (r *recordingRT) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	r.hosts = append(r.hosts, req.URL.Hostname())
	r.mu.Unlock()
	if req.URL.Hostname() == "10.255.255.1" {
		// Never really dial the internal address from a test.
		return nil, errors.New("recorded, not dialled")
	}
	return r.next.RoundTrip(req)
}

// A handshake answered with a redirect must not be followed to a host the
// allowlist does not name: the HTTP adapter vets every redirect hop
// (checkRedirect), the WebSocket adapter vets only the first URL.
func TestHandshakeRedirectToNonAllowlistedHostRefused(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://10.255.255.1:81/internal-admin", http.StatusFound)
	}))
	defer srv.Close()

	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "allowed.example"}); err != nil {
		t.Fatal(err)
	}
	rec := &recordingRT{next: a.dial.Transport}
	a.dial.Transport = rec

	_, _, err := a.open(context.Background(), requestPayload{URL: "ws" + srv.URL[len("http"):]}, nil)
	if err == nil {
		t.Fatal("dial unexpectedly succeeded")
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, h := range rec.hosts {
		if h == "10.255.255.1" {
			t.Fatalf("handshake followed a redirect to non-allowlisted host 10.255.255.1 (hops: %v; err: %v)", rec.hosts, err)
		}
	}
}

// A redirect to an allowed host is still followed.
func TestHandshakeRedirectToAllowedHostFollowed(t *testing.T) {
	ws := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		_ = c.CloseNow()
	}))
	defer ws.Close()
	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, ws.URL, http.StatusFound)
	}))
	defer redir.Close()

	a := New()
	if err := a.Prepare(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	c, _, err := a.open(context.Background(), requestPayload{URL: "ws" + redir.URL[len("http"):]}, nil)
	if err != nil {
		t.Fatalf("redirect to a loopback host refused: %v", err)
	}
	_ = c.CloseNow()
}
