package ws

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/tlsconf/tlstest"
)

// sessionServer echoes every message; "burst" makes it send a, b, done.
// It records the X-Token header and counts closed connections.
type sessionServer struct {
	token  atomic.Value
	closed atomic.Int32
}

func (s *sessionServer) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.token.Store(r.Header.Get("X-Token"))
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"chat.v2"}})
		if err != nil {
			return
		}
		defer s.closed.Add(1)
		defer c.CloseNow()
		for {
			typ, msg, err := c.Read(context.Background())
			if err != nil {
				return
			}
			if string(msg) == "burst" {
				for _, m := range []string{"a", "b", "done"} {
					_ = c.Write(context.Background(), websocket.MessageText, []byte(m))
				}
				continue
			}
			if string(msg) == "silent" {
				continue
			}
			_ = c.Write(context.Background(), typ, msg)
		}
	}
}

func wsExec(t *testing.T, a *Adapter, ctx context.Context, session, kind string, payload map[string]any) *adapterv0.Outcome {
	t.Helper()
	raw, _ := json.Marshal(payload)
	out, err := a.Execute(ctx, session, &adapterv0.Operation{OpId: 1, Kind: kind, Payload: raw})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func mustOK(t *testing.T, out *adapterv0.Outcome) captured {
	t.Helper()
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s %s %s", out.GetStatus(), out.GetErrorClass(), out.GetErrorMessage())
	}
	var c captured
	if err := json.Unmarshal(out.GetCapturesJson(), &c); err != nil {
		t.Fatal(err)
	}
	return c
}

// Regression (A3): a session keeps one connection across connect, send,
// receive and close, with handshake and round-trip times reported apart.
func TestSessionLifecycle(t *testing.T) {
	srv := &sessionServer{}
	hs := httptest.NewServer(srv.handler())
	defer hs.Close()
	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	c := mustOK(t, wsExec(t, a, ctx, "vu1", KindConnect, map[string]any{
		"url": "ws" + strings.TrimPrefix(hs.URL, "http"), "headers": map[string]string{"X-Token": "t1"},
		"subprotocols": []string{"chat.v2"},
	}))
	if c.Subprotocol != "chat.v2" || srv.token.Load() != "t1" {
		t.Fatalf("subprotocol %q token %v", c.Subprotocol, srv.token.Load())
	}

	mustOK(t, wsExec(t, a, ctx, "vu1", KindSend, map[string]any{"message": "hello"}))
	out := wsExec(t, a, ctx, "vu1", KindReceive, map[string]any{})
	if c := mustOK(t, out); c.Body != "hello" {
		t.Fatalf("body %q", c.Body)
	}
	if _, ok := out.GetPhasesNano()["rtt"]; !ok {
		t.Fatalf("no rtt phase: %v", out.GetPhasesNano())
	}

	// Wait for a match, dropping messages before it.
	mustOK(t, wsExec(t, a, ctx, "vu1", KindSend, map[string]any{"body": "burst"}))
	if c := mustOK(t, wsExec(t, a, ctx, "vu1", KindReceive, map[string]any{"match": "done"})); c.Body != "done" || c.Count != 1 {
		t.Fatalf("match %+v", c)
	}
	// Wait for N messages.
	mustOK(t, wsExec(t, a, ctx, "vu1", KindSend, map[string]any{"message": "burst"}))
	if c := mustOK(t, wsExec(t, a, ctx, "vu1", KindReceive, map[string]any{"count": 3})); c.Count != 3 || c.Messages[0] != "a" || c.Body != "done" {
		t.Fatalf("count %+v", c)
	}

	// A receive that times out leaves the connection usable.
	tctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	mustOK(t, wsExec(t, a, ctx, "vu1", KindSend, map[string]any{"message": "silent"}))
	if out := wsExec(t, a, tctx, "vu1", KindReceive, map[string]any{}); out.GetStatus() != adapterv0.Status_TIMEOUT {
		t.Fatalf("receive timeout: %s", out.GetStatus())
	}
	cancel()
	bin := []byte{0xff, 0x01}
	mustOK(t, wsExec(t, a, ctx, "vu1", KindSend, map[string]any{"message_b64": base64.StdEncoding.EncodeToString(bin)}))
	if c := mustOK(t, wsExec(t, a, ctx, "vu1", KindReceive, map[string]any{})); c.BodyEncoding != "base64" || c.Body != base64.StdEncoding.EncodeToString(bin) {
		t.Fatalf("binary %+v", c)
	}

	// Sessions are separate: vu2 has no connection.
	if out := wsExec(t, a, ctx, "vu2", KindSend, map[string]any{"message": "x"}); out.GetErrorClass() != "no_connection" {
		t.Fatalf("vu2 send: %s %s", out.GetStatus(), out.GetErrorClass())
	}

	mustOK(t, wsExec(t, a, ctx, "vu1", KindClose, map[string]any{}))
	if out := wsExec(t, a, ctx, "vu1", KindSend, map[string]any{"message": "x"}); out.GetErrorClass() != "no_connection" {
		t.Fatalf("send after close: %s", out.GetErrorClass())
	}
	waitFor(t, func() bool { return srv.closed.Load() == 1 })

	// CloseSession closes what the journey left open.
	mustOK(t, wsExec(t, a, ctx, "vu3", KindConnect, map[string]any{"url": hs.URL}))
	if err := a.CloseSession(ctx, "vu3"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return srv.closed.Load() == 2 })
	if err := a.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

// Regression (A1): default_timeout bounds a receive whose step set none.
func TestReceiveDefaultTimeout(t *testing.T) {
	srv := &sessionServer{}
	hs := httptest.NewServer(srv.handler())
	defer hs.Close()
	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, map[string]string{"default_timeout": "100ms"}); err != nil {
		t.Fatal(err)
	}
	mustOK(t, wsExec(t, a, ctx, "s", KindConnect, map[string]any{"url": hs.URL}))
	if out := wsExec(t, a, ctx, "s", KindReceive, map[string]any{}); out.GetStatus() != adapterv0.Status_TIMEOUT {
		t.Fatalf("status %s", out.GetStatus())
	}
	_ = a.Shutdown(ctx)
}

// Regression (H8): wss:// with a private CA and a client certificate.
func TestWSSMutualTLS(t *testing.T) {
	pki := tlstest.New(t)
	srv := &sessionServer{}
	hs := httptest.NewUnstartedServer(srv.handler())
	hs.TLS = pki.ServerConfig(true)
	hs.StartTLS()
	defer hs.Close()
	url := "wss" + strings.TrimPrefix(hs.URL, "https")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a := New()
	if err := a.Prepare(ctx, nil, map[string]string{"tls.ca_file": pki.CAFile}); err != nil {
		t.Fatal(err)
	}
	if out := wsExec(t, a, ctx, "s", KindOneShot, map[string]any{"url": url, "message": "x"}); out.GetStatus() == adapterv0.Status_OK {
		t.Fatal("mTLS server accepted a client without a certificate")
	}
	if err := a.Prepare(ctx, nil, map[string]string{"tls.ca_file": pki.CAFile, "tls.cert_file": pki.ClientCert, "tls.key_file": pki.ClientKey}); err != nil {
		t.Fatal(err)
	}
	if c := mustOK(t, wsExec(t, a, ctx, "s", KindOneShot, map[string]any{"url": url, "message": "x"})); c.Body != "x" {
		t.Fatalf("body %q", c.Body)
	}
	_ = a.Shutdown(ctx)
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
