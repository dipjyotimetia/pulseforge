package ws

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/host"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

// A one-shot op whose server replies but never answers the close handshake
// must still return by its deadline. release runs the close handshake with
// the library's own 5s wait, ignoring ctx, so Execute returns seconds after
// the op's timeout; through the host that turns a completed exchange into a
// TIMEOUT and holds the executor and its credit meanwhile.
func TestOneShotReturnsByDeadlineWhenCloseUnanswered(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer c.CloseNow()
		_, msg, err := c.Read(context.Background())
		if err != nil {
			return
		}
		_ = c.Write(context.Background(), websocket.MessageText, msg)
		// Busy: never reads again, so the client's close frame is not
		// answered, but the TCP connection stays open.
		<-release
	}))
	defer srv.Close()
	defer close(release)

	a := New()
	if err := a.Prepare(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(map[string]string{"url": srv.URL, "message": "ping"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	out, err := a.Execute(ctx, "s", &adapterv0.Operation{OpId: 1, Kind: "websocket", Payload: payload})
	took := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
	if took > 2*time.Second {
		t.Fatalf("Execute returned %s after it started, past its 500ms deadline: the close handshake ignored ctx", took.Round(time.Millisecond))
	}
}

// Through the host, as a run sends it (no grace, deadline = step timeout),
// the same completed exchange is recorded as a TIMEOUT: the host stops
// waiting at the deadline while the adapter is still in its close wait.
func TestOneShotCompletedIsNotTimeoutThroughHost(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer c.CloseNow()
		_, msg, err := c.Read(context.Background())
		if err != nil {
			return
		}
		_ = c.Write(context.Background(), websocket.MessageText, msg)
		<-release
	}))
	defer srv.Close()
	defer close(release)

	clock := port.NewSystem()
	h := host.New(host.Options{Clock: clock})
	h.Register("websocket", New())
	p, err := h.Port("websocket")
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Prepare(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(map[string]string{"url": srv.URL, "message": "ping"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := p.Execute(context.Background(), port.ExecuteRequest{
		OpID: 1, Kind: "websocket", Payload: payload,
		DeadlineMono: clock.Mono() + int64(time.Second), Clock: clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("a reply that arrived well inside the 1s deadline recorded as %s (%s), latency %s",
			out.GetStatus(), out.GetErrorMessage(), time.Duration(out.GetCompletedMonoNano()-out.GetDispatchedMonoNano()).Round(time.Millisecond))
	}
}

// The close handshake that runs after a one-shot op still ends: the
// connection leaves the tracked set once the peer answers, and Shutdown
// waits for any close still running.
func TestOneShotCloseDoesNotLeakConnection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer c.CloseNow()
		_, msg, err := c.Read(context.Background())
		if err != nil {
			return
		}
		_ = c.Write(context.Background(), websocket.MessageText, msg)
		_, _, _ = c.Read(context.Background()) // answers the close frame
	}))
	defer srv.Close()

	a := New()
	if err := a.Prepare(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(map[string]string{"url": srv.URL, "message": "ping"})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		out, err := a.Execute(context.Background(), "s", &adapterv0.Operation{OpId: uint64(i + 1), Kind: "websocket", Payload: payload})
		if err != nil || out.GetStatus() != adapterv0.Status_OK {
			t.Fatalf("op %d: %v %s", i, err, out.GetErrorMessage())
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		a.mu.Lock()
		n := len(a.conns)
		a.mu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d one-shot connections still tracked after their close", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := a.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}
