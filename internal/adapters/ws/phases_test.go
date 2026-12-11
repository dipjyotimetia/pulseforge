package ws

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
)

var handshakePhases = []string{"blocked", "dns", "connect", "tls", "sending", "waiting", "receiving"}

const slowEcho = 40 * time.Millisecond

// slowServer echoes each message slowEcho after it arrives; "silent" gets
// no answer.
func slowServer(t *testing.T) string {
	t.Helper()
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		for {
			typ, msg, err := c.Read(context.Background())
			if err != nil {
				return
			}
			if string(msg) == "silent" {
				continue
			}
			time.Sleep(slowEcho)
			_ = c.Write(context.Background(), typ, msg)
		}
	}))
	t.Cleanup(hs.Close)
	return "ws" + strings.TrimPrefix(hs.URL, "http")
}

// measured runs one op with an opmeta.Op attached and returns the outcome
// and the bytes it reported.
func measured(t *testing.T, a *Adapter, ctx context.Context, kind string, payload map[string]any) (*adapterv0.Outcome, int64, int64) {
	t.Helper()
	raw, _ := json.Marshal(payload)
	op := &opmeta.Op{}
	out, err := a.Execute(opmeta.With(ctx, op), "vu", &adapterv0.Operation{OpId: 1, Kind: kind, Payload: raw})
	if err != nil {
		t.Fatal(err)
	}
	s, r := op.Bytes()
	return out, s, r
}

// checkPhases checks out carries exactly names, none negative, adding up to
// no more than the op's duration (extra, if set, is left out of the sum and
// the count).
func checkPhases(t *testing.T, out *adapterv0.Outcome, names []string, extra string) map[string]int64 {
	t.Helper()
	ph := out.GetPhasesNano()
	n := len(ph)
	if _, ok := ph[extra]; ok && extra != "" {
		n--
	}
	if n != len(names) {
		t.Fatalf("phases %v, want %v", ph, names)
	}
	var sum int64
	for _, k := range names {
		v, ok := ph[k]
		if !ok || v < 0 {
			t.Fatalf("phase %s = %d (present %v)", k, v, ok)
		}
		sum += v
	}
	if total := out.GetCompletedMonoNano() - out.GetDispatchedMonoNano(); sum > total {
		t.Fatalf("phases sum %d > op duration %d: %v", sum, total, ph)
	}
	return ph
}

func TestSessionPhasesAndBytes(t *testing.T) {
	url := strings.Replace(slowServer(t), "127.0.0.1", "localhost", 1)
	a := New()
	if err := a.Prepare(t.Context(), nil, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Shutdown(context.Background()) })

	out, sent, recv := measured(t, a, t.Context(), KindConnect, map[string]any{"url": url})
	mustOK(t, out)
	ph := checkPhases(t, out, handshakePhases, "")
	t.Logf("connect phases %v bytes sent=%d recv=%d", ph, sent, recv)
	if ph["dns"] <= 0 || ph["connect"] <= 0 || ph["waiting"] <= 0 || ph["tls"] != 0 {
		t.Fatalf("handshake to localhost over ws://: %v", ph)
	}
	// The upgrade request and the 101 response heads.
	if sent < int64(len("GET / HTTP/1.1\r\nSec-WebSocket-Key: ")) || recv < int64(len("HTTP/1.1 101 Switching Protocols\r\n")) {
		t.Fatalf("handshake bytes sent=%d recv=%d", sent, recv)
	}

	out, sent, recv = measured(t, a, t.Context(), KindSend, map[string]any{"message": "hello"})
	mustOK(t, out)
	if ph := checkPhases(t, out, []string{"sending"}, ""); ph["sending"] <= 0 {
		t.Fatalf("send phases %v", ph)
	}
	if sent != int64(len("hello")) || recv != 0 {
		t.Fatalf("send bytes sent=%d recv=%d", sent, recv)
	}

	out, sent, recv = measured(t, a, t.Context(), KindReceive, map[string]any{})
	mustOK(t, out)
	ph = checkPhases(t, out, []string{"waiting", "receiving"}, "rtt")
	t.Logf("receive phases %v", ph)
	if ph["waiting"] < int64(slowEcho)*3/4 || ph["rtt"] < ph["waiting"] {
		t.Fatalf("receive phases %v: waiting below the server's %v", ph, slowEcho)
	}
	if sent != 0 || recv != int64(len("hello")) {
		t.Fatalf("receive bytes sent=%d recv=%d", sent, recv)
	}

	// A reply already queued when the op begins: no waiting inside the op,
	// though the round trip is still reported.
	mustOK(t, wsExec(t, a, t.Context(), "vu", KindSend, map[string]any{"message": "early"}))
	time.Sleep(2 * slowEcho)
	out = wsExec(t, a, t.Context(), "vu", KindReceive, map[string]any{})
	mustOK(t, out)
	ph = checkPhases(t, out, []string{"waiting", "receiving"}, "rtt")
	if ph["waiting"] != 0 || ph["receiving"] != 0 || ph["rtt"] < int64(slowEcho) {
		t.Fatalf("queued reply: %v", ph)
	}

	// No reply: the op waits until its deadline.
	mustOK(t, wsExec(t, a, t.Context(), "vu", KindSend, map[string]any{"message": "silent"}))
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	out = wsExec(t, a, ctx, "vu", KindReceive, map[string]any{})
	if out.GetStatus() != adapterv0.Status_TIMEOUT {
		t.Fatalf("status %s", out.GetStatus())
	}
	if ph := checkPhases(t, out, []string{"waiting", "receiving"}, ""); ph["waiting"] < int64(80*time.Millisecond) {
		t.Fatalf("timed out receive: %v", ph)
	}
}

func TestOneShotPhasesAndBytes(t *testing.T) {
	url := slowServer(t)
	a := New()
	if err := a.Prepare(t.Context(), nil, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Shutdown(context.Background()) })
	out, sent, recv := measured(t, a, t.Context(), KindOneShot, map[string]any{"url": url, "message": "ping"})
	mustOK(t, out)
	ph := checkPhases(t, out, handshakePhases, "")
	t.Logf("one-shot phases %v bytes sent=%d recv=%d", ph, sent, recv)
	// waiting holds the 101 and the echo's delay.
	if ph["connect"] <= 0 || ph["waiting"] < int64(slowEcho) || ph["dns"] != 0 {
		t.Fatalf("one-shot phases %v", ph)
	}
	if sent < int64(len("GET / HTTP/1.1\r\n")+len("ping")) || recv < int64(len("HTTP/1.1 101 Switching Protocols\r\n")+len("ping")) {
		t.Fatalf("one-shot bytes sent=%d recv=%d", sent, recv)
	}
	if fb := out.GetFirstByteMonoNano(); fb < out.GetDispatchedMonoNano() || fb > out.GetCompletedMonoNano() {
		t.Fatalf("first byte %d outside the op", fb)
	}

	// A refused handshake carries what was measured and every phase.
	out, _, _ = measured(t, a, t.Context(), KindOneShot, map[string]any{"url": "ws://127.0.0.1:1/", "message": "x"})
	if out.GetStatus() == adapterv0.Status_OK {
		t.Fatal("dial to port 1 succeeded")
	}
	if ph := checkPhases(t, out, handshakePhases, ""); ph["sending"] != 0 || ph["waiting"] != 0 {
		t.Fatalf("refused: %v", ph)
	}
}
