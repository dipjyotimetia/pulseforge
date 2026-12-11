package httpadapter

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
)

// Canonical phase names, as the adapter reports them.
const (
	phBlocked   = "blocked"
	phDNS       = "dns"
	phConnect   = "connect"
	phTLS       = "tls"
	phSending   = "sending"
	phWaiting   = "waiting"
	phReceiving = "receiving"
)

var canonical = []string{phBlocked, phDNS, phConnect, phTLS, phSending, phWaiting, phReceiving}

// phaseSum checks the op's phases are the seven canonical ones and do not
// add up to more than the op's own duration.
func phaseSum(t *testing.T, out *adapterv0.Outcome) int64 {
	t.Helper()
	ph := out.GetPhasesNano()
	if len(ph) != len(canonical) {
		t.Fatalf("phases %v: want the %d canonical names", ph, len(canonical))
	}
	var sum int64
	for _, k := range canonical {
		v, ok := ph[k]
		if !ok || v < 0 {
			t.Fatalf("phase %s = %d (present %v)", k, v, ok)
		}
		sum += v
	}
	if total := out.GetCompletedMonoNano() - out.GetDispatchedMonoNano(); sum > total {
		t.Fatalf("phases sum %d > op duration %d: %v", sum, total, ph)
	}
	return sum
}

func TestPhasesNewThenReusedConnection(t *testing.T) {
	const think, trickle = 30 * time.Millisecond, 30 * time.Millisecond
	const receiveSlack = 5 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(think)
		_, _ = w.Write([]byte("head"))
		w.(http.Flusher).Flush()
		time.Sleep(trickle)
		_, _ = w.Write([]byte("tail"))
	}))
	t.Cleanup(srv.Close)
	a := New()
	// localhost so that the first request looks the name up.
	prep(t, a, map[string]string{"allow_hosts": "localhost"})
	u := strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)

	first := mustExec(t, a, "", "get", map[string]any{"url": u})
	if first.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s %s", first.GetStatus(), first.GetErrorMessage())
	}
	phaseSum(t, first)
	ph := first.GetPhasesNano()
	if ph[phDNS] <= 0 || ph[phConnect] <= 0 || ph[phSending] <= 0 {
		t.Fatalf("new connection: %v", ph)
	}
	if ph[phTLS] != 0 {
		t.Fatalf("plain http has no tls: %v", ph)
	}
	// waiting cannot be shorter than think: the request leaves before the
	// server starts sleeping. receiving can be a little shorter than
	// trickle when the head reaches the client late (a busy -race run), so
	// it gets a few milliseconds of slack.
	if ph[phWaiting] < int64(think) || ph[phReceiving] < int64(trickle-receiveSlack) {
		t.Fatalf("waiting/receiving below the server's delays: %v", ph)
	}

	again := mustExec(t, a, "", "get", map[string]any{"url": u})
	phaseSum(t, again)
	ph = again.GetPhasesNano()
	if ph[phDNS] != 0 || ph[phConnect] != 0 || ph[phTLS] != 0 {
		t.Fatalf("reused connection (cached name) still has setup phases: %v", ph)
	}
	if ph[phWaiting] < int64(think) || ph[phReceiving] < int64(trickle) {
		t.Fatalf("reused: %v", ph)
	}
}

func TestPhasesTLS(t *testing.T) {
	for _, h2 := range []string{"true", "false"} {
		t.Run("http2="+h2, func(t *testing.T) {
			srv, pki := tlsServer(t, false, func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte("ok"))
			})
			a := New()
			prep(t, a, map[string]string{"allow_hosts": "127.0.0.1", "tls.ca_file": pki.CAFile, "http2": h2})
			out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL})
			if out.GetStatus() != adapterv0.Status_OK {
				t.Fatalf("status %s %s", out.GetStatus(), out.GetErrorMessage())
			}
			phaseSum(t, out)
			if ph := out.GetPhasesNano(); ph[phTLS] <= 0 || ph[phConnect] <= 0 || ph[phDNS] != 0 {
				t.Fatalf("new TLS connection to an IP: %v", ph)
			}
			out = mustExec(t, a, "", "get", map[string]any{"url": srv.URL})
			phaseSum(t, out)
			if ph := out.GetPhasesNano(); ph[phTLS] != 0 || ph[phConnect] != 0 {
				t.Fatalf("reused TLS connection: %v", ph)
			}
		})
	}
}

// Redirects are one op: phases are summed over the hops and bytes count
// every request and response.
func TestPhasesAndBytesSummedOverRedirects(t *testing.T) {
	const hopDelay = 25 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(hopDelay)
		if r.URL.Path == "/land" {
			_, _ = w.Write([]byte("landed"))
			return
		}
		http.Redirect(w, r, "/land", http.StatusFound)
	}))
	t.Cleanup(srv.Close)
	a := New()
	prep(t, a, map[string]string{"allow_hosts": "127.0.0.1"})

	exec := func(path string) (*adapterv0.Outcome, int64, int64) {
		op := &opmeta.Op{}
		raw, _ := json.Marshal(map[string]any{"url": srv.URL + path})
		out, err := a.Execute(opmeta.With(t.Context(), op), "", &adapterv0.Operation{OpId: 1, Kind: "get", Payload: raw})
		if err != nil || out.GetStatus() != adapterv0.Status_OK {
			t.Fatalf("%s: %v %s", path, err, out.GetErrorMessage())
		}
		s, r := op.Bytes()
		return out, s, r
	}
	direct, dSent, dRecv := exec("/land")
	redirected, rSent, rRecv := exec("/start")
	phaseSum(t, direct)
	phaseSum(t, redirected)
	if w := redirected.GetPhasesNano()[phWaiting]; w < 2*int64(hopDelay) {
		t.Fatalf("waiting %d over two hops of %v each: not summed", w, hopDelay)
	}
	if w := direct.GetPhasesNano()[phWaiting]; w >= 2*int64(hopDelay) {
		t.Fatalf("direct waiting %d", w)
	}
	if rSent <= dSent || rRecv <= dRecv {
		t.Fatalf("redirect bytes sent=%d recv=%d, direct sent=%d recv=%d: hops not counted", rSent, rRecv, dSent, dRecv)
	}
}

func TestPhasesOnFailure(t *testing.T) {
	// A server that reads the request and never answers.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				_, _ = http.ReadRequest(bufio.NewReader(c))
				time.Sleep(2 * time.Second)
				_ = c.Close()
			}()
		}
	}()
	a := New()
	prep(t, a, map[string]string{"allow_hosts": "127.0.0.1"})
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	out, err := a.Execute(ctx, "", &adapterv0.Operation{OpId: 1, Kind: "get", Payload: []byte(`{"url":"http://` + ln.Addr().String() + `/"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_TIMEOUT {
		t.Fatalf("status %s %s", out.GetStatus(), out.GetErrorMessage())
	}
	phaseSum(t, out)
	if ph := out.GetPhasesNano(); ph[phConnect] <= 0 || ph[phWaiting] < int64(100*time.Millisecond) || ph[phReceiving] != 0 {
		t.Fatalf("timed out waiting: %v", ph)
	}

	// Connection refused: what was measured, nothing past it.
	addr := ln.Addr().String()
	_ = ln.Close()
	out = mustExec(t, a, "", "get", map[string]any{"url": "http://" + addr + "/"})
	if out.GetStatus() != adapterv0.Status_ERROR {
		t.Fatalf("refused: %s %s", out.GetStatus(), out.GetErrorMessage())
	}
	phaseSum(t, out)
	if ph := out.GetPhasesNano(); ph[phSending] != 0 || ph[phWaiting] != 0 || ph[phReceiving] != 0 {
		t.Fatalf("refused: %v", ph)
	}
}

func TestPhasesExpectContinue(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(10 * time.Millisecond)
		buf := make([]byte, 64)
		_, _ = r.Body.Read(buf) // sends 100 Continue
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)
	a := New()
	prep(t, a, map[string]string{"allow_hosts": "127.0.0.1"})
	out := mustExec(t, a, "", "post", map[string]any{
		"url": srv.URL, "body": strings.Repeat("b", 32), "headers": map[string]string{"Expect": "100-continue"},
	})
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s %s", out.GetStatus(), out.GetErrorMessage())
	}
	phaseSum(t, out)
}

func TestFilePhasesEmpty(t *testing.T) {
	a := New()
	prep(t, a, map[string]string{"allow_hosts": "file", "lab": "true"})
	for _, u := range []string{"file:///etc/hostname", "file:///does/not/exist"} {
		out := mustExec(t, a, "", "get", map[string]any{"url": u})
		if sum := phaseSum(t, out); sum != 0 {
			t.Fatalf("%s: file phases %v", u, out.GetPhasesNano())
		}
	}
}
