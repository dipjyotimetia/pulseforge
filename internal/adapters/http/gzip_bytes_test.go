package httpadapter

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
)

type bhCountConn struct {
	net.Conn
	n *atomic.Int64
}

// Write counts p before writing it: the client can read the bytes, and
// the test compare the count, before Write returns.
func (c bhCountConn) Write(p []byte) (int, error) {
	c.n.Add(int64(len(p)))
	n, err := c.Conn.Write(p)
	c.n.Add(int64(n - len(p)))
	return n, err
}

type bhCountLn struct {
	net.Listener
	n *atomic.Int64
}

func (l bhCountLn) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return bhCountConn{c, l.n}, nil
}

// Bytes received are what came over the wire: a 1 MB text body sent as
// ~1 KB of gzip is counted as ~1 KB, not the decompressed 1 MB (net/http's
// transparent decompression would inflate it before the counter).
func TestGzipBytesReceivedAreWireBytes(t *testing.T) {
	plain := []byte(strings.Repeat("a", 1<<20))
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write(plain)
	_ = zw.Close()
	var wire atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			_, _ = w.Write(plain)
			return
		}
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(gz.Bytes())
	}))
	srv.Listener = bhCountLn{srv.Listener, &wire}
	srv.Start()
	t.Cleanup(srv.Close)

	a := New()
	if err := a.Prepare(t.Context(), nil, map[string]string{"allow_hosts": "127.0.0.1", "captures": "on_rules"}); err != nil {
		t.Fatal(err)
	}
	op := &opmeta.Op{}
	raw, _ := json.Marshal(map[string]any{"url": srv.URL})
	out, err := a.Execute(opmeta.With(t.Context(), op), "", &adapterv0.Operation{OpId: 1, Kind: "get", Payload: raw})
	if err != nil || out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("%v %s", err, out.GetErrorMessage())
	}
	_, recv := op.Bytes()
	if w := wire.Load(); recv > 4*w {
		t.Fatalf("bytes received %d, but the server wrote %d bytes on the wire (gzip body %d): decompressed size counted", recv, w, gz.Len())
	}
}

func gzipServer(t *testing.T, plain []byte) (*httptest.Server, *atomic.Value) {
	t.Helper()
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write(plain)
	_ = zw.Close()
	var acceptEnc atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		acceptEnc.Store(r.Header.Get("Accept-Encoding"))
		if !strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			_, _ = w.Write(plain)
			return
		}
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(gz.Bytes())
	}))
	t.Cleanup(srv.Close)
	return srv, &acceptEnc
}

// The adapter asks for gzip when the scenario did not, and a gzip response
// is captured as plain text without Content-Encoding or Content-Length, as
// with net/http's transparent decompression.
func TestGzipResponseCapturedPlain(t *testing.T) {
	plain := []byte(strings.Repeat("hello ", 1000))
	srv, acceptEnc := gzipServer(t, plain)
	a := New()
	if err := a.Prepare(t.Context(), nil, map[string]string{"allow_hosts": "127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(map[string]any{"url": srv.URL})
	out, err := a.Execute(t.Context(), "", &adapterv0.Operation{OpId: 1, Kind: "get", Payload: raw})
	if err != nil || out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("%v %s %s", err, out.GetStatus(), out.GetErrorMessage())
	}
	if got := acceptEnc.Load(); got != "gzip" {
		t.Fatalf("Accept-Encoding sent %q, want gzip", got)
	}
	var c captured
	if err := json.Unmarshal(out.GetCapturesJson(), &c); err != nil {
		t.Fatal(err)
	}
	if c.Body != string(plain) || c.BodyEncoding != "" {
		t.Fatalf("captured body %d bytes encoding %q, want the %d-byte plain text", len(c.Body), c.BodyEncoding, len(plain))
	}
	if _, ok := c.Headers["Content-Encoding"]; ok {
		t.Fatalf("captured headers keep Content-Encoding: %v", c.Headers)
	}
	if _, ok := c.Headers["Content-Length"]; ok {
		t.Fatalf("captured headers keep Content-Length: %v", c.Headers)
	}
}

// A scenario that sets Accept-Encoding itself gets the body as sent, still
// compressed, with its Content-Encoding header, as with net/http.
func TestGzipUserAcceptEncodingPassesThrough(t *testing.T) {
	plain := []byte(strings.Repeat("hello ", 1000))
	srv, acceptEnc := gzipServer(t, plain)
	a := New()
	if err := a.Prepare(t.Context(), nil, map[string]string{"allow_hosts": "127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(map[string]any{"url": srv.URL, "headers": map[string]string{"Accept-Encoding": "gzip, br"}})
	out, err := a.Execute(t.Context(), "", &adapterv0.Operation{OpId: 1, Kind: "get", Payload: raw})
	if err != nil || out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("%v %s %s", err, out.GetStatus(), out.GetErrorMessage())
	}
	if got := acceptEnc.Load(); got != "gzip, br" {
		t.Fatalf("Accept-Encoding sent %q, want the scenario's", got)
	}
	var c captured
	if err := json.Unmarshal(out.GetCapturesJson(), &c); err != nil {
		t.Fatal(err)
	}
	if c.Headers["Content-Encoding"] != "gzip" || c.BodyEncoding != "base64" {
		t.Fatalf("headers %v body_encoding %q, want the raw gzip body", c.Headers, c.BodyEncoding)
	}
}
