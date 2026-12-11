package httpadapter

import (
	"context"
	"io"
	"net/http"
	"sync/atomic"

	"github.com/dipjyotimetia/pulseforge/internal/adapters/httpobs"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
)

// Observability hooks, kept out of Execute's body so they stay a few lines
// there: W3C trace context propagation and byte accounting through opmeta.

// injectTrace sets the W3C trace context the engine passed with the op
// (traceparent, tracestate). The engine only passes one when tracing is on.
// A header the scenario set itself wins.
func injectTrace(req *http.Request, tc map[string]string) {
	for _, k := range []string{"traceparent", "tracestate"} {
		if v := tc[k]; v != "" && req.Header.Get(k) == "" {
			req.Header.Set(k, v)
		}
	}
}

// countingBody counts response body bytes as they are read.
type countingBody struct {
	io.ReadCloser
	n atomic.Int64
}

func (c *countingBody) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	c.n.Add(int64(n))
	return n, err
}

// countBody swaps resp.Body for a counting reader. The caller's deferred
// Close still closes the original body.
func countBody(resp *http.Response) *countingBody {
	cb := &countingBody{ReadCloser: resp.Body}
	resp.Body = cb
	return cb
}

// reportBytes reports the op's application-level bytes to opmeta: request
// line, headers and body sent; status line, headers and body received.
// TLS and HTTP/2 framing overhead are not included. A redirect chain is
// counted hop by hop, as its phases are summed: each request sent, and each
// redirect response's status line and headers (its body only when its
// Content-Length is known and small enough for net/http to drain it).
func reportBytes(ctx context.Context, req *http.Request, bodyLen int, resp *http.Response, cb *countingBody) {
	if opmeta.From(ctx) == nil {
		return
	}
	var sent, recv int64
	final := resp.Request
	if final == nil {
		final = req
	}
	for r, n := final, 0; r != nil && n <= maxRedirects+1; n++ {
		body := r.ContentLength
		if r == req || body < 0 {
			body = int64(bodyLen)
		}
		sent += httpobs.RequestBytes(r, body)
		prev := r.Response // the redirect that caused r
		if prev == nil {
			break
		}
		recv += httpobs.ResponseHeadBytes(prev)
		if prev.ContentLength > 0 && prev.ContentLength <= redirectSlurp {
			recv += prev.ContentLength
		}
		r = prev.Request
	}
	recv += httpobs.ResponseHeadBytes(resp)
	if cb != nil {
		recv += cb.n.Load()
	}
	opmeta.AddBytes(ctx, sent, recv)
}

// redirectSlurp is how much of a redirect response's body net/http reads
// and discards before following it (maxBodySlurpSize).
const redirectSlurp = 2 << 10
