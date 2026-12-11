package httpadapter

import (
	"context"
	"io"
	"net/http"
	"sync/atomic"

	"github.com/dipjyotimetia/pulseforge/engine/opmeta"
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
// TLS and HTTP/2 framing overhead are not included.
func reportBytes(ctx context.Context, req *http.Request, bodyLen int, resp *http.Response, cb *countingBody) {
	if opmeta.From(ctx) == nil {
		return
	}
	sent := int64(len(req.Method)+len(req.URL.RequestURI())+len(req.Proto)+4) + headerBytes(req.Header) + int64(len(req.Host)+8) + int64(bodyLen)
	recv := int64(len(resp.Proto)+len(resp.Status)+3) + headerBytes(resp.Header)
	if cb != nil {
		recv += cb.n.Load()
	}
	opmeta.AddBytes(ctx, sent, recv)
}

func headerBytes(h http.Header) int64 {
	var n int64
	for k, vs := range h {
		for _, v := range vs {
			n += int64(len(k) + len(v) + 4) // "K: V\r\n"
		}
	}
	return n + 2 // blank line
}
