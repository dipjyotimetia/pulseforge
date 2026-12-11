package httpadapter

import (
	"net/http"
	"sync/atomic"
)

// Exchange is one HTTP request and its response, for --http-debug. Header
// maps are copies; the hook may keep them.
type Exchange struct {
	Method         string
	URL            string
	RequestHeader  http.Header
	RequestBody    string
	Status         string
	StatusCode     int
	ResponseHeader http.Header
	// ResponseBody is the start of the body, at most DebugBodyLimit bytes.
	ResponseBody []byte
	// BodyTruncated is set when the body was longer than ResponseBody.
	BodyTruncated bool
	Err           error
}

// DebugBodyLimit is how much of a response body an Exchange carries.
const DebugBodyLimit = 2048

type debugHook struct {
	left atomic.Int64
	fn   func(Exchange)
}

// SetDebug calls fn with each of the first n exchanges, from the goroutine
// that made the request; fn must be safe for concurrent use. n <= 0 or a nil
// fn turns debugging off. Exchanges are not redacted: fn must redact.
func (a *Adapter) SetDebug(n int, fn func(Exchange)) {
	if n <= 0 || fn == nil {
		a.debug.Store(nil)
		return
	}
	h := &debugHook{fn: fn}
	h.left.Store(int64(n))
	a.debug.Store(h)
}

// debugTake claims one exchange for the hook, or returns nil.
func (a *Adapter) debugTake() *debugHook {
	h := a.debug.Load()
	if h == nil || h.left.Add(-1) < 0 {
		return nil
	}
	return h
}

func (h *debugHook) bodyLimit() int64 {
	if h == nil {
		return 0
	}
	return DebugBodyLimit
}

func (h *debugHook) report(req *http.Request, reqBody string, resp *http.Response, body []byte, truncated bool, err error) {
	if h == nil || req == nil {
		return
	}
	ex := Exchange{
		Method:        req.Method,
		URL:           req.URL.String(),
		RequestHeader: req.Header.Clone(),
		RequestBody:   reqBody,
		Err:           err,
	}
	if req.Host != "" && ex.RequestHeader != nil {
		ex.RequestHeader.Set("Host", req.Host)
	}
	if resp != nil {
		ex.Status = resp.Status
		ex.StatusCode = resp.StatusCode
		ex.ResponseHeader = resp.Header.Clone()
		if len(body) > DebugBodyLimit {
			body, truncated = body[:DebugBodyLimit], true
		}
		ex.ResponseBody = append([]byte(nil), body...)
		ex.BodyTruncated = truncated
	}
	h.fn(ex)
}
