package httpobs

import "net/http"

// RequestBytes estimates a request's size as HTTP/1.1 text: request line,
// Host and other header lines, blank line, and body bytes.
func RequestBytes(r *http.Request, body int64) int64 {
	host := r.Host
	if host == "" && r.URL != nil {
		host = r.URL.Host
	}
	uri := "/"
	if r.URL != nil {
		uri = r.URL.RequestURI()
	}
	proto := r.Proto
	if proto == "" {
		proto = "HTTP/1.1" // a redirect request net/http built has none set
	}
	return int64(len(r.Method)+len(uri)+len(proto)+4) + HeaderBytes(r.Header) + int64(len(host)+8) + max(body, 0)
}

// ResponseHeadBytes estimates a response's status line and header lines as
// HTTP/1.1 text, without the body.
func ResponseHeadBytes(resp *http.Response) int64 {
	return int64(len(resp.Proto)+len(resp.Status)+3) + HeaderBytes(resp.Header)
}

// HeaderBytes is the size of h as "Key: value\r\n" lines plus the blank
// line that ends them.
func HeaderBytes(h http.Header) int64 {
	var n int64
	for k, vs := range h {
		for _, v := range vs {
			n += int64(len(k) + len(v) + 4) // "K: V\r\n"
		}
	}
	return n + 2 // blank line
}
