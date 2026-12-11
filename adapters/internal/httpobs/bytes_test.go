package httpobs

import (
	"net/http"
	"net/url"
	"testing"
)

func TestHeaderBytes(t *testing.T) {
	tests := []struct {
		h    http.Header
		want int64
	}{
		{nil, 2},
		{http.Header{"A": {"b"}}, 2 + 1 + 1 + 4},
		{http.Header{"Ab": {"c", "de"}}, 2 + (2 + 1 + 4) + (2 + 2 + 4)},
	}
	for _, tt := range tests {
		if got := HeaderBytes(tt.h); got != tt.want {
			t.Fatalf("HeaderBytes(%v) = %d, want %d", tt.h, got, tt.want)
		}
	}
}

func TestRequestAndResponseBytes(t *testing.T) {
	r := &http.Request{Method: "GET", URL: &url.URL{Path: "/a", RawQuery: "b=1"}, Host: "h", Header: http.Header{}}
	// "GET /a?b=1 HTTP/1.1\r\n" + "Host: h\r\n" + "\r\n" + 3 body bytes;
	// a request net/http built for a redirect has no Proto set.
	if got, want := RequestBytes(r, 3), int64(len("GET /a?b=1 HTTP/1.1\r\n")+len("Host: h\r\n")+2+3); got != want {
		t.Fatalf("RequestBytes = %d, want %d", got, want)
	}
	resp := &http.Response{Proto: "HTTP/1.1", Status: "200 OK", Header: http.Header{"A": {"b"}}}
	if got, want := ResponseHeadBytes(resp), int64(len("HTTP/1.1 200 OK\r\n")+len("A: b\r\n")+2); got != want {
		t.Fatalf("ResponseHeadBytes = %d, want %d", got, want)
	}
}
