package echolib

import (
	"io"
	"net"
	"net/http"
	"sync"
)

// HTTPEcho is a minimal HTTP/1.1 echo for gate benches.
type HTTPEcho struct {
	ln  net.Listener
	srv *http.Server
	mu  sync.Mutex
	off bool
}

// StartHTTPEcho listens on 127.0.0.1:0 and serves POST /echo.
func StartHTTPEcho() (*HTTPEcho, string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, "", err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method", http.StatusMethodNotAllowed)
			return
		}
		_, _ = io.Copy(w, r.Body)
		_ = r.Body.Close()
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	return &HTTPEcho{ln: ln, srv: srv}, "http://" + ln.Addr().String() + "/echo", nil
}

// Close stops the echo server.
func (s *HTTPEcho) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.off {
		return nil
	}
	s.off = true
	_ = s.srv.Close()
	return s.ln.Close()
}
