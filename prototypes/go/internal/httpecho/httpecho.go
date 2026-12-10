package httpecho

import (
	"io"
	"net"
	"net/http"
	"sync"
)

// Server is a minimal HTTP/1.1 echo for local benches.
type Server struct {
	ln     net.Listener
	srv    *http.Server
	mu     sync.Mutex
	closed bool
}

// Start listens on an ephemeral TCP port and serves echo on /echo.
func Start() (*Server, string, error) {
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
	return &Server{ln: ln, srv: srv}, "http://" + ln.Addr().String() + "/echo", nil
}

// Close stops the server.
func (s *Server) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	_ = s.srv.Close()
	return s.ln.Close()
}
