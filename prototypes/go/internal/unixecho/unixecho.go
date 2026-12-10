package unixecho

import (
	"bufio"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
)

// Server accepts one-line requests and replies with "OK" immediately.
type Server struct {
	path string
	ln   net.Listener
	wg   sync.WaitGroup
}

// Start creates a Unix stream listener at path (parent dir created).
func Start(path string) (*Server, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	_ = os.Remove(path)
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	s := &Server{path: path, ln: ln}
	s.wg.Add(1)
	go s.serve()
	return s, nil
}

func (s *Server) serve() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handle(conn)
	}
}

func (s *Server) handle(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	for {
		_, err := r.ReadString('\n')
		if err != nil {
			return
		}
		_, _ = io.WriteString(conn, "OK\n")
	}
}

// Path returns the socket path.
func (s *Server) Path() string { return s.path }

// Close shuts down the listener.
func (s *Server) Close() error {
	err := s.ln.Close()
	s.wg.Wait()
	_ = os.Remove(s.path)
	return err
}

// RoundTrip sends one line and waits for OK (measures sidecar-style IPC).
func RoundTrip(socketPath string) error {
	conn, err := net.Dial("unix", socketPath)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, "ping\n"); err != nil {
		return err
	}
	br := bufio.NewReader(conn)
	_, err = br.ReadString('\n')
	return err
}
