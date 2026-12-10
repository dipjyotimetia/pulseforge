package echolib

import (
	"bufio"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
)

// UnixEcho is a one-line unix socket responder.
type UnixEcho struct {
	path string
	ln   net.Listener
	wg   sync.WaitGroup
}

// StartUnixEcho listens on path for ping lines and replies OK.
func StartUnixEcho(path string) (*UnixEcho, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	_ = os.Remove(path)
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	s := &UnixEcho{path: path, ln: ln}
	s.wg.Add(1)
	go s.serve()
	return s, nil
}

func (s *UnixEcho) serve() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go func(c net.Conn) {
			defer c.Close()
			r := bufio.NewReader(c)
			for {
				if _, err := r.ReadString('\n'); err != nil {
					return
				}
				_, _ = io.WriteString(c, "OK\n")
			}
		}(conn)
	}
}

// Close shuts down the unix echo.
func (s *UnixEcho) Close() error {
	err := s.ln.Close()
	s.wg.Wait()
	_ = os.Remove(s.path)
	return err
}
