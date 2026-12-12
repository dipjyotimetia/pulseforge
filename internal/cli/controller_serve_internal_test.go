package cli

import (
	"errors"
	"net"
	"path/filepath"
	"testing"
	"time"
)

// failingListener accepts nothing: its first Accept fails for good, which
// makes http.Server.Serve return at once.
type failingListener struct{ net.Listener }

func (l failingListener) Accept() (net.Conn, error) {
	return nil, errors.New("injected accept failure")
}

// The controller serves and runs the lifecycle under one cancel scope: a
// server that dies at once must end `controller --auto` at once with a
// tool error, not after the register timeout runs out with no worker able
// to reach it.
func TestControllerEndsWhenServeFails(t *testing.T) {
	dir := t.TempDir()
	if code := Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	old := listenTCP
	listenTCP = func(network, addr string) (net.Listener, error) {
		lis, err := net.Listen(network, addr)
		if err != nil {
			return nil, err
		}
		return failingListener{lis}, nil
	}
	defer func() { listenTCP = old }()
	done := make(chan int, 1)
	go func() {
		done <- Execute([]string{"controller", "--auto", "--listen", "127.0.0.1:0",
			"--secret", "serve-fails-test-secret-0123456789abcdef", "--evidence-dir", t.TempDir(),
			"--register-timeout", "2m", filepath.Join(dir, "scenario.yaml")})
	}()
	select {
	case code := <-done:
		if code != 3 {
			t.Fatalf("exit %d, want 3 (tool error)", code)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("controller still waiting for workers after its server failed")
	}
}
