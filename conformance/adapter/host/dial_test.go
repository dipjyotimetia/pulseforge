package host_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/dipjyotimetia/pulseforge/conformance/adapter/host"
)

func TestDialUnix(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "none.sock")
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if conn, err := host.DialUnix(cancelled, socket); err == nil {
		_ = conn.Close()
		t.Fatal("DialUnix with a done context succeeded")
	}
	// Like the non-blocking dial it replaces, DialUnix does not wait for
	// the socket: a missing one surfaces on the first RPC.
	conn, err := host.DialUnix(t.Context(), socket)
	if err != nil {
		t.Fatalf("DialUnix = %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
}
