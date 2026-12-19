package run

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// connectionMode perUser: a closed-loop user that ramps down closes its
// own connections. Before, transports were released by journey key while
// users are keyed by connection group, so every departed user's sockets
// stayed open until the run ended (M6).
func TestPerUserConnectionsCloseOnRampDown(t *testing.T) {
	var open atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(5 * time.Millisecond)
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		switch s {
		case http.StateNew:
			open.Add(1)
		case http.StateClosed, http.StateHijacked:
			open.Add(-1)
		}
	}
	srv.Start()
	defer srv.Close()
	// A second scenario on another server keeps the run going after the
	// users above have all left.
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer other.Close()
	plan := compileYAML(t, "name: peruser\nseed: 1\nhardEnd: 2500ms\nallowHosts: [127.0.0.1]\n"+
		"adapters:\n  http:\n    connectionMode: perUser\n"+
		"scenarios:\n  - name: s\n    users:\n      start: 0\n      think: 10ms\n      stages:\n"+
		"        - {duration: 300ms, target: 8}\n        - {duration: 300ms, target: 8}\n        - {duration: 200ms, target: 0}\n"+
		"        - {duration: 1700ms, target: 0}\n"+
		"    slots: 1\n    steps:\n"+
		"      - {name: get, op: http, kind: get, url: '"+srv.URL+"/', timeout: 2s}\n      - end: true\n"+
		"  - name: keep\n    users: {count: 1, think: 50ms}\n    slots: 1\n    steps:\n"+
		"      - {name: ping, op: http, kind: get, url: '"+other.URL+"/', timeout: 2s}\n      - end: true\n")
	var peak, afterRampDown atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		start := time.Now()
		for time.Since(start) < 2*time.Second {
			if n := open.Load(); n > peak.Load() {
				peak.Store(n)
			}
			if time.Since(start) > 1500*time.Millisecond {
				afterRampDown.Store(max(afterRampDown.Load(), open.Load()))
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, NoProgress: true})
	<-done
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("peak %d after %d completed %d", peak.Load(), afterRampDown.Load(), sum.Completed)
	if sum.Completed == 0 {
		t.Fatal("no journeys completed")
	}
	if peak.Load() < 4 {
		t.Fatalf("peak %d open connections, want one per user (8)", peak.Load())
	}
	if n := afterRampDown.Load(); n != 0 {
		t.Fatalf("%d connections still open after every user ramped down (peak %d)", n, peak.Load())
	}
}
