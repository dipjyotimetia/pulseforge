package run

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestProgressLine(t *testing.T) {
	got := progressLine(Progress{
		Elapsed: 12 * time.Second, Total: 40 * time.Second,
		Requests: 1000, Errors: 21, InFlight: 14, Missed: 3,
		WindowRequests: 710, Window: 5 * time.Second, WindowP95: 108 * time.Millisecond,
	})
	want := "[ 0:12 / 0:40 ] 142.0 req/s | errors 21 (2.1%) | p95 108 ms | in-flight 14 | missed 3"
	if got != want {
		t.Fatalf("progress line\n got %q\nwant %q", got, want)
	}
	if strings.Contains(progressLine(Progress{VUs: 5}), "VUs 5") == false {
		t.Fatal("closed-loop users not shown")
	}
}

func TestIntervalFor(t *testing.T) {
	for _, c := range []struct{ hard, want time.Duration }{
		{30 * time.Second, time.Second},
		{10 * time.Minute, 5 * time.Second},
		{2 * time.Hour, 10 * time.Second},
		{4 * time.Hour, 10 * time.Second},
		{24 * time.Hour, time.Minute},
		{72 * time.Hour, 3 * time.Minute},
		{7*24*time.Hour + time.Second, 421 * time.Second},
	} {
		if got := IntervalFor(c.hard); got != c.want {
			t.Errorf("IntervalFor(%s) = %s, want %s", c.hard, got, c.want)
		}
		if n := c.hard / IntervalFor(c.hard); n > maxIntervals {
			t.Errorf("IntervalFor(%s) leaves %d intervals, more than %d", c.hard, n, maxIntervals)
		}
	}
}

// syncBuf is a goroutine-safe Status writer.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// A run prints the live progress line on Status (not a TTY: every 5s and
// at the end), feeds OnProgress, and NoProgress (--quiet) silences it.
func TestProgressOutputAndQuiet(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: pr\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:20/s\n    slots: 1\n    inFlight: 4\n    steps:\n"+
		"      - name: call\n        op: http\n        kind: get\n        url: "+srv.URL+"/\n        timeout: 1s\n      - end: true\n")
	for _, quiet := range []bool{false, true} {
		var out syncBuf
		var mu sync.Mutex
		var seen []Progress
		_, err := Execute(context.Background(), Config{
			Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"), AllowHosts: []string{"127.0.0.1"},
			Status: &out, NoProgress: quiet,
			OnProgress: func(p Progress) { mu.Lock(); seen = append(seen, p); mu.Unlock() },
		})
		if err != nil {
			t.Fatal(err)
		}
		s := out.String()
		if quiet && strings.Contains(s, "req/s") {
			t.Fatalf("--quiet printed progress: %q", s)
		}
		if !quiet && (!strings.Contains(s, "req/s") || !strings.Contains(s, "/ 0:02 ]") || !strings.Contains(s, "| p95 ")) {
			t.Fatalf("no progress line: %q", s)
		}
		mu.Lock()
		n := len(seen)
		var last Progress
		if n > 0 {
			last = seen[n-1]
		}
		mu.Unlock()
		if n == 0 || last.Requests == 0 || last.Total != 2*time.Second {
			t.Fatalf("OnProgress saw %d updates, last %+v", n, last)
		}
	}
}
