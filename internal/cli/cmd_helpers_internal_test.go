package cli

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/controller"
)

func TestServerClosed(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"server closed", http.ErrServerClosed, true},
		{"net closed", net.ErrClosed, true},
		{"accept on closed listener", &net.OpError{Op: "accept", Net: "tcp", Err: net.ErrClosed}, true},
		{"wrapped", fmt.Errorf("serve: %w", net.ErrClosed), true},
		{"other", errors.New("listen tcp: address already in use"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := serverClosed(tc.err); got != tc.want {
				t.Fatalf("serverClosed(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// Manager.Serve on a listener closed by Stop must count as a clean end, or
// every controller run would exit with a tool error.
func TestServeAfterStopIsServerClosed(t *testing.T) {
	t.Parallel()
	mgr := controller.New(controller.Options{Secret: "serve-closed-test-secret-0123456789abcdef"})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- mgr.Serve(lis) }()
	// Serve publishes its server under the lock; closing the listener ends
	// it whether or not Stop saw the server yet.
	mgr.Stop()
	_ = lis.Close()
	select {
	case err := <-errCh:
		if err != nil && !serverClosed(err) {
			t.Fatalf("Serve after Stop: %v is not a closed-server error", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not return after Stop")
	}
}

// tickManager moves a running run past its hard end to finalizing, and
// returns when its context ends.
func TestTickManagerFinalizesAndStops(t *testing.T) {
	t.Parallel()
	mgr := controller.New(controller.Options{Secret: "tick-test-secret-0123456789abcdef-xyz", Dir: t.TempDir(), ExpectedWorkers: 1, StartLead: -1})
	op := controller.Identity{Role: controller.RoleOperator, Subject: "t"}
	plan := &planv0.Plan{Header: &planv0.Header{Name: "tick", HardEndUnixNano: int64(time.Second)}, Scenarios: []*planv0.Scenario{{InFlightCeiling: 1}}}
	if err := mgr.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Start(op, "tick"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		tickManager(ctx, mgr, 10*time.Millisecond)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		ph, err := mgr.Phase("tick", op)
		if err != nil {
			t.Fatal(err)
		}
		if ph == controller.PhaseFinalizing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("phase %s, want finalizing after the hard end", ph)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("tickManager did not return after cancel")
	}
}

func TestCheckLocalFlags(t *testing.T) {
	t.Parallel()
	const ok = time.Hour
	cases := []struct {
		name              string
		processes, remote int
		maxArrivals       uint64
		allowHigh         bool
		lease, join, dur  time.Duration
		wantErr           string
	}{
		{name: "one process", processes: 1, join: ok},
		{name: "remote only", remote: 2, join: ok},
		{name: "no workers", join: ok, wantErr: "need at least one worker"},
		{name: "negative processes", processes: -1, remote: 2, join: ok, wantErr: "need at least one worker"},
		{name: "high load refused", processes: 1, maxArrivals: 1 << 40, join: ok, wantErr: "pass --allow-high-load"},
		{name: "high load allowed", processes: 1, maxArrivals: 1 << 40, allowHigh: true, join: ok},
		{name: "lease too short", processes: 1, lease: time.Millisecond, join: ok, wantErr: "local: controller: lease TTL"},
		{name: "join ttl zero", processes: 1, wantErr: "--join-ttl must be positive"},
		{name: "negative duration", processes: 1, join: ok, dur: -time.Second, wantErr: "--duration must not be negative"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := checkLocalFlags(tc.processes, tc.remote, tc.maxArrivals, tc.allowHigh, tc.lease, tc.join, tc.dur)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("unexpected error: %v", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("error %v, want one containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestHistorySeries(t *testing.T) {
	t.Parallel()
	for k, want := range map[string]bool{
		"s.get.latency_nano":           true,
		"queue_wait_nano":              false,
		"scheduler_lag_nano":           false,
		"journey_nano:checkout":        false,
		"journey.failed.x@label":       false,
		"s.L31_http_post.latency_nano": true,
	} {
		if got := historySeries(k); got != want {
			t.Errorf("historySeries(%q) = %v, want %v", k, got, want)
		}
	}
}

func TestWorkerMetricsAddr(t *testing.T) {
	for _, tc := range []struct {
		base string
		i    int
		want string
		bad  bool
	}{
		{"127.0.0.1:9465", 0, "127.0.0.1:9465", false},
		{"127.0.0.1:9465", 2, "127.0.0.1:9467", false},
		{":9000", 1, ":9001", false},
		{"nohost", 0, "", true},
		{"h:65535", 1, "", true},
	} {
		got, err := workerMetricsAddr(tc.base, tc.i)
		if (err != nil) != tc.bad || got != tc.want {
			t.Errorf("workerMetricsAddr(%q, %d) = %q, %v", tc.base, tc.i, got, err)
		}
	}
}
