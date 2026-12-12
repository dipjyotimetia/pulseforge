package controller

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/logging"
)

// lockProbe is a log handler that notes, for each record, whether the
// manager lock was held while it was logged.
type lockProbe struct {
	m      *Manager
	mu     sync.Mutex
	seen   []string
	locked []string
}

func (h *lockProbe) Enabled(context.Context, slog.Level) bool { return true }

func (h *lockProbe) Handle(_ context.Context, r slog.Record) error {
	var ev string
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == logging.KeyEvent {
			ev = a.Value.String()
			return false
		}
		return true
	})
	free := h.m.mu.TryLock()
	if free {
		h.m.mu.Unlock()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.seen = append(h.seen, ev)
	if !free {
		h.locked = append(h.locked, ev)
	}
	return nil
}

func (h *lockProbe) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *lockProbe) WithGroup(string) slog.Handler      { return h }

// The manager logs its lifecycle events after it releases its lock: a
// slow log sink must not hold up heartbeats, registration and status
// behind the lock. Nothing else runs here, so a lock held while a record
// is handled is held by the code that logged it.
func TestEventsAreLoggedOutsideTheLock(t *testing.T) {
	clk := newFakeClock()
	probe := &lockProbe{}
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, StartLead: -1, LeaseTTL: 5 * time.Second, Now: clk.Now,
		Logger: slog.New(probe)})
	probe.m = m
	f := &fleet{t: t, m: m}
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	f.sum = digestOf(t, plan)
	a, err := f.register("a")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Minute + time.Second)
	if _, err := m.Renew("a", a.GetFencingToken(), clk.Now()); err == nil {
		t.Fatal("renewed a lapsed lease")
	}
	if _, err := f.register("b"); err != nil {
		t.Fatal(err)
	}
	if err := m.Tick(clk.Now()); err != nil {
		t.Fatal(err)
	}
	if err := m.Interrupt(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	probe.mu.Lock()
	defer probe.mu.Unlock()
	want := map[string]bool{evRunOpened: false, evWorkerRegistered: false, evWorkerLost: false, evFailover: false, evRunFinalizing: false, evRunInterrupted: false}
	for _, ev := range probe.seen {
		if _, ok := want[ev]; ok {
			want[ev] = true
		}
	}
	for ev, ok := range want {
		if !ok {
			t.Errorf("event %s was not logged (seen %v)", ev, probe.seen)
		}
	}
	if len(probe.locked) > 0 {
		t.Fatalf("events logged under the manager lock: %v", probe.locked)
	}
}
