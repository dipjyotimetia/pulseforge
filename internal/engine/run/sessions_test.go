package run

import (
	"context"
	"path/filepath"
	"sync"
	"testing"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// sessionAdapter records which session keys ran ops and which were closed.
type sessionAdapter struct {
	phaseAdapter
	mu     sync.Mutex
	used   map[string]bool
	closed map[string]bool
}

func (a *sessionAdapter) Execute(ctx context.Context, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	a.mu.Lock()
	a.used[req.SessionKey] = true
	a.mu.Unlock()
	return a.phaseAdapter.Execute(ctx, req)
}

func (a *sessionAdapter) CloseSession(_ context.Context, key string) error {
	a.mu.Lock()
	a.closed[key] = true
	a.mu.Unlock()
	return nil
}

// Every journey's HTTP session is closed when the journey ends. The HTTP
// adapter keeps a cookie jar per session key, so a session left open is
// memory held until the run ends: one jar per journey, without bound in a
// soak run.
func TestJourneyClosesHTTPSession(t *testing.T) {
	plan := compileYAML(t, phasePlan)
	ad := &sessionAdapter{used: map[string]bool{}, closed: map[string]bool{}}
	_, err := Execute(context.Background(), Config{
		Plan:         plan,
		OutDir:       filepath.Join(t.TempDir(), "evidence"),
		RunID:        "sessions",
		Gates:        map[string]verdict.Gate{},
		NoProgress:   true,
		replacePorts: func(p map[string]port.AdapterPort) { p["http"] = ad },
	})
	if err != nil {
		t.Fatal(err)
	}
	ad.mu.Lock()
	defer ad.mu.Unlock()
	if len(ad.used) == 0 {
		t.Fatal("no ops ran")
	}
	for key := range ad.used {
		if !ad.closed[key] {
			t.Fatalf("session %q ran ops but was never closed (%d of %d closed)", key, len(ad.closed), len(ad.used))
		}
	}
}

// The precomputed journey keys spell the same keys as before.
func TestJourneyKeysMatch(t *testing.T) {
	r := &runner{cfg: Config{RunID: "run-7"}, scenNames: []string{"a", "b"}}
	r.jkeys = newJourneyKeys("run-7", r.scenNames)
	if got, want := r.sessionKey(1, 12345), sessionKey("run-7", 1, 12345); got != want {
		t.Fatalf("session key %q, want %q", got, want)
	}
	for _, c := range []struct{ ok, interrupted bool }{{true, false}, {false, true}, {false, false}} {
		if got, want := r.outcomeKey(0, c.ok, c.interrupted), "journeys.a."+journeyOutcome(c.ok, c.interrupted); got != want {
			t.Fatalf("outcome key %q, want %q", got, want)
		}
	}
	if r.jkeys[1].nanos != "journey_nano:b" {
		t.Fatalf("nanos key %q", r.jkeys[1].nanos)
	}
}
