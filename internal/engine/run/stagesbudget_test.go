package run

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Shortening a long staged plan with a short hard end (a smoke run) must
// not be refused at the safety cap: the budget counts the arrivals inside
// the window (~100 at 100/s over 1s), not all 20000 of the plan's 200s of
// stages.
func TestShortHardEndOnLongStagesNotRefused(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, budgetPlan(t, srv.URL, "stages:100/s,200s:100/s", "5s"))
	sum, err := Execute(context.Background(), Config{
		Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"},
		HardEnd: time.Second, Executors: 16,
	})
	if err != nil {
		t.Fatalf("1s run of a 100/s profile (~100 arrivals) refused: %v (exit %d)", err, sum.ExitCode)
	}
}

// A staged profile longer than the run is cut at the run's end. The cut is
// warned about and counted, so a smoke run never passes for the full
// profile.
func TestHardEndCutOfStagesIsCountedAndWarned(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, budgetPlan(t, srv.URL, "stages:100/s,200s:100/s", "5s"))
	var status bytes.Buffer
	sum, err := Execute(context.Background(), Config{
		Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"},
		HardEnd: time.Second, Executors: 16, Status: &status, NoProgress: true,
	})
	if err != nil {
		t.Fatalf("exit %d: %v", sum.ExitCode, err)
	}
	if got := sum.Counters["arrivals.beyond_end"]; got != 19899 {
		t.Fatalf("arrivals.beyond_end = %d, want 19899", got)
	}
	w := status.String()
	if !strings.Contains(w, "scenario s: its stages last 3m20s but the run ends after 1s (--duration)") || !strings.Contains(w, "never sent") {
		t.Fatalf("warning missing: %q", w)
	}
}

func TestStagesInsideHardEndNotCounted(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, budgetPlan(t, srv.URL, "stages:0/s,500ms:20/s", "5s"))
	var status bytes.Buffer
	sum, err := Execute(context.Background(), Config{
		Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"},
		Status: &status, NoProgress: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := sum.Counters["arrivals.beyond_end"]; ok {
		t.Fatalf("counted a cut of a profile that fits: %v", sum.Counters["arrivals.beyond_end"])
	}
	if strings.Contains(status.String(), "its stages last") {
		t.Fatalf("warned about a profile that fits: %q", status.String())
	}
}

// A user ramp longer than the run is warned about; users send no designed
// arrivals, so nothing is counted.
func TestUserRampPastHardEndWarns(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, budgetPlan(t, srv.URL, "vus:4,rampUp=10s", "1s"))
	var status bytes.Buffer
	sum, err := Execute(context.Background(), Config{
		Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"},
		Status: &status, NoProgress: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(status.String(), "its user ramp lasts 10s but the run ends after 1s (the plan's hardEnd)") {
		t.Fatalf("warning missing: %q", status.String())
	}
	if _, ok := sum.Counters["arrivals.beyond_end"]; ok {
		t.Fatal("closed-loop users counted designed arrivals")
	}
}

// A distributed worker does not print the warning: each would print the
// same line, and typhon local prints it once for the fleet.
func TestProfileWarningsForFleet(t *testing.T) {
	plan := compileYAML(t, budgetPlan(t, "http://127.0.0.1:1", "stages:100/s,200s:100/s", "1s"))
	got, err := ProfileWarnings(plan, PlanRunLength(plan, time.Now()), nil, PlanRunLengthSource(plan))
	if err != nil || len(got) != 1 || !strings.Contains(got[0], "(the plan's hardEnd)") {
		t.Fatalf("warnings %q %v", got, err)
	}
	noEnd := compileYAML(t, strings.Replace(budgetPlan(t, "http://127.0.0.1:1", "stages:100/s,200s:100/s", "1s"), "hardEnd: 1s\n", "", 1))
	got, _ = ProfileWarnings(noEnd, PlanRunLength(noEnd, time.Now()), nil, PlanRunLengthSource(noEnd))
	if len(got) != 1 || !strings.Contains(got[0], "no hardEnd is set, so the 30s default applies") {
		t.Fatalf("warnings %q", got)
	}
}

// A standalone run's clock starts after setup (ADR-022), so setup time no
// longer comes out of its schedule; the cut is counted over the schedule
// the profile really got: scheduled, past_end and beyond_end account for
// every designed arrival.
func TestBeyondEndCountsAfterSetupTime(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	src := strings.Replace(budgetPlan(t, srv.URL, "stages:10/s,10s:10/s", "2s"), "scenarios:\n", "hooks:\n  setup: [\"wait\"]\nscenarios:\n", 1)
	plan := compileYAML(t, src)
	sum, err := Execute(context.Background(), Config{
		Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"},
		NoProgress: true,
		Hook: func(context.Context, string) error {
			time.Sleep(time.Second)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	c := sum.Counters
	if got := c["scheduled"] + c["past_end"] + c["arrivals.beyond_end"]; got != 100 {
		t.Fatalf("scheduled %d + past_end %d + beyond_end %d = %d, want 100 (counters %v)",
			c["scheduled"], c["past_end"], c["arrivals.beyond_end"], got, c)
	}
	if b := c["arrivals.beyond_end"]; b < 75 || b > 82 {
		t.Fatalf("the 1s setup is outside the 2s schedule, so about 80 of 100 are cut; got %d", b)
	}
}

// A cut tail that designs no arrivals (a last stage at 0/s) is no cut.
func TestZeroRateTailIsNoCut(t *testing.T) {
	plan := compileYAML(t, budgetPlan(t, "http://127.0.0.1:1", "stages:10/s,1s:10/s,1m:0/s,1m:0/s", "70s"))
	got, err := ProfileWarnings(plan, 70*time.Second, nil, "x")
	if err != nil || len(got) != 0 {
		t.Fatalf("warnings %q %v", got, err)
	}
}

// --max-arrivals cuts are recorded per shard, so a fleet's merged counter
// is the whole cut, not one copy per worker.
func TestTruncatedShareSumsToTheCut(t *testing.T) {
	plan := compileYAML(t, budgetPlan(t, "http://127.0.0.1:1", "constant:10/s", "10s"))
	whole := truncatedShare(Config{Plan: plan}, 10*time.Second, 20)
	if whole != 81 {
		t.Fatalf("101 scheduled, capped at 20: cut %d, want 81", whole)
	}
	var sum uint64
	for id := range uint32(3) {
		sum += truncatedShare(Config{Plan: plan, ShardID: id, ShardCount: 3}, 10*time.Second, 20)
	}
	if sum != whole {
		t.Fatalf("shards sum to %d, want %d", sum, whole)
	}
}
