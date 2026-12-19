package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func budgetPlan(t *testing.T, url, workload, hardEnd string) string {
	t.Helper()
	return "name: b\nseed: 1\nhardEnd: " + hardEnd + "\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: s\n    workload: " + workload + "\n    overload: Drop\n    slots: 1\n    inFlight: 64\n    steps:\n" +
		"      - name: call\n        op: http\n        kind: get\n        url: " + url + "/\n        timeout: 1s\n      - end: true\n"
}

// A profile above the safety cap is refused up front with the count, never
// cut short silently.
func TestBudgetAboveSafetyCapIsRefused(t *testing.T) {
	plan := compileYAML(t, budgetPlan(t, "http://127.0.0.1:1", "constant:4000000/s", "30s"))
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}})
	if err == nil || sum.ExitCode != 3 || !strings.Contains(err.Error(), "120000001 arrivals") {
		t.Fatalf("exit %d err %v", sum.ExitCode, err)
	}
}

// The default budget is the profile: every arrival in the window is sent.
func TestBudgetFollowsProfile(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, budgetPlan(t, srv.URL, "constant:200/s", "1s"))
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}, Executors: 16})
	if err != nil {
		t.Fatal(err)
	}
	if got := sum.Dispatched + uint64(sum.Misses); got < 195 {
		t.Fatalf("scheduled %d of about 200 arrivals", got)
	}
	if c := sum.Counters["arrivals.truncated"]; c != 0 {
		t.Fatalf("truncated %d with the default budget", c)
	}
}

// An explicit budget below the profile is allowed but recorded.
func TestExplicitBudgetRecordsTruncation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, budgetPlan(t, srv.URL, "constant:100/s", "1s"))
	var status strings.Builder
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}, MaxArrivals: 10, Status: &status})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Dispatched > 10 {
		t.Fatalf("dispatched %d over a budget of 10", sum.Dispatched)
	}
	if sum.Counters["arrivals.truncated"] < 80 {
		t.Fatalf("arrivals.truncated %d, want about 91", sum.Counters["arrivals.truncated"])
	}
	if !strings.Contains(status.String(), "never sent") {
		t.Fatalf("no truncation warning: %q", status.String())
	}
}
