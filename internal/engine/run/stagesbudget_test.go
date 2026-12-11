package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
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
