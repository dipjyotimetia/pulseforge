//go:build !windows

package cli

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

func TestRunHooksRunsInOrderAndStopsOnFailure(t *testing.T) {
	dir := t.TempDir()
	plan := &planv0.Plan{DataSources: []*planv0.DataSource{
		{Format: "hook", SelectionMode: "setup", Location: "setup:echo one >> log"},
		{Format: "hook", SelectionMode: "setup", Location: "setup:echo $TYPHON_RUN_ID >> log"},
		{Format: "hook", SelectionMode: "teardown", Location: "teardown:echo never >> log"},
	}}
	var out bytes.Buffer
	if err := runHooks(context.Background(), plan, "setup", dir, &out, "run-7"); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "log"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "one\nrun-7\n" {
		t.Fatalf("log = %q", got)
	}
	fail := &planv0.Plan{DataSources: []*planv0.DataSource{
		{Format: "hook", SelectionMode: "setup", Location: "setup:exit 4"},
		{Format: "hook", SelectionMode: "setup", Location: "setup:echo after >> log2"},
	}}
	if err := runHooks(context.Background(), fail, "setup", dir, &out, "r"); err == nil {
		t.Fatal("want an error from a failing hook")
	}
	if _, err := os.Stat(filepath.Join(dir, "log2")); err == nil {
		t.Fatal("a hook after a failing one ran")
	}
}

func TestGateCIProfile(t *testing.T) {
	g, err := parseGates([]string{"ci", "interrupted_journey_rate=lte:0.1"})
	if err != nil {
		t.Fatal(err)
	}
	if g["p99_scheduler_lag"].Limit != 10_000_000 || g["missed_arrival_rate"].Limit != 0.01 || g["interrupted_journey_rate"].Limit != 0.1 {
		t.Fatalf("gates = %+v", g)
	}
}

func TestTeardownHooksAllRunAndFailuresJoin(t *testing.T) {
	dir := t.TempDir()
	plan := &planv0.Plan{DataSources: []*planv0.DataSource{
		{Format: "hook", SelectionMode: "teardown", Location: "teardown:exit 4"},
		{Format: "hook", SelectionMode: "teardown", Location: "teardown:echo after >> log"},
		{Format: "hook", SelectionMode: "setup", Location: "setup:echo never >> setup-log"},
	}}
	var out bytes.Buffer
	err := runTeardownHooks(context.Background(), plan, dir, &out, "r")
	if err == nil || !strings.Contains(err.Error(), "exit 4") {
		t.Fatalf("err = %v, want the failing hook", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "log")); err != nil {
		t.Fatal("the teardown hook after a failing one did not run")
	}
	if _, err := os.Stat(filepath.Join(dir, "setup-log")); err == nil {
		t.Fatal("a setup hook ran as teardown")
	}
}

func TestTeardownExit(t *testing.T) {
	td := errors.New("hook \"x\": exit status 4")
	var w bytes.Buffer
	if err := teardownExit(&w, nil, nil); err != nil {
		t.Fatalf("clean run: %v", err)
	}
	err := teardownExit(&w, nil, td)
	var exit *ExitError
	if !errors.As(err, &exit) || exit.Code != 3 || !strings.Contains(err.Error(), "teardown hook failed") {
		t.Fatalf("passing run with failed teardown: %v", err)
	}
	failed := &ExitError{Code: 1}
	if got := teardownExit(&w, failed, td); got != failed {
		t.Fatalf("a failing verdict must keep its code, got %v", got)
	}
	if !strings.Contains(w.String(), "warning: teardown hook failed") {
		t.Fatalf("no warning printed: %q", w.String())
	}
}

func TestRunExitsThreeWhenTeardownHookFails(t *testing.T) {
	srv := dxTarget(t)
	dir := t.TempDir()
	scenario := filepath.Join(dir, "s.yaml")
	dxWrite(t, scenario, "name: s\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nhooks:\n  teardown: [\"exit 4\", \"echo cleaned > cleaned\"]\nscenarios:\n  - name: a\n    workload: constant:2/s\n    steps:\n      - {name: g, op: http, kind: get, url: "+srv.URL+"/}\n      - end: true\n")
	stdout, stderr, code := dxRun(t, nil, "run", scenario, "--out", filepath.Join(dir, "ev"), "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off")
	if code != 3 || !strings.Contains(stderr, "teardown hook failed") {
		t.Fatalf("exit %d, stderr %s", code, stderr)
	}
	if !strings.Contains(stdout, `"schema_version"`) {
		t.Fatalf("the verdict JSON is missing from stdout: %s", stdout)
	}
	if _, err := os.Stat(filepath.Join(dir, "cleaned")); err != nil {
		t.Fatal("the second teardown hook did not run")
	}
}
