//go:build !windows

package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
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
