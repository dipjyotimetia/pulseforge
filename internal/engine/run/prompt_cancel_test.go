package run_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/compiler"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
)

// Ctrl-C while the allow-list prompt waits for an answer must end Execute
// before the run starts: the CLI swallows the first SIGINT, and a terminal
// read does not watch ctx.
func TestAllowPromptHonoursCancel(t *testing.T) {
	dir := t.TempDir()
	scenario := filepath.Join(dir, "scenario.yaml")
	src := "name: promptcancel\nseed: 1\nhardEnd: 2s\nscenarios:\n" +
		"  - name: s\n    workload: constant:1/s\n    overload: Drop\n    slots: 1\n    inFlight: 1\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: http://unlisted.invalid/\n        timeout: 1s\n      - end: true\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{scenario}, compiler.Options{})
	if err != nil {
		t.Fatalf("compile: %v %v", err, diags)
	}
	asked := make(chan struct{})
	answer := make(chan bool)
	t.Cleanup(func() { close(answer) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type result struct {
		sum run.Summary
		err error
	}
	done := make(chan result, 1)
	go func() {
		sum, err := run.Execute(ctx, run.Config{
			Plan:        plan,
			MaxArrivals: 1,
			OutDir:      filepath.Join(dir, "evidence"),
			BaseDir:     dir,
			NoProgress:  true,
			Prompt: func(string) (bool, error) {
				close(asked)
				// A terminal read: it returns only when a line is typed.
				return <-answer, nil
			},
		})
		done <- result{sum, err}
	}()
	select {
	case <-asked:
	case <-time.After(5 * time.Second):
		t.Fatal("the prompt was never shown")
	}
	cancel() // Ctrl-C at the prompt
	select {
	case r := <-done:
		if !errors.Is(r.err, context.Canceled) || r.sum.ExitCode != 3 {
			t.Fatalf("Execute = exit %d, %v; want exit 3 and context.Canceled", r.sum.ExitCode, r.err)
		}
		if _, err := os.Stat(filepath.Join(dir, "evidence")); !os.IsNotExist(err) {
			t.Fatalf("a run that never started wrote evidence: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Execute still waits on the allow-list prompt 2s after its context was cancelled")
	}
}
