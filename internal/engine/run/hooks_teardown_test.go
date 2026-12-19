package run

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// A teardown hook that fails does not stop the ones after it, and its error
// reaches the caller in the Summary without changing the verdict.
func TestTeardownHookFailureIsReturned(t *testing.T) {
	srv := latencyServer(t)
	src := "name: td\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\n" +
		"hooks:\n  teardown: [\"first\", \"second\"]\n" +
		"scenarios:\n  - name: a\n    workload: constant:2/s\n    steps:\n" +
		"      - {name: g, op: http, kind: get, url: " + srv.URL + "/fast}\n      - end: true\n"
	plan := compileYAML(t, src)
	var mu sync.Mutex
	var ran []string
	sum, err := Execute(context.Background(), Config{
		Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, HardEnd: time.Second,
		Gates: map[string]verdict.Gate{},
		Hook: func(_ context.Context, command string) error {
			mu.Lock()
			defer mu.Unlock()
			ran = append(ran, command)
			if strings.HasSuffix(command, "first") {
				return errors.New("hook first: exit status 4")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ran) != 2 {
		t.Fatalf("teardown hooks run = %v, want both", ran)
	}
	if sum.TeardownErr == nil || !strings.Contains(sum.TeardownErr.Error(), "first") {
		t.Fatalf("TeardownErr = %v, want the first hook's failure", sum.TeardownErr)
	}
	if sum.ExitCode != 0 {
		t.Fatalf("exit %d: a teardown failure must not change the verdict", sum.ExitCode)
	}
}
