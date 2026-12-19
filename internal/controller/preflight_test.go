package controller

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/sysres"
)

// A worker checks its own share against its open-files limit as soon as
// it registers, so a share that cannot fit is refused before the fleet
// starts, not after it with its evidence missing (M3).
func TestWorkerPreflightShare(t *testing.T) {
	limit := sysres.NoFileLimit()
	if limit == 0 || limit > 1<<30 {
		t.Skip("no finite open-files limit here")
	}
	users := 4 * limit
	path := filepath.Join(t.TempDir(), "plan.yaml")
	src := "name: fd\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n  - name: s\n    users: {count: " +
		strconv.FormatUint(users, 10) + "}\n    steps:\n      - {name: ws, op: websocket, kind: ws_connect, url: 'ws://127.0.0.1:1/'}\n"
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{path}, compiler.Options{})
	if err != nil {
		t.Fatalf("compile: %v %v", err, diags)
	}
	whole := &workerv0.RunBinding{ShardCount: 1, VuShardCount: 1}
	if err := preflightShare(plan, whole, nil); err == nil || !strings.Contains(err.Error(), "open-files limit") {
		t.Fatalf("err %v, want an open-files refusal", err)
	}
	if err := preflightShare(plan, whole, func(c *run.Config) { c.AllowLowFDLimit = true }); err != nil {
		t.Fatalf("--allow-low-fd-limit: %v", err)
	}
	// An eighth of the users on each of eight workers fits.
	share := &workerv0.RunBinding{ShardCount: 8, VuShardId: 3, VuShardCount: 8}
	if err := preflightShare(plan, share, nil); err != nil {
		t.Fatalf("an eighth share: %v", err)
	}
}
