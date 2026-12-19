package run

import (
	"bytes"
	"runtime"
	"strings"
	"testing"

	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// Regression: 2,000 users under a 600 open-files limit failed 60% of
// their requests with "too many open files", blamed the target, and then
// could not write the bundle. Now the run is refused up front, unless
// --allow-high-load asks to run it anyway.
func TestPreflightOpenFiles(t *testing.T) {
	old := noFileLimit
	t.Cleanup(func() { noFileLimit = old })
	noFileLimit = func() uint64 { return 600 }
	plan := compileYAML(t, "name: fd\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    users: {count: 2000}\n    steps:\n      - {name: get, op: http, kind: get, url: 'http://127.0.0.1:1/'}\n")
	err := preflightResources(Config{Plan: plan})
	if err == nil || !strings.Contains(err.Error(), "open-files limit of 600") {
		t.Fatalf("err %v, want a refusal naming the limit", err)
	}
	var status bytes.Buffer
	if err := preflightResources(Config{Plan: plan, AllowHighLoad: true, Status: &status}); err != nil {
		t.Fatalf("--allow-high-load: %v", err)
	}
	noFileLimit = func() uint64 { return 2500 }
	status.Reset()
	if err := preflightResources(Config{Plan: plan, Status: &status}); err != nil || !strings.Contains(status.String(), "close to this process's open-files limit") {
		t.Fatalf("near the limit: err %v, status %q", err, status.String())
	}
	noFileLimit = func() uint64 { return 1 << 20 }
	status.Reset()
	if err := preflightResources(Config{Plan: plan, Status: &status}); err != nil || strings.Contains(status.String(), "open-files") {
		t.Fatalf("far under the limit: err %v, status %q", err, status.String())
	}
}

// Each interval carries the generator's open files, heap and GC pause.
func TestGenSamplerReadsHealth(t *testing.T) {
	s := newGenSampler()
	g := map[string]uint64{}
	s.sample(g)
	if g[iev.GenHeapBytes] == 0 {
		t.Fatalf("no %s: %v", iev.GenHeapBytes, g)
	}
	if _, ok := g[iev.GenOpenFiles]; !ok && runtime.GOOS == "linux" {
		t.Fatalf("no %s on linux: %v", iev.GenOpenFiles, g)
	}
	runtime.GC()
	g = map[string]uint64{}
	s.sample(g)
	if g[iev.GenGCPauseMax] == 0 {
		t.Fatalf("no %s after a GC: %v", iev.GenGCPauseMax, g)
	}
}
