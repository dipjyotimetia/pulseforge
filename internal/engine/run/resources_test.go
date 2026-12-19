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
// --allow-low-fd-limit asks to run it anyway.
func TestPreflightOpenFiles(t *testing.T) {
	old := noFileLimit
	t.Cleanup(func() { noFileLimit = old })
	noFileLimit = func() uint64 { return 600 }
	plan := compileYAML(t, "name: fd\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    users: {count: 2000}\n    steps:\n      - {name: get, op: http, kind: get, url: 'http://127.0.0.1:1/'}\n")
	err := preflightResources(Config{Plan: plan})
	if err == nil || !strings.Contains(err.Error(), "open-files limit of 600") || !strings.Contains(err.Error(), "--allow-low-fd-limit") {
		t.Fatalf("err %v, want a refusal naming the limit and the flag", err)
	}
	// --allow-high-load (the arrival typo guard) no longer lifts it.
	if err := preflightResources(Config{Plan: plan, AllowHighLoad: true}); err == nil {
		t.Fatal("--allow-high-load lifted the open-files refusal")
	}
	var status bytes.Buffer
	if err := preflightResources(Config{Plan: plan, AllowLowFDLimit: true, Status: &status}); err != nil {
		t.Fatalf("--allow-low-fd-limit: %v", err)
	}
	if !strings.Contains(status.String(), "generator_resource_faults") {
		t.Fatalf("--allow-low-fd-limit should still warn: %q", status.String())
	}
	noFileLimit = func() uint64 { return 2500 }
	status.Reset()
	if err := preflightResources(Config{Plan: plan, Status: &status}); err != nil || !strings.Contains(status.String(), "open-files limit of 2500") {
		t.Fatalf("near the limit: err %v, status %q", err, status.String())
	}
	noFileLimit = func() uint64 { return 1 << 20 }
	status.Reset()
	if err := preflightResources(Config{Plan: plan, Status: &status}); err != nil || strings.Contains(status.String(), "open-files") {
		t.Fatalf("far under the limit: err %v, status %q", err, status.String())
	}
}

// Protocols that pool a few connections per target (gRPC), or HTTP that
// may multiplex over HTTP/2 (https), are not refused for their user
// count: at most a warning, and generator_resource_faults decides if the
// limit is hit (M3). WebSocket users each hold a connection.
func TestPreflightOpenFilesByProtocol(t *testing.T) {
	old := noFileLimit
	t.Cleanup(func() { noFileLimit = old })
	noFileLimit = func() uint64 { return 600 }
	head := "name: fd\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n  - name: s\n    users: {count: 2000}\n    steps:\n"
	for _, tc := range []struct {
		name, step string
		refuse     bool
	}{
		{"grpc", "      - {name: call, op: grpc, kind: unary, url: '{\"target\":\"127.0.0.1:1\",\"method\":\"/echo.Echo/Echo\"}'}\n", false},
		{"https", "      - {name: get, op: http, kind: get, url: 'https://127.0.0.1:1/'}\n", false},
		{"websocket", "      - {name: ws, op: websocket, kind: ws_connect, url: 'ws://127.0.0.1:1/'}\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := compileYAML(t, head+tc.step)
			var status bytes.Buffer
			err := preflightResources(Config{Plan: plan, Status: &status})
			if tc.refuse != (err != nil) {
				t.Fatalf("refused=%v (%v), want %v; status %q", err != nil, err, tc.refuse, status.String())
			}
			if tc.name == "https" && !strings.Contains(status.String(), "may need") {
				t.Fatalf("https: want a warning, got %q", status.String())
			}
			if tc.name == "grpc" && status.Len() > 0 && strings.Contains(status.String(), "open-files") {
				t.Fatalf("grpc: no open-files warning expected, got %q", status.String())
			}
		})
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

// The first interval's longest GC pause is its own: pauses before the
// sampler's baseline (setup, compile) are not counted.
func TestGenSamplerBaselinesGCPauses(t *testing.T) {
	for range 3 {
		runtime.GC()
		s := newGenSampler()
		g := map[string]uint64{}
		s.sample(g)
		if _, ok := g[iev.GenGCPauseMax]; !ok {
			return
		}
		// Another GC may have run in between; try again.
	}
	t.Fatal("a GC pause from before the baseline was reported in the first sample")
}

