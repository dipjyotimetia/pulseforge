package cli_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dipjyotimetia/typhon/internal/cli"
)

// `local --out DIR` works "as in run": --out must be empty or new unless
// --force, which replaces an earlier run's evidence whole. Copying the
// merged evidence on top of whatever DIR holds would leave an earlier run's
// histograms beside the new ones, so `typhon report --text DIR` /
// compare / mock-server verify would read a mix of two runs. (controller
// --out shares fleetOutputs.)
func TestLocalOutMergesIntoStaleEvidence(t *testing.T) {
	restore := cli.SetWorkerExecutable(buildTyphon(t))
	defer restore()
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	dir := t.TempDir()
	scenario := filepath.Join(dir, "s.yaml")
	src := "name: outcheck\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:10/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n" +
		"metrics:\n  - {scenario: ping, step: get, measure: latency_nano}\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "out")
	stale := filepath.Join(out, "histograms", "ping.oldstep.latency_nano.pb")
	if err := os.MkdirAll(filepath.Dir(stale), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(out, "manifest.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stale, []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}
	code := cli.Execute([]string{"local", "--processes", "1", "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off",
		"--evidence-dir", filepath.Join(dir, "ev"), "--out", out, scenario})
	if _, err := os.Stat(stale); err == nil && code == 0 {
		t.Fatalf("local exit 0 and --out %s still holds the earlier run's %s next to this run's evidence (run refuses a non-empty --out)", out, filepath.Base(stale))
	}
	if code != 3 {
		t.Fatalf("local into a non-empty --out without --force: exit %d, want 3", code)
	}
	if _, err := os.Stat(stale); err != nil {
		t.Fatalf("a refused --out must be left alone: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "ev")); err == nil {
		t.Fatalf("a refused --out must be refused before the run starts, but --evidence-dir was written")
	}

	// A stray manifest does not authorize deleting unrelated files.
	if code := cli.Execute([]string{"local", "--processes", "1", "--quiet", "--out", out, "--force", scenario}); code != 3 {
		t.Fatalf("invalid manifest: exit %d", code)
	}
	if _, err := os.Stat(stale); err != nil {
		t.Fatal(err)
	}
	out = filepath.Join(dir, "fresh")

	code = cli.Execute([]string{"local", "--processes", "1", "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off",
		"--evidence-dir", filepath.Join(dir, "ev"), "--out", out, "--force", scenario})
	if code != 0 {
		t.Fatalf("local --force exit %d, want 0", code)
	}

	if _, err := os.Stat(filepath.Join(out, "fleet.json")); err != nil {
		t.Fatalf("local --force did not copy the merged evidence to --out: %v", err)
	}

	// --force also replaces an earlier `local --out` copy, which has
	// fleet.json rather than manifest.json.
	if code := cli.Execute([]string{"local", "--processes", "1", "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off",
		"--evidence-dir", filepath.Join(dir, "ev"), "--out", out, "--force", scenario}); code != 0 {
		t.Fatalf("local --force over an earlier local --out: exit %d, want 0", code)
	}
	notes := filepath.Join(out, "notes.txt")
	if err := os.WriteFile(notes, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if code := cli.Execute([]string{"local", "--processes", "1", "--quiet", "--out", out, "--force", scenario}); code != 3 {
		t.Fatalf("mixed fleet output: exit %d", code)
	}
	if _, err := os.Stat(notes); err != nil {
		t.Fatal(err)
	}
}

// Rerunning `local` for a plan of the same name (the usual edit-and-rerun
// loop) with the same --evidence-dir must neither mix the previous run's
// evidence into the new one nor overwrite it: each run gets its own
// evidence id and directory.
func TestLocalRerunKeepsStaleMergedEvidence(t *testing.T) {
	restore := cli.SetWorkerExecutable(buildTyphon(t))
	defer restore()
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	dir := t.TempDir()
	ev := filepath.Join(dir, "ev")
	for _, step := range []string{"first", "second"} {
		scenario := filepath.Join(dir, step+".yaml")
		src := "name: rerun\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
			"  - name: ping\n    workload: constant:10/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
			"      - name: " + step + "\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n" +
			"metrics:\n  - {scenario: ping, step: " + step + ", measure: latency_nano}\n"
		if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
		if code := cli.Execute([]string{"local", "--processes", "1", "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off",
			"--evidence-dir", ev, scenario}); code != 0 {
			t.Fatalf("%s run exit %d", step, code)
		}
	}
	// Each run keeps its own evidence directory: the second never mixes
	// in the first's histograms, and the first is not overwritten.
	dirs, err := filepath.Glob(filepath.Join(ev, "rerun-*"))
	if err != nil || len(dirs) != 2 {
		t.Fatalf("evidence dirs %v %v, want one per run", dirs, err)
	}
	var firsts, seconds int
	ids := map[string]bool{}
	for _, d := range dirs {
		raw, err := os.ReadFile(filepath.Join(d, "merged", "summary.json"))
		if err != nil {
			t.Fatal(err)
		}
		hasFirst := strings.Contains(string(raw), "ping.first.latency_nano")
		hasSecond := strings.Contains(string(raw), "ping.second.latency_nano")
		if hasFirst && hasSecond {
			t.Fatalf("%s mixes both runs' steps:\n%.600s", d, raw)
		}
		if hasFirst {
			firsts++
		}
		if hasSecond {
			seconds++
		}
		run, err := os.ReadFile(filepath.Join(d, "merged", "run.json"))
		if err != nil {
			t.Fatal(err)
		}
		var info struct {
			RunID   string `json:"run_id"`
			RunName string `json:"run_name"`
		}
		if err := json.Unmarshal(run, &info); err != nil {
			t.Fatal(err)
		}
		if info.RunName != "rerun" || info.RunID != filepath.Base(d) || ids[info.RunID] {
			t.Fatalf("merged run.json run_id %q run_name %q in %s", info.RunID, info.RunName, d)
		}
		ids[info.RunID] = true
	}
	if firsts != 1 || seconds != 1 {
		t.Fatalf("first run's evidence in %d dirs, second's in %d; want 1 and 1", firsts, seconds)
	}
}

// The run id is the plan's name: field, a path element under
// --evidence-dir (controller.Manager joins dir/runID/merged). A name with
// ".." must be refused, with nothing written outside --evidence-dir.
func TestLocalRunIDEscapesEvidenceDir(t *testing.T) {
	restore := cli.SetWorkerExecutable(buildTyphon(t))
	defer restore()
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	dir := t.TempDir()
	scenario := filepath.Join(dir, "s.yaml")
	src := "name: \"../escaped\"\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:10/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n" +
		"metrics:\n  - {scenario: ping, step: get, measure: latency_nano}\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	ev := filepath.Join(dir, "ev")
	code := cli.Execute([]string{"local", "--processes", "1", "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off",
		"--evidence-dir", ev, scenario})
	if _, err := os.Stat(filepath.Join(dir, "escaped", "merged")); err == nil {
		t.Fatalf("local (exit %d) wrote evidence to %s, outside --evidence-dir %s", code, filepath.Join(dir, "escaped"), ev)
	}
	if code != 3 {
		t.Fatalf("local with plan name %q: exit %d, want 3 (refused)", "../escaped", code)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != "s.yaml" && e.Name() != "ev" {
			t.Fatalf("refused run wrote %s outside --evidence-dir %s", filepath.Join(dir, e.Name()), ev)
		}
	}
}
