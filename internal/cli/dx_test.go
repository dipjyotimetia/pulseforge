package cli

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/compiler"
	"google.golang.org/protobuf/proto"
)

// runCLI runs the command tree with args and returns stdout, stderr and the
// exit code Execute would give.
func dxRun(t *testing.T, ctx context.Context, args ...string) (string, string, int) {
	t.Helper()
	root := newRoot()
	var out, errb dxBuffer
	root.SetArgs(args)
	root.SetOut(&out)
	root.SetErr(&errb)
	if ctx == nil {
		ctx = context.Background()
	}
	err := root.ExecuteContext(ctx)
	code := 0
	if err != nil {
		code = 3
		if e, ok := err.(*ExitError); ok {
			code = e.ExitCode()
		}
		errb.WriteString(err.Error() + "\n")
	}
	return out.String(), errb.String(), code
}

type dxBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *dxBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *dxBuffer) WriteString(p string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.b.WriteString(p)
}

func (s *dxBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func dxWrite(t *testing.T, path, data string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
}

func dxTarget(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// C9: init reports a kept file as kept; a --target starter judges that URL.
func TestInitKeepsAndTargets(t *testing.T) {
	dir := t.TempDir()
	out, _, code := dxRun(t, nil, "init", dir, "--target", "http://127.0.0.1:9/health")
	if code != 0 || !strings.Contains(out, "wrote "+filepath.Join(dir, "scenario.yaml")) || !strings.Contains(out, "typhon run scenario.yaml") {
		t.Fatalf("init: %d\n%s", code, out)
	}
	if strings.Contains(out, "mock-server") {
		t.Errorf("with --target the mock server is not needed:\n%s", out)
	}
	raw, _ := os.ReadFile(filepath.Join(dir, "scenario.yaml"))
	for _, want := range []string{`url: "http://127.0.0.1:9/health"`, `allowHosts: ["127.0.0.1"]`, `{step: ping/get, p99: "<1s"}`} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("starter lacks %q:\n%s", want, raw)
		}
	}
	if _, _, code := dxRun(t, nil, "validate", filepath.Join(dir, "scenario.yaml")); code != 0 {
		t.Fatal("starter does not validate")
	}
	out, _, code = dxRun(t, nil, "init", dir)
	if code != 0 || !strings.Contains(out, "kept existing "+filepath.Join(dir, "scenario.yaml")) || strings.Contains(out, "wrote") {
		t.Fatalf("second init: %d\n%s", code, out)
	}
	if !strings.Contains(out, "mock-server") {
		t.Errorf("default target needs the mock server hint:\n%s", out)
	}
	fresh := t.TempDir()
	if _, _, code := dxRun(t, nil, "init", fresh); code != 0 {
		t.Fatal("default init failed")
	}
	if _, e, code := dxRun(t, nil, "validate", filepath.Join(fresh, "scenario.yaml")); code != 0 {
		t.Fatalf("default starter does not validate: %s", e)
	}
	if _, _, code := dxRun(t, nil, "init", dir, "--target", "ftp://x"); code != 3 {
		t.Fatal("non-http target accepted")
	}
}

// C1: the quick start works end to end against the demo server.
func TestQuickStartAgainstDemoServer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root := newRoot()
	var out dxBuffer
	root.SetArgs([]string{"demo-server", "--listen", "127.0.0.1:0"})
	root.SetOut(&out)
	root.SetErr(&out)
	done := make(chan error, 1)
	go func() { done <- root.ExecuteContext(ctx) }()
	var base string
	for i := 0; i < 200 && base == ""; i++ {
		if s := out.String(); strings.Contains(s, "demo server on ") {
			base = strings.Fields(strings.SplitN(s, "demo server on ", 2)[1])[0]
		}
		time.Sleep(10 * time.Millisecond)
	}
	if base == "" {
		t.Fatalf("demo server did not start: %s", out.String())
	}
	dir := t.TempDir()
	if _, _, code := dxRun(t, nil, "init", dir, "--target", base+"/control/health"); code != 0 {
		t.Fatal("init failed")
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	raw, _ := os.ReadFile(scenario)
	dxWrite(t, scenario, strings.Replace(string(raw), "hardEnd: 30s", "hardEnd: 2s", 1))
	stdout, stderr, code := dxRun(t, nil, "run", scenario, "--out", filepath.Join(dir, "evidence"), "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off")
	if code != 0 {
		t.Fatalf("run exit %d\n%s\n%s", code, stdout, stderr)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("demo server: %v", err)
	}
}

// C9: run --out refuses a non-empty directory unless --force, and --force
// never replaces files that are not evidence.
func TestRunOutRefusesNonEmptyDir(t *testing.T) {
	srv := dxTarget(t)
	dir := t.TempDir()
	scenario := filepath.Join(dir, "s.yaml")
	dxWrite(t, scenario, "name: s\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n  - name: a\n    workload: constant:2/s\n    steps:\n      - {name: g, op: http, kind: get, url: "+srv.URL+"/}\n      - end: true\n")
	ev := filepath.Join(dir, "ev")
	if _, e, code := dxRun(t, nil, "run", scenario, "--out", ev, "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off"); code != 0 {
		t.Fatalf("first run %d: %s", code, e)
	}
	_, e, code := dxRun(t, nil, "run", scenario, "--out", ev, "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off")
	if code != 3 || !strings.Contains(e, "not empty") || !strings.Contains(e, "--force") {
		t.Fatalf("second run into the same dir: %d %s", code, e)
	}
	if _, e, code := dxRun(t, nil, "run", scenario, "--out", ev, "--quiet", "--force", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off"); code != 0 {
		t.Fatalf("--force over an earlier bundle: %d %s", code, e)
	}
	mine := filepath.Join(dir, "mine")
	dxWrite(t, filepath.Join(mine, "notes.txt"), "keep me")
	if _, e, code := dxRun(t, nil, "run", scenario, "--out", mine, "--force", "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off"); code != 3 || !strings.Contains(e, "not typhon evidence") {
		t.Fatalf("--force over user files: %d %s", code, e)
	}
	if raw, _ := os.ReadFile(filepath.Join(mine, "notes.txt")); string(raw) != "keep me" {
		t.Fatal("user file touched")
	}
}

// C9: diagnostics are printed once.
func TestDiagnosticsPrintedOnce(t *testing.T) {
	dir := t.TempDir()
	scenario := filepath.Join(dir, "bad.yaml")
	dxWrite(t, scenario, "name: b\nhardEnd: 1s\nscenarios:\n  - name: a\n    workload: nope\n    steps:\n      - end: true\n")
	for _, cmd := range []string{"run", "compile", "plan", "validate"} {
		_, e, code := dxRun(t, nil, cmd, scenario, "--out", filepath.Join(dir, cmd))
		if cmd == "plan" || cmd == "validate" {
			_, e, code = dxRun(t, nil, cmd, scenario)
		}
		if code != 3 || strings.Count(e, "unknown workload") != 1 || !strings.Contains(e, "1 problem in the scenario") {
			t.Errorf("%s: exit %d, stderr:\n%s", cmd, code, e)
		}
	}
}

// C3: a compiled plan.pb runs and validates like its YAML.
func TestRunAndValidateCompiledPlan(t *testing.T) {
	srv := dxTarget(t)
	dir := t.TempDir()
	scenario := filepath.Join(dir, "s.yaml")
	dxWrite(t, scenario, "name: s\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n  - name: a\n    workload: constant:2/s\n    steps:\n      - {name: g, op: http, kind: get, url: "+srv.URL+"/}\n      - end: true\n")
	pb := filepath.Join(dir, "plan.pb")
	digest, e, code := dxRun(t, nil, "compile", scenario, "-o", pb)
	if code != 0 {
		t.Fatalf("compile: %s", e)
	}
	out, e, code := dxRun(t, nil, "validate", pb)
	if code != 0 || !strings.Contains(out, "valid (compiled plan "+strings.TrimSpace(digest)+")") {
		t.Fatalf("validate plan.pb: %d %s %s", code, out, e)
	}
	if out, e, code := dxRun(t, nil, "run", pb, "--out", filepath.Join(dir, "ev"), "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off"); code != 0 {
		t.Fatalf("run plan.pb: %d %s %s", code, out, e)
	}
	plan, _, err := compiler.Load([]string{pb}, compiler.Options{})
	if err != nil || plan.GetHeader().GetName() != "s" {
		t.Fatalf("load: %v", err)
	}
	raw, _ := proto.Marshal(plan)
	raw[len(raw)-1] ^= 0xff
	dxWrite(t, pb, string(raw))
	if _, e, code := dxRun(t, nil, "validate", pb); code != 3 || e == "" {
		t.Fatalf("a damaged plan.pb must be refused: %d %s", code, e)
	}
}

// C4: /dev/null is not a terminal, so a run never prompts and says how to
// allow the host.
func TestNonInteractiveAllowlistError(t *testing.T) {
	devnull, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer devnull.Close()
	if isTerminal(devnull) {
		t.Fatal("/dev/null reported as a terminal")
	}
	old := os.Stdin
	os.Stdin = devnull
	defer func() { os.Stdin = old }()
	dir := t.TempDir()
	scenario := filepath.Join(dir, "s.yaml")
	dxWrite(t, scenario, "name: s\nhardEnd: 1s\nscenarios:\n  - name: a\n    workload: constant:1/s\n    steps:\n      - {name: g, op: http, kind: get, url: 'http://not-allowed.test/'}\n      - end: true\n")
	_, e, code := dxRun(t, nil, "run", scenario, "--out", filepath.Join(dir, "ev"))
	if code != 3 || !strings.Contains(e, "targets not allowlisted: not-allowed.test (use --allow") || strings.Contains(e, "[y/N]") {
		t.Fatalf("exit %d stderr:\n%s", code, e)
	}
}

// C2: capacity finds the knee of a target that fails above a rate.
func TestCapacityCommand(t *testing.T) {
	srv := dxTarget(t)
	dir := t.TempDir()
	scenario := filepath.Join(dir, "s.yaml")
	dxWrite(t, scenario, "name: s\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n  - name: a\n    workload: constant:1/s\n    inFlight: 64\n    steps:\n      - {name: g, op: http, kind: get, url: "+srv.URL+"/}\n      - end: true\n"+
		"metrics:\n  - {scenario: a, step: g}\nthresholds:\n  - {metric: 0, statistic: count, comparison: lte, limit: 12}\n")
	out, e, code := dxRun(t, nil, "capacity", scenario, "--low", "2", "--high", "30", "--rounds", "3", "--window", "500ms", "--out", filepath.Join(dir, "cap"), "--gate", "p99_scheduler_lag=off")
	// count <= 12 over 0.5s passes up to ~24/s: probes 16 (pass), 23 (pass), 26.5 (fail).
	if code != 0 || !strings.Contains(out, "probe 1       16.00/s  PASS") || !strings.Contains(out, "knee") {
		t.Fatalf("capacity: %d\n%s\n%s", code, out, e)
	}
	entries, _ := os.ReadDir(filepath.Join(dir, "cap"))
	if len(entries) != 3 {
		t.Fatalf("want one evidence dir per probe, got %d", len(entries))
	}
	if _, e, code := dxRun(t, nil, "capacity", scenario, "--high", "500000000", "--window", "1s", "--out", filepath.Join(dir, "cap2")); code != 3 || !strings.Contains(e, "--allow-high-load") {
		t.Fatalf("high load guard: %d %s", code, e)
	}
}

// C6: postman and openapi are wired into import.
func TestImportPostmanAndOpenAPI(t *testing.T) {
	dir := t.TempDir()
	pm := filepath.Join(dir, "c.json")
	dxWrite(t, pm, `{"info":{"name":"c","schema":"https://schema.getpostman.com/json/collection/v2.1.0/collection.json"},"item":[{"name":"r","request":{"method":"GET","url":"https://h.test/x"}}]}`)
	if out, e, code := dxRun(t, nil, "import", "postman", pm); code != 0 || !strings.Contains(out, "url: https://h.test/x") {
		t.Fatalf("postman: %d %s %s", code, out, e)
	}
	oa := filepath.Join(dir, "o.yaml")
	dxWrite(t, oa, "openapi: 3.0.0\ninfo: {title: t}\nservers: [{url: 'https://h.test'}]\npaths:\n  /y:\n    get:\n      responses: {'200': {description: ok}}\n")
	if out, e, code := dxRun(t, nil, "import", "openapi", oa); code != 0 || !strings.Contains(out, "url: https://h.test/y") {
		t.Fatalf("openapi: %d %s %s", code, out, e)
	}
}
