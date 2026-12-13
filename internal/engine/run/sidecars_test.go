package run

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/contracts"
	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/extadapter"
	"github.com/dipjyotimetia/typhon/pkg/adaptersdk"
)

// lookupAdapter is a sidecar offering one kind, "lookup", that records
// what the engine sent it.
type lookupAdapter struct {
	mu       sync.Mutex
	config   map[string]string
	secrets  map[string]string
	payloads []string
	deadline int64
}

func (l *lookupAdapter) Describe(context.Context) (*adapterv0.AdapterDescriptor, error) {
	return &adapterv0.AdapterDescriptor{Name: "lookup", ContractVersion: contracts.Version, SessionModel: "none",
		Kinds: []*adapterv0.OperationKind{{Name: "lookup", InteractionShape: "Call"}}}, nil
}

func (l *lookupAdapter) Validate(context.Context, *adapterv0.ValidateRequest) (*adapterv0.ValidateResponse, error) {
	return &adapterv0.ValidateResponse{Ok: true}, nil
}

func (l *lookupAdapter) Prepare(_ context.Context, req *adapterv0.PrepareRequest) (*adapterv0.PrepareResponse, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.config, l.secrets = req.GetConfig(), req.GetSecrets()
	return &adapterv0.PrepareResponse{Ready: true}, nil
}

func (l *lookupAdapter) Execute(_ context.Context, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	l.mu.Lock()
	l.payloads = append(l.payloads, string(op.GetPayload()))
	l.deadline = op.GetDeadlineMonoNano()
	l.mu.Unlock()
	return &adapterv0.Outcome{OpId: op.GetOpId(), Status: adapterv0.Status_OK, CapturesJson: []byte(`{"id":"42"}`)}, nil
}

func (l *lookupAdapter) Shutdown(context.Context, *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	return &adapterv0.ShutdownResponse{}, nil
}

// serveSidecar serves h on a fresh unix socket until the test ends.
func serveSidecar(t *testing.T, h adaptersdk.Handler) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "pf-sc-")
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "a.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = adaptersdk.Serve(ctx, lis, h) }()
	t.Cleanup(func() { cancel(); <-done; _ = os.RemoveAll(dir) })
	return sock
}

func compileIn(t *testing.T, dir, src string) *planv0.Plan {
	t.Helper()
	p := filepath.Join(dir, "plan.yaml")
	if err := os.WriteFile(p, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{p}, compiler.Options{})
	if err != nil {
		t.Fatalf("compile: %v %v", err, diags)
	}
	return plan
}

const sidecarPlan = `name: side
seed: 1
hardEnd: 1s
allowHosts: [127.0.0.1]
adapters:
  orders-db:
    sidecar: SIDECAR
    kinds: [KINDS]
    defaultTimeout: 3s
    options: {region: eu, pool: 8, token: 'secret://env/PF_SC_TEST_TOKEN'}
scenarios:
  - name: s
    workload: constant:20/s
    overload: Drop
    slots: 1
    steps:
      - name: find
        op: orders-db
        kind: KIND
        payload: {sql: "SELECT 1", args: [42]}
      - end: true
`

func sidecarYAML(sidecar, kind string) string {
	r := strings.NewReplacer("SIDECAR", sidecar, "KINDS", kind, "KIND", kind)
	return r.Replace(sidecarPlan)
}

// An adapter the plan declares is dialled, prepared with its own options
// (secrets resolved, the engine's launch keys stripped), sent its ops by
// adapter rather than by kind, with payloads as written, and recorded in
// adapters.json.
func TestDeclaredSidecarAdapterRunsTheOps(t *testing.T) {
	t.Setenv("PF_SC_TEST_TOKEN", "s3cret")
	h := &lookupAdapter{}
	sock := serveSidecar(t, h)
	dir := t.TempDir()
	plan := compileIn(t, dir, sidecarYAML("{socket: "+sock+"}", "lookup"))
	sum, err := Execute(context.Background(), Config{Plan: plan, BaseDir: dir, OutDir: filepath.Join(dir, "out"), AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	if n := sum.Counters["s.find.latency_nano.total"]; n == 0 || sum.Counters["s.find.latency_nano.errors"] != 0 {
		t.Fatalf("find total %d errors %d", n, sum.Counters["s.find.latency_nano.errors"])
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.config["region"] != "eu" || h.config["pool"] != "8" || h.secrets["token"] != "s3cret" || h.config["token"] != "" {
		t.Fatalf("prepare config %v secrets %v", h.config, h.secrets)
	}
	for k := range h.config {
		if strings.HasPrefix(k, extadapter.ReservedPrefix) {
			t.Fatalf("engine key %s reached the adapter", k)
		}
	}
	if len(h.payloads) == 0 {
		t.Fatal("no ops reached the sidecar")
	}
	var body map[string]any
	if err := json.Unmarshal([]byte(h.payloads[0]), &body); err != nil {
		t.Fatalf("payload %q: %v", h.payloads[0], err)
	}
	if body["sql"] != "SELECT 1" || body["headers"] != nil {
		t.Fatalf("payload %v: want the step's payload, with no HTTP Idempotency-Key header added", body)
	}
	// defaultTimeout 3s, not the run's op default, bounds each op.
	if left := time.Until(time.Unix(0, h.deadline)); left < 2*time.Second || left > 4*time.Second {
		t.Fatalf("op deadline %v away, want about the adapter's 3s defaultTimeout", left)
	}
	raw, err := os.ReadFile(filepath.Join(sum.BundleDir, "adapters.json"))
	if err != nil {
		t.Fatal(err)
	}
	var ads map[string]map[string]any
	_ = json.Unmarshal(raw, &ads)
	if ads["orders-db"]["socket"] != sock {
		t.Fatalf("adapters.json %s", raw)
	}
}

// A kind the sidecar does not offer stops the run before any load.
func TestDeclaredSidecarMissingKindStopsTheRun(t *testing.T) {
	sock := serveSidecar(t, &lookupAdapter{})
	dir := t.TempDir()
	plan := compileIn(t, dir, sidecarYAML("{socket: "+sock+"}", "scan"))
	_, err := Execute(context.Background(), Config{Plan: plan, BaseDir: dir, OutDir: filepath.Join(dir, "out"), AllowHosts: []string{"127.0.0.1"}})
	if err == nil || !strings.Contains(err.Error(), `does not offer kind "scan"`) {
		t.Fatalf("err = %v", err)
	}
}

// A command sidecar runs only when adapters.lock pins its binary; --lab
// may run an unpinned one with a warning, and a changed binary never runs.
func TestDeclaredSidecarCommandMustBePinned(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the echo adapter")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin", "echo-adapter")
	cmd := exec.Command("go", "build", "-buildvcs=false", "-o", bin, "./examples/echo-adapter/go")
	cmd.Dir = moduleRootDir(t)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Skipf("cannot build echo adapter: %v: %s", err, out)
	}
	src := strings.Replace(sidecarYAML("{command: [./bin/echo-adapter]}", "echo"), "payload: {sql: \"SELECT 1\", args: [42]}", "payload: {msg: hi}", 1)
	src = strings.Replace(src, ", token: 'secret://env/PF_SC_TEST_TOKEN'", "", 1)
	plan := compileIn(t, dir, src)
	run := func(lab bool) (Summary, string, error) {
		var status strings.Builder
		sum, err := Execute(context.Background(), Config{Plan: plan, BaseDir: dir, Lab: lab, Status: &status, NoProgress: true,
			OutDir: filepath.Join(t.TempDir(), "out"), AllowHosts: []string{"127.0.0.1"}})
		return sum, status.String(), err
	}
	if _, _, err := run(false); err == nil || !strings.Contains(err.Error(), "is not pinned") {
		t.Fatalf("unpinned: err = %v", err)
	}
	// Ops ran and none failed. The exit code is not checked: on a loaded
	// machine a validity gate (scheduler lag) may fail a 1s run.
	sum, status, err := run(true)
	if err != nil || !strings.Contains(status, "does not pin") || sum.Counters["s.find.latency_nano.total"] == 0 || sum.Counters["s.find.latency_nano.errors"] != 0 {
		t.Fatalf("lab unpinned: err %v status %q counters %v", err, status, sum.Counters)
	}
	digest, err := extadapter.FileDigest(bin)
	if err != nil {
		t.Fatal(err)
	}
	writeLockFile(t, dir, "orders-db", digest)
	sum, _, err = run(false)
	if err != nil || sum.Counters["s.find.latency_nano.total"] == 0 || sum.Counters["s.find.latency_nano.errors"] != 0 {
		t.Fatalf("pinned: err %v counters %v", err, sum.Counters)
	}
	writeLockFile(t, dir, "orders-db", strings.Repeat("0", 64))
	if _, _, err := run(true); err == nil || !strings.Contains(err.Error(), "digest mismatch") {
		t.Fatalf("changed binary: err = %v (a mismatch fails even in --lab)", err)
	}
}

func writeLockFile(t *testing.T, dir, name, digest string) {
	t.Helper()
	raw, _ := json.Marshal(extadapter.Lock{Adapters: []extadapter.LockEntry{{Name: name, Digest: digest}}})
	if err := os.WriteFile(filepath.Join(dir, extadapter.LockFile), raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

func moduleRootDir(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal(errors.New("no go.mod"))
		}
		dir = parent
	}
}

// Sidecars do not inherit the engine's own settings (a worker's join
// secret or token), only the rest of the environment.
func TestSidecarEnvDropsEngineSecrets(t *testing.T) {
	t.Setenv("TYPHON_SECRET", "join")
	t.Setenv("PULSEFORGE_TOKEN", "legacy")
	t.Setenv("SPANNER_EMULATOR_HOST", "localhost:9010")
	env := strings.Join(sidecarEnv(), "\n")
	if strings.Contains(env, "TYPHON_SECRET") || strings.Contains(env, "PULSEFORGE_TOKEN") || !strings.Contains(env, "SPANNER_EMULATOR_HOST=localhost:9010") {
		t.Fatalf("sidecar env:\n%s", env)
	}
}
