package provisioner

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/compiler"
	ce "github.com/dipjyotimetia/pulseforge/conformance/evidence"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"google.golang.org/protobuf/proto"
)

func TestManifestsNameTheRun(t *testing.T) {
	text, err := Manifests(ManifestSpec{
		Name: "load", Namespace: "perf", Image: "pulseforge:dev",
		RunID: "run-9", PlanDigest: "abc", ShardCount: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"kind: Deployment",
		"kind: Service",
		"kind: Job",
		"completionMode: Indexed",
		"-run",
		"run-9",
		"-plan-digest",
		"abc",
		"load-controller:7443",
		"completions: 3",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("manifest missing %q\n%s", want, text)
		}
	}
}

func TestLocalTwoWorkers(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	var mu sync.Mutex
	hits := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits[r.URL.Path]++
		mu.Unlock()
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)

	dir := t.TempDir()
	body := strings.ReplaceAll(`name: dist
seed: 1
hardEnd: 20s
allowHosts: ["127.0.0.1"]
scenarios:
  - name: ping
    workload: constant:20/s
    overload: Queue
    slots: 1
    inFlight: 8
    steps:
      - name: get
        op: http
        kind: get
        url: SERVER/ping
        timeout: 2s
      - end: true
`, "SERVER", srv.URL)
	scenario := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{scenario}, compiler.Options{})
	if err != nil {
		t.Fatalf("compile %v %v", err, diags)
	}
	raw, err := proto.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	planPath := filepath.Join(dir, "plan.pb")
	if err := os.WriteFile(planPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	digest, err := canonical.DigestHex(plan)
	if err != nil {
		t.Fatal(err)
	}
	ctlBin := filepath.Join(dir, "controller")
	workerBin := filepath.Join(dir, "worker")
	build := func(out, pkg string) {
		t.Helper()
		cmd := exec.Command("go", "build", "-o", out, pkg)
		cmd.Dir = moduleRoot(t)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Run(); err != nil {
			t.Fatal(err)
		}
	}
	build(ctlBin, "./cmd/pulseforge-controller")
	build(workerBin, "./cmd/pulseforge-worker")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out := filepath.Join(dir, "evidence")
	err = (Local{
		ControllerBin: ctlBin,
		WorkerBin:     workerBin,
		PlanPath:      planPath,
		RunID:         "dist-run",
		OutDir:        out,
		Listen:        "127.0.0.1:0",
		ShardCount:    2,
		MaxArrivals:   4,
		Allow:         "127.0.0.1",
		PlanDigest:    digest,
	}).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := ce.ValidateBundleDir(out); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if hits["/ping"] < 2 {
		t.Fatalf("hits %v", hits)
	}
}

func moduleRoot(t *testing.T) string {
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
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
}
