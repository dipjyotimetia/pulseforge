package cli

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A strict execution runs end to end through the CLI, and collect reads
// the same verdict back from the evidence directory, from an exported
// copy and from a tar stream. The same execution id is never admitted
// twice, and a directory that cannot be read is a collection error (4).
func TestStrictExecutionCollect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	dir := t.TempDir()
	scenario := filepath.Join(dir, "fleet.yaml")
	src := "name: fleet\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:10/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	evidence := filepath.Join(dir, "evidence")
	const id = "xclitest"
	t.Setenv("TYPHON_SECRET", "fleet-secret-0123456789abcdef0123456789")
	t.Setenv("TYPHON_EXECUTION_ID", id)
	ctrl := make(chan int, 1)
	go func() {
		// Strict collection, not generator timing: timing gates off.
		ctrl <- Execute([]string{"controller", "--auto", "--listen", addr, "--workers", "2",
			"--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off", "--gate", "missed_arrival_rate=off",
			"--evidence-dir", evidence, "--register-timeout", "30s", "--finish-grace", "30s", scenario})
	}()
	workers := make(chan int, 2)
	for _, sub := range []string{"w1", "w2"} {
		go func(sub string) {
			workers <- Execute([]string{"worker", "--controller", addr, "--subject", sub, scenario})
		}(sub)
	}
	for range 2 {
		select {
		case code := <-workers:
			if code != 0 {
				t.Fatalf("worker exit %d", code)
			}
		case <-time.After(60 * time.Second):
			t.Fatal("worker timed out")
		}
	}
	var code int
	select {
	case code = <-ctrl:
	case <-time.After(60 * time.Second):
		t.Fatal("controller timed out")
	}
	if code != 0 && code != 2 {
		t.Fatalf("controller exit %d", code)
	}
	if _, err := os.Stat(filepath.Join(evidence, "fleet")); !os.IsNotExist(err) {
		t.Fatalf("strict run wrote under the plan name: %v", err)
	}
	execDir := filepath.Join(evidence, id)
	collect := func(args ...string) (int, string, string) {
		var out, errOut bytes.Buffer
		c := execute(context.Background(), append([]string{"collect"}, args...), &out, &errOut)
		return c, out.String(), errOut.String()
	}
	got, out, _ := collect(execDir, "--json")
	var res struct {
		ExitCode    int    `json:"exit_code"`
		ExecutionID string `json:"execution_id"`
		Committed   bool   `json:"committed"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &res); err != nil {
		t.Fatalf("collect output %q: %v", out, err)
	}
	if got != code || res.ExitCode != code || res.ExecutionID != id || !res.Committed {
		t.Fatalf("collect exit %d %+v; controller exit %d", got, res, code)
	}
	copyDir := filepath.Join(dir, "export", id)
	if got, _, errOut := collect(execDir, "--out", copyDir); got != code {
		t.Fatalf("collect --out exit %d: %s", got, errOut)
	}
	if got, _, _ := collect(copyDir); got != code {
		t.Fatalf("collect of the exported copy exit %d, want %d", got, code)
	}
	got, tarOut, errOut := collect(execDir, "--tar")
	if got != code || !strings.Contains(errOut, id) {
		t.Fatalf("collect --tar exit %d, stderr %q", got, errOut)
	}
	tr := tar.NewReader(strings.NewReader(tarOut))
	names := map[string]bool{}
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		names[h.Name] = true
	}
	for _, want := range []string{id + "/admission.json", id + "/start-intent.json", id + "/final.json", id + "/merged/summary.json", id + "/workers/slot-000.receipt.json"} {
		if !names[want] {
			t.Errorf("tar has no %s", want)
		}
	}
	// The same execution is never admitted again, and the refused attempt
	// leaves the committed evidence as it was.
	before, _ := os.ReadFile(filepath.Join(execDir, "final.json"))
	if c := Execute([]string{"controller", "--auto", "--listen", "127.0.0.1:0", "--workers", "1",
		"--evidence-dir", evidence, "--register-timeout", "1s", scenario}); c != 3 {
		t.Fatalf("second admission of %s exit %d, want 3", id, c)
	}
	if after, _ := os.ReadFile(filepath.Join(execDir, "final.json")); !bytes.Equal(before, after) {
		t.Fatal("refused admission changed final.json")
	}
	if got, _, _ := collect(filepath.Join(evidence, "missing")); got != 4 {
		t.Fatalf("collect of a missing directory exit %d, want 4", got)
	}
}

// provision --strict prints a fresh execution id before anything is
// submitted, renders every object under it, and mints a join token whose
// subject is that id, so the workers can register with it.
func TestProvisionStrict(t *testing.T) {
	dir := t.TempDir()
	scenario := filepath.Join(dir, "s.yaml")
	src := "name: demo\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:1/s\n    overload: Drop\n    slots: 1\n    inFlight: 1\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: http://127.0.0.1:1/\n        timeout: 1s\n      - end: true\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	pinned := "ghcr.io/example/typhon@sha256:" + strings.Repeat("ab", 32)
	t.Setenv("TYPHON_SECRET", "fleet-secret-0123456789abcdef0123456789")
	ids := map[string]bool{}
	for range 2 {
		var out, errOut bytes.Buffer
		code := execute(context.Background(), []string{"provision", "--strict", "--image", pinned, "--evidence-size", "1Gi",
			"--insecure-plaintext", "--mint-join-token", "--workers", "2", scenario}, &out, &errOut)
		if code != 0 {
			t.Fatalf("provision --strict exit %d: %s", code, errOut.String())
		}
		var id string
		for line := range strings.SplitSeq(errOut.String(), "\n") {
			if v, ok := strings.CutPrefix(line, "execution id: "); ok {
				id = v
			}
		}
		if id == "" || ids[id] {
			t.Fatalf("execution id %q (seen %v)\n%s", id, ids, errOut.String())
		}
		ids[id] = true
		yaml := out.String()
		if !strings.Contains(yaml, "typhon-"+id+"-controller") || !strings.Contains(yaml, "kubectl create -f") {
			t.Fatalf("manifest is not scoped to %s", id)
		}
		if strings.Contains(yaml, "typhon-demo-") {
			t.Fatal("strict manifest names objects after the scenario")
		}
		if !strings.Contains(yaml, "join:"+id+"|") && !strings.Contains(yaml, "|"+id+"|") {
			t.Fatalf("join token not scoped to %s", id)
		}
	}
	var errOut bytes.Buffer
	if code := execute(context.Background(), []string{"provision", "--strict", "--image", "typhon:dev", "--evidence-size", "1Gi", scenario}, io.Discard, &errOut); code != 3 {
		t.Fatalf("strict provision with an unpinned image exit %d", code)
	}
}
