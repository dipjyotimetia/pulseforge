package cli_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/cli"
)

func TestProvisionSecureDefaults(t *testing.T) {
	dir := t.TempDir()
	if code := cli.Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	out := filepath.Join(dir, "run.yaml")
	code := cli.Execute([]string{"provision", "--image", "pulseforge:dev", "--workers", "2", "--out", out,
		"--node-selector", "pool=load", "--tolerations", "dedicated=load:NoSchedule", "--priority-class", "high",
		"--service-account", "pf", "--worker-resources", "limits.memory=2Gi", "--metrics-namespace", "monitoring",
		"--service-monitor", "--linger", "5m", scenario})
	if code != 0 {
		t.Fatalf("provision %d", code)
	}
	fi, err := os.Stat(out)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("a manifest holding a TLS key must be owner-only, got %v", fi.Mode().Perm())
	}
	body, _ := os.ReadFile(out)
	for _, want := range []string{"kind: NetworkPolicy", "kubernetes.io/tls", "--tls-cert", "kind: ServiceMonitor",
		"priorityClassName: high", "serviceAccountName: pf", "memory: 2Gi", "--linger", "kubectl apply --server-side", "pulseforge/run-id="} {
		if !strings.Contains(string(body), want) {
			t.Fatalf("manifest lacks %q", want)
		}
	}
	if code := cli.Execute([]string{"provision", "--image", "x", "--worker-resources", "limits.gpu=1", scenario}); code != 3 {
		t.Fatalf("bad resources must be a usage error, got %d", code)
	}
	plain := filepath.Join(dir, "plain.yaml")
	if code := cli.Execute([]string{"provision", "--image", "x", "--insecure-plaintext", "--out", plain, scenario}); code != 0 {
		t.Fatalf("plaintext provision %d", code)
	}
	body, _ = os.ReadFile(plain)
	if strings.Contains(string(body), "kubernetes.io/tls") || !strings.Contains(string(body), "WARNING: INSECURE") {
		t.Fatal("--insecure-plaintext must render no TLS Secret and warn")
	}
}
