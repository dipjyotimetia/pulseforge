package cli_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/cli"
	"github.com/dipjyotimetia/pulseforge/internal/controller"
)

const longSecret = "cli-test-secret-0123456789abcdef0123456789"

func initScenario(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if code := cli.Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	return filepath.Join(dir, "scenario.yaml")
}

// D3: --workers 0 is refused instead of running every worker unsharded.
func TestControllerRejectsZeroWorkers(t *testing.T) {
	scenario := initScenario(t)
	if code := cli.Execute([]string{"controller", "--listen", "127.0.0.1:0", "--secret", longSecret, "--workers", "0", scenario}); code != 3 {
		t.Fatalf("--workers 0 exit %d, want 3", code)
	}
}

// H12: a secret under 32 bytes is refused everywhere it keys tokens.
func TestShortSecretRefused(t *testing.T) {
	scenario := initScenario(t)
	if code := cli.Execute([]string{"controller", "--listen", "127.0.0.1:0", "--secret", "short-secret", scenario}); code != 3 {
		t.Fatalf("controller exit %d", code)
	}
	if code := cli.Execute([]string{"token", "--secret", "short-secret", "--subject", "x"}); code != 3 {
		t.Fatalf("token exit %d", code)
	}
}

// D1: a lease TTL a worker cannot keep renewed is refused.
func TestControllerRejectsTinyLeaseTTL(t *testing.T) {
	scenario := initScenario(t)
	if code := cli.Execute([]string{"controller", "--listen", "127.0.0.1:0", "--secret", longSecret, "--lease-ttl", "500ms", scenario}); code != 3 {
		t.Fatalf("exit %d", code)
	}
}

func captureStdout(t *testing.T, fn func() int) (string, int) {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	code := fn()
	_ = w.Close()
	os.Stdout = old
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(r)
	return buf.String(), code
}

// H12: join tokens expire (24h by default) and carry a nonce; static
// tokens can be given an expiry.
func TestTokenJoinExpiresAndStaticTTL(t *testing.T) {
	out, code := captureStdout(t, func() int {
		return cli.Execute([]string{"token", "--secret", longSecret, "--role", "join", "--subject", "demo", "--nonce", "0123456789abcdef"})
	})
	if code != 0 {
		t.Fatalf("token exit %d", code)
	}
	id, err := controller.ParseToken(longSecret, strings.TrimSpace(out))
	if err != nil || id.Role != controller.RoleJoin || id.Run != "demo" || id.Subject != "0123456789abcdef" {
		t.Fatalf("join token %+v %v", id, err)
	}
	if left := time.Until(id.Expiry); left < 23*time.Hour || left > 25*time.Hour {
		t.Fatalf("join token expires in %s, want about 24h", left)
	}
	out, code = captureStdout(t, func() int {
		return cli.Execute([]string{"token", "--secret", longSecret, "--role", "viewer", "--subject", "alice", "--ttl", "1h"})
	})
	if code != 0 {
		t.Fatalf("viewer exit %d", code)
	}
	id, err = controller.ParseToken(longSecret, strings.TrimSpace(out))
	if err != nil || id.Subject != "alice" || id.Expiry.IsZero() {
		t.Fatalf("viewer token %+v %v", id, err)
	}
}

// S7: --mint-join-token --out over an existing world-readable file leaves
// it readable by its owner only.
func TestProvisionMintJoinOverwritesWithPrivateMode(t *testing.T) {
	scenario := initScenario(t)
	out := filepath.Join(t.TempDir(), "manifest.yaml")
	if err := os.WriteFile(out, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PULSEFORGE_SECRET", longSecret)
	if code := cli.Execute([]string{"provision", "--image", "img:1", "--mint-join-token", "--out", out, scenario}); code != 0 {
		t.Fatalf("provision exit %d", code)
	}
	st, err := os.Stat(out)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("manifest mode %o, want 600", st.Mode().Perm())
	}
	raw, _ := os.ReadFile(out)
	if !bytes.Contains(raw, []byte("pulseforge-starter-join")) || !bytes.Contains(raw, []byte("PULSEFORGE_JOIN_NONCE")) {
		t.Fatalf("manifest lacks the per-run join Secret or nonce:\n%s", raw)
	}
}

// D5: a controller reachable from other machines without TLS says so.
func TestControllerWarnsPlaintextNonLoopback(t *testing.T) {
	scenario := initScenario(t)
	oldIn, oldErr := os.Stdin, os.Stderr
	inR, inW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_ = inW.Close()
	errR, errW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdin, os.Stderr = inR, errW
	code := cli.Execute([]string{"controller", "--listen", "0.0.0.0:0", "--secret", longSecret, "--evidence-dir", t.TempDir(), scenario})
	_ = errW.Close()
	os.Stdin, os.Stderr = oldIn, oldErr
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(errR)
	if code != 0 {
		t.Fatalf("controller exit %d\n%s", code, buf.String())
	}
	if !strings.Contains(buf.String(), "WITHOUT TLS") {
		t.Fatalf("no plaintext warning:\n%s", buf.String())
	}
}

// A minted join token outlives a run longer than a day, so a pod that
// replaces an evicted worker late in a soak run can still register.
func TestProvisionMintJoinTokenOutlivesLongRun(t *testing.T) {
	scenario := initScenario(t)
	raw, err := os.ReadFile(scenario)
	if err != nil {
		t.Fatal(err)
	}
	long := []byte("hardEnd: 48h\n")
	if bytes.Contains(raw, []byte("hardEnd:")) {
		lines := strings.Split(string(raw), "\n")
		for i, l := range lines {
			if strings.HasPrefix(l, "hardEnd:") {
				lines[i] = strings.TrimSpace(string(long))
			}
		}
		raw = []byte(strings.Join(lines, "\n"))
	} else {
		raw = append(long, raw...)
	}
	if err := os.WriteFile(scenario, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "manifest.yaml")
	t.Setenv("PULSEFORGE_SECRET", longSecret)
	if code := cli.Execute([]string{"provision", "--image", "img:1", "--mint-join-token", "--out", out, scenario}); code != 0 {
		t.Fatalf("provision exit %d", code)
	}
	manifest, _ := os.ReadFile(out)
	var token string
	for l := range strings.SplitSeq(string(manifest), "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(l), "token: "); ok {
			token = strings.Trim(v, `"'`)
		}
	}
	if token == "" {
		t.Fatalf("no join token in the manifest:\n%s", manifest)
	}
	id, err := controller.ParseToken(longSecret, token)
	if err != nil {
		t.Fatal(err)
	}
	if left := time.Until(id.Expiry); left < 48*time.Hour {
		t.Fatalf("join token expires in %s, before the 48h run ends", left)
	}
}
