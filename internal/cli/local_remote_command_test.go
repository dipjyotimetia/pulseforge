package cli

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// `local --remote N` prints a command to paste on each remote machine. The
// join token in it is role:nonce|run|expiry:mac; unquoted, a POSIX shell
// would run the pasted line as a pipeline and the worker would get a
// truncated token ("join:<nonce>"). The printed values must be quoted.
func TestLocalRemoteCommandIsShellSafe(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("no sh")
	}
	dir := t.TempDir()
	scenario := filepath.Join(dir, "s.yaml")
	src := "name: remote\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:1/s\n    overload: Drop\n    slots: 1\n    inFlight: 1\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: http://127.0.0.1:1/\n        timeout: 1s\n      - end: true\n" +
		"metrics:\n  - {scenario: ping, step: get, measure: latency_nano}\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errb bytes.Buffer
	// No local processes, one remote slot nobody fills: the command is
	// printed, then registration times out.
	execute(t.Context(), []string{"local", "--remote", "1", "--listen", "127.0.0.1:0",
		"--register-timeout", "500ms", "--evidence-dir", filepath.Join(dir, "ev"), scenario}, &out, &errb)

	var line string
	for l := range strings.SplitSeq(errb.String(), "\n") {
		if strings.Contains(l, "pulseforge worker --controller") {
			line = strings.TrimSpace(l)
		}
	}
	if line == "" {
		t.Fatalf("no remote command printed:\n%s", errb.String())
	}
	// The token as printed, without the quotes around it.
	token := regexp.MustCompile(`join:[^\s']+`).FindString(line)
	// Run the printed line as a user would paste it, with pulseforge
	// replaced by a command that prints its arguments one per line.
	shLine := strings.Replace(line, "pulseforge", "printf '%s\\n'", 1)
	shLine = strings.Replace(shLine, "<unique name>", "w1", 1)
	got, _ := exec.Command("sh", "-c", shLine).CombinedOutput()
	if !strings.Contains(string(got), "\n"+token+"\n") {
		t.Fatalf("pasting the printed remote command does not pass the join token intact.\nprinted: %s\nshell argv/output:\n%s", line, got)
	}
}

func TestShellQuote(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("no sh")
	}
	for _, s := range []string{"", "plain", "a/b.yaml", "--allow", "join:n|run|1:mac", "it's", "a b", "$HOME", "`x`", "*", "\\"} {
		q := shellQuote(s)
		got, err := exec.Command("sh", "-c", "printf '%s' "+q).Output()
		if err != nil || string(got) != s {
			t.Errorf("shellQuote(%q) = %s: the shell reads %q (err %v)", s, q, got, err)
		}
	}
	if q := shellQuote("a/b.yaml"); q != "a/b.yaml" {
		t.Errorf("shellQuote(a/b.yaml) = %s, want it bare", q)
	}
}
