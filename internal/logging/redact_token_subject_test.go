package logging

import (
	"bytes"
	"strings"
	"testing"
)

// A scoped token's subject carries the run id, which is the plan's name:
// field. Plan names may contain spaces (and older plans colons), and
// `local` mints its viewer and join tokens for them; docs/logging.md
// promises those tokens come out of JSON logs as [REDACTED].
func TestRedactTokenWhoseRunIDHasSpaceOrColon(t *testing.T) {
	mac := strings.Repeat("d3", 32)
	for _, tok := range []string{
		"viewer:local|shop flow|1797000633:" + mac,
		"viewer:local|shop:flow|1797000636:" + mac,
		"join:0123456789abcdef0123456789abcdef|shop flow|1797083265:" + mac,
	} {
		var buf bytes.Buffer
		lw := NewLineWriter(New(Options{Format: FormatJSON, Writer: &buf}), &buf)
		_, _ = lw.Write([]byte("dashboard http://127.0.0.1:1/ (paste this viewer token, good for this run only: " + tok + ")\n"))
		if strings.Contains(buf.String(), mac) {
			t.Errorf("token MAC leaks into the JSON log for %q:\n%s", tok, buf.String())
		}
	}
}

// The wider subject must not swallow ordinary log text.
func TestRedactLeavesOrdinaryTextAlone(t *testing.T) {
	hex := strings.Repeat("ab", 32)
	for _, s := range []string{
		"worker: joined run shop flow",
		"viewer: http://127.0.0.1:8080/ ready",
		"plan digest sha256:" + hex,
		"join: nonce mismatch\nsha256:" + hex,
		`worker:w1 said "x:` + hex + `"`,
	} {
		if got := Redact(s); got != s {
			t.Errorf("Redact(%q) = %q, want unchanged", s, got)
		}
	}
	tok := "operator:alice smith:" + hex
	if got := Redact("token " + tok + " issued"); got != "token "+Redacted+" issued" {
		t.Errorf("Redact = %q", got)
	}
}
