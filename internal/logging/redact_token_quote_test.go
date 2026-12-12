package logging

import (
	"bytes"
	"strings"
	"testing"
)

// Plan names may hold apostrophes and double quotes (checkPlanName only
// refuses / \ | : and control characters), and a scoped token's subject
// carries the plan name as the run id. `local` prints its viewer token
// through the LineWriter; with a run named "Bob's checkout" the token
// regexp, which stops the subject at any quote, does not match and the
// whole token, MAC included, reaches the JSON log.
func TestRedactTokenWhoseRunIDHasQuote(t *testing.T) {
	mac := strings.Repeat("d3", 32)
	for _, tok := range []string{
		"viewer:local|Bob's checkout|1797000633:" + mac,
		`viewer:local|the "big" sale|1797000633:` + mac,
		"join:0123456789abcdef0123456789abcdef|Bob's checkout|1797083265:" + mac,
	} {
		var buf bytes.Buffer
		lw := NewLineWriter(New(Options{Format: FormatJSON, Writer: &buf}), &buf)
		_, _ = lw.Write([]byte("dashboard http://127.0.0.1:1/ (paste this viewer token, good for this run only: " + tok + ")\n"))
		if strings.Contains(buf.String(), mac) {
			t.Errorf("token MAC leaks into the JSON log for %q:\n%s", tok, buf.String())
		}
	}
}
