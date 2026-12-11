package cli

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
)

func TestHumanSummaryShowsFailureReasonsAndChecks(t *testing.T) {
	var buf bytes.Buffer
	writeHuman(&buf, run.Summary{ExitCode: 1, Duration: time.Second, Counters: map[string]uint64{
		"ops.total":                           10,
		"journey.failed.assert":               3,
		"journey.failed.assert@ok (s.yaml:9)": 3,
		"journey.failed.data_exhausted":       1,
		"checks.total":                        1000,
		"checks.pass":                         985,
		"checks.status 200.total":             500,
		"checks.status 200.pass":              500,
		"checks.has token.total":              500,
		"checks.has token.pass":               485,
	}})
	out := buf.String()
	for _, want := range []string{
		"failures     assert=3, data_exhausted=1",
		"assert at ok (s.yaml:9): 3",
		"checks       98.5% (985/1000)",
		"FAIL has token  97.0% (485/500)",
		"ok   status 200 100.0% (500/500)",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("summary lacks %q:\n%s", want, out)
		}
	}
}
