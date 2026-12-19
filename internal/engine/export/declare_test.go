package export

import (
	"bytes"
	"strings"
	"testing"
)

// A step's error series exist at zero before the first error, so rate()
// and increase() see the first error burst: a counter series that first
// appears at 1 has no earlier sample to rise from.
func TestDeclareStepPreCreatesErrorSeries(t *testing.T) {
	r := NewRegistry("run", "")
	r.DeclareStep("shop", "pay", true)
	r.DeclareStep("shop", "stream", false)
	var buf bytes.Buffer
	if err := WriteText(&buf, r.Gather()); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{
		`step="pay",status="503",error_class="http_status"`,
		`step="pay",status="429",error_class="http_status"`,
		`step="pay",status="error",error_class="timeout"`,
		`step="pay",status="error",error_class="cut_off"`,
		`step="pay",status="200",error_class=""`,
		`step="stream",status="ok",error_class=""`,
		`step="stream",status="error",error_class="transport"`,
	} {
		found := false
		for line := range strings.SplitSeq(out, "\n") {
			if strings.HasPrefix(line, NameRequests+"{") && strings.Contains(line, want) && strings.HasSuffix(line, " 0") {
				found = true
			}
		}
		if !found {
			t.Errorf("no zero series with %s:\n%s", want, out)
		}
	}
	if n := strings.Count(out, NameRequests+"{"); n != 15+7 {
		t.Errorf("%d request series, want 15 for the HTTP step and 7 for the other", n)
	}
}
