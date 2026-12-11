package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

// A target that answers 503 fails every journey; expectStatus and
// onError: continue are the two ways to accept it.
func TestHTTPErrorStatusFailsJourney(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)
	head := "name: st\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: s\n    workload: constant:5/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
		"      - name: call\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 1s\n"
	cases := []struct {
		name   string
		extra  string
		failed bool
	}{
		{"default", "", true},
		{"expected", "        expectStatus: [503]\n", false},
		{"class", "        expectStatus: 5xx\n", false},
		{"continue", "        onError: continue\n", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := compileYAML(t, head+tc.extra+"      - end: true\n")
			sum, err := Execute(context.Background(), Config{
				Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
				AllowHosts: []string{"127.0.0.1"}, Executors: 4,
			})
			if err != nil {
				t.Fatal(err)
			}
			if sum.Dispatched == 0 {
				t.Fatal("nothing ran")
			}
			if tc.failed && (sum.Failed == 0 || sum.ExitCode == 0) {
				t.Fatalf("503s passed: failed %d exit %d", sum.Failed, sum.ExitCode)
			}
			if !tc.failed && sum.Failed != 0 {
				t.Fatalf("failed %d, want 0", sum.Failed)
			}
		})
	}
}
