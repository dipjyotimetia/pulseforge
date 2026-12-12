package mockserver

import (
	"os"
	"path/filepath"
	"testing"
)

// FuzzLoadConfig loads arbitrary mock configs. A config that validates
// must never draw a negative service time.
func FuzzLoadConfig(f *testing.F) {
	if b, err := os.ReadFile("../../deploy/demo/mock-config.yaml"); err == nil {
		f.Add(string(b))
	}
	f.Add("endpoints:\n  http.login: {latency: {kind: uniform, min: 1ms, max: 5ms}, errorRate: 0.5, errorStatus: 429}\n")
	f.Add("seed: 7\nqueueLimit: 10\nendpoints:\n  grpc.echo: {latency: {kind: lognormal, median: 1ms, p99: 10ms, max: 20ms}}\n")
	f.Fuzz(func(t *testing.T, body string) {
		path := filepath.Join(t.TempDir(), "mock.yaml")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(path)
		if err != nil {
			return
		}
		for name, ep := range cfg.Endpoints {
			for _, u := range []float64{0, 0.5, 0.999999} {
				for _, n := range []float64{-8, 0, 8} {
					if d := ep.Latency.sample(u, n); d < 0 {
						t.Fatalf("endpoint %s: valid latency %+v draws %v", name, ep.Latency, d)
					}
				}
			}
		}
	})
}
