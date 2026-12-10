package gate_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/prototypes/gate"
)

func TestGateRunnerWritesDecision(t *testing.T) {
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(root, "go.mod")); err == nil {
			break
		}
		parent := filepath.Dir(root)
		if parent == root {
			t.Fatal("go.mod not found")
		}
		root = parent
	}

	results := t.TempDir()
	cfg := gate.Config{
		RepoRoot:   root,
		ResultsDir: results,
		Runs:       1,
		Duration:   1500 * time.Millisecond,
		Workers:    2,
		Inflight:   64,
		Rates:      []float64{1000},
		LoadFrac:   0.8,
	}

	decision, err := gate.Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if decision.EngineLanguage != "go" && decision.EngineLanguage != "rust" {
		t.Fatalf("unexpected engine language %q", decision.EngineLanguage)
	}

	path := filepath.Join(results, "decision.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var fileDecision gate.Decision
	if err := json.Unmarshal(data, &fileDecision); err != nil {
		t.Fatal(err)
	}
	if fileDecision.EngineLanguage == "" {
		t.Fatal("decision.json missing engine_language")
	}
}
