package cli

import (
	"path/filepath"
	"testing"

	"github.com/dipjyotimetia/typhon/internal/compiler"
)

// Every scenario in examples/scenarios compiles, so the examples a new
// user copies first never rot.
func TestExampleScenariosCompile(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("..", "..", "examples", "scenarios", "*.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) < 5 {
		t.Fatalf("found %d example scenarios", len(files))
	}
	for _, f := range files {
		t.Run(filepath.Base(f), func(t *testing.T) {
			if _, diags, err := compiler.Compile([]string{f}, compiler.Options{}); err != nil {
				t.Fatalf("%v %v", err, diags)
			}
		})
	}
}
