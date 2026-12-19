package cli_test

import (
	"path/filepath"
	"testing"
)

// runDir is the one evidence directory under evidence for a run of plan:
// each run gets <plan>-<UTC time>-<suffix>.
func runDir(t *testing.T, evidence, plan string) string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(evidence, plan+"-*"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("evidence dirs for %s under %s: %v %v", plan, evidence, matches, err)
	}
	return matches[0]
}
