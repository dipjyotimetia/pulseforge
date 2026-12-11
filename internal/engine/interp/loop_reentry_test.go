package interp

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/compiler"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

// A polling loop left early with jumpIf (a "break") must start a fresh
// count the next time the journey reaches it (here, the next outer
// iteration). It used to resume the stale remaining count, so a later
// outer iteration could skip the inner body entirely.
func TestLoopBreakLeavesStaleCounter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loop.yaml")
	body := `
name: loop
seed: 1
hardEnd: 5s
allowHosts: [a.test]
scenarios:
  - name: s
    workload: constant:1/s
    overload: Drop
    steps:
      - name: items
        loop:
          count: 3
          steps:
            - name: poll
              loop:
                count: 2
                steps:
                  - name: status
                    op: http
                    kind: get
                    url: https://a.test/status
                  - name: brk
                    jumpIf:
                      expr: "true"
                      target: next
            - name: next
              assert: "true"
      - end: true
`
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{path}, compiler.Options{})
	if err != nil {
		t.Fatal(err, diags)
	}
	res, err := Execute(context.Background(), Request{Plan: plan, Scenario: 0, Adapter: okPort{}, Clock: port.NewVirtual(0)})
	if err != nil {
		t.Fatal(err)
	}
	// Each of the 3 outer iterations polls once and breaks: 3 ops.
	if len(res.Ops) != 3 {
		t.Fatalf("status polled %d times over 3 outer iterations, want 3 (status %s)", len(res.Ops), res.Status)
	}
}
