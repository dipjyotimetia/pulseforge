package cli

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/controller"
	"github.com/spf13/cobra"
)

// D1: interactive input that ends while the run is live aborts it, so no
// worker is left sending load with nobody to finish the run.
func TestInteractiveEOFAbortsRun(t *testing.T) {
	mgr := controller.New(controller.Options{Secret: "interactive-test-secret-0123456789abcdef", Dir: t.TempDir(), ExpectedWorkers: 1})
	op := controller.Identity{Role: controller.RoleOperator, Subject: "t"}
	plan := &planv0.Plan{Header: &planv0.Header{Name: "demo", HardEndUnixNano: int64(time.Minute)}, Scenarios: []*planv0.Scenario{{InFlightCeiling: 1}}}
	if err := mgr.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	cmd := &cobra.Command{}
	var errBuf bytes.Buffer
	cmd.SetIn(strings.NewReader("start\n"))
	cmd.SetOut(&bytes.Buffer{})
	cmd.SetErr(&errBuf)
	ph := runInteractive(context.Background(), cmd, mgr, op, "demo", time.Second)
	if ph != controller.PhaseRunning {
		t.Fatalf("phase at EOF %s", ph)
	}
	if got, _ := mgr.Phase("demo", op); got != controller.PhaseAborted {
		t.Fatalf("phase after EOF %s, want aborted; stderr %s", got, errBuf.String())
	}
}
