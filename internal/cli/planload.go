package cli

import (
	"errors"
	"fmt"
	"io"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/spf13/cobra"
)

// loadPlanArgs loads the plan named on the command line: scenario YAML, or a
// compiled plan.pb (see compiler.Load). Diagnostics are printed once, here;
// the returned error only counts them, so they are not repeated.
func loadPlanArgs(cmd *cobra.Command, args []string) (*planv0.Plan, error) {
	plan, diags, err := compiler.Load(args, compiler.Options{})
	for _, d := range diags {
		fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
	}
	if err != nil {
		return nil, &ExitError{Code: 3, Err: diagSummary(diags, err)}
	}
	return plan, nil
}

// diagSummary is the closing line after printed diagnostics: their count,
// or err itself when there were none.
func diagSummary(diags []compiler.Diagnostic, err error) error {
	switch len(diags) {
	case 0:
		return err
	case 1:
		return errors.New("1 problem in the scenario")
	default:
		return fmt.Errorf("%d problems in the scenario", len(diags))
	}
}

// warnHooks says that a command which does not run hooks (the long-lived
// controller, workers) ignores the plan's hooks: entries.
func warnHooks(w io.Writer, plan *planv0.Plan, where string) {
	n := len(planHooks(plan, "setup")) + len(planHooks(plan, "teardown"))
	if n > 0 {
		fmt.Fprintf(w, "warning: the plan declares %d hook(s); %s does not run them (typhon run and typhon local do)\n", n, where)
	}
}
