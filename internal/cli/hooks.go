package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strings"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

// shellHook returns a run.Config.Hook that runs a plan's hooks: commands
// with the platform shell (sh -c, or cmd /C on Windows), in the first
// scenario's directory, with their output on w. A failing setup hook stops
// the run before any load is sent.
func shellHook(dir string, w io.Writer, runID string) func(context.Context, string) error {
	return func(ctx context.Context, command string) error {
		var c *exec.Cmd
		if runtime.GOOS == "windows" {
			c = exec.CommandContext(ctx, "cmd", "/C", command)
		} else {
			c = exec.CommandContext(ctx, "sh", "-c", command)
		}
		c.Dir = dir
		c.Stdout = w
		c.Stderr = w
		c.Env = append(os.Environ(), "TYPHON_RUN_ID="+runID)
		fmt.Fprintf(w, "hook: %s\n", command)
		if err := c.Run(); err != nil {
			return fmt.Errorf("hook %q: %w", command, err)
		}
		return nil
	}
}

// planHooks lists the plan's hook commands of one mode (setup, teardown).
func planHooks(plan *planv0.Plan, mode string) []string {
	var out []string
	for _, ds := range plan.GetDataSources() {
		if ds.GetFormat() == "hook" && ds.GetSelectionMode() == mode {
			out = append(out, strings.TrimPrefix(ds.GetLocation(), mode+":"))
		}
	}
	return out
}

// runHooks runs every hook of one mode in order, stopping at the first
// failure.
func runHooks(ctx context.Context, plan *planv0.Plan, mode, dir string, w io.Writer, runID string) error {
	fn := shellHook(dir, w, runID)
	for _, h := range planHooks(plan, mode) {
		if err := fn(ctx, h); err != nil {
			return err
		}
	}
	return nil
}

// runTeardownHooks runs every teardown hook in order, whatever an earlier
// one did, and joins the failures: one failing clean-up step must not
// leave the others undone.
func runTeardownHooks(ctx context.Context, plan *planv0.Plan, dir string, w io.Writer, runID string) error {
	fn := shellHook(dir, w, runID)
	var errs []error
	for _, h := range planHooks(plan, "teardown") {
		if err := fn(ctx, h); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
