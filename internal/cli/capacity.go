package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/capacity"
	"github.com/dipjyotimetia/pulseforge/internal/engine/bundle"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
	"github.com/spf13/cobra"
)

func newCapacity() *cobra.Command {
	var (
		low, high float64
		rounds    int
		window    time.Duration
		outDir    string
		allows    []string
		lab       bool
		highLoad  bool
		force     bool
		gates     []string
	)
	cmd := &cobra.Command{
		Use:   "capacity <path...>",
		Short: "Binary-search the highest arrival rate that still passes",
		Long: `Find the knee: the highest constant arrival rate at which the scenario
still passes its thresholds. Each probe runs the plan for --window with every
scenario at the probed rate (per scenario, open loop), and halves the
interval between --low and --high for --rounds probes. Each probe writes its
own evidence under --out.

Exit 0 when a passing rate was found, 1 when no probe passed, 2 when a probe
was invalid (the generator could not offer the rate, so the knee says
nothing about the target), 3 on a tool or configuration error.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := checkCapacityRange(low, high, window, highLoad); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if err := checkOutDir(outDir, force); err != nil {
				return err
			}
			parsedGates, err := parseGates(gates)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			plan, err := loadPlanArgs(cmd, args)
			if err != nil {
				return err
			}
			if err := checkProbeLoad(capacity.ProbeArrivals(plan, nil, high, window), highLoad); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			base := filepath.Dir(args[0])
			ctx, cancel := context.WithCancel(cmd.Context())
			defer cancel()
			out := cmd.OutOrStdout()
			var (
				invalid  bool
				toolErr  error
				probeDir = func(i int, rate float64) string {
					return filepath.Join(outDir, fmt.Sprintf("probe-%02d-%s", i+1, strconv.FormatFloat(rate, 'f', -1, 64)))
				}
			)
			probe := capacity.ExecuteProbeWith(plan, run.Config{
				AllowHosts:    append(readAllowFile(filepath.Join(base, ".pulseforge", "allow")), allows...),
				Lab:           lab,
				AllowHighLoad: highLoad,
				BaseDir:       base,
				Gates:         parsedGates,
			}, window, capacity.ProbeOptions{
				OutDir: probeDir,
				Observe: func(p capacity.ProbeRun) {
					verdict, perr := probeVerdict(p)
					switch {
					case perr != nil:
						toolErr = perr
						cancel()
					case p.Summary.ExitCode == 2:
						invalid = true
					}
					fmt.Fprintf(out, "probe %d  %10.2f/s  %s  (%s)\n", p.Index+1, p.Rate, verdict, probeDir(p.Index, p.Rate))
				},
			})
			res, err := capacity.Discover(ctx, low, high, rounds, probe)
			if toolErr != nil {
				return &ExitError{Code: 3, Err: toolErr}
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			writeKnee(out, res)
			switch {
			case invalid:
				fmt.Fprintln(out, "verdict      INVALID: a probe could not offer its rate; raise resources or use `pulseforge local`")
				return &ExitError{Code: 2}
			case res.Knee == 0:
				return &ExitError{Code: 1}
			}
			return nil
		},
	}
	cmd.Flags().Float64Var(&low, "low", 1, "lowest rate per second to consider")
	cmd.Flags().Float64Var(&high, "high", 100, "highest rate per second to consider")
	cmd.Flags().IntVar(&rounds, "rounds", 6, "number of probes")
	cmd.Flags().DurationVar(&window, "window", 20*time.Second, "length of each probe")
	cmd.Flags().StringVar(&outDir, "out", "capacity", "directory for each probe's evidence")
	cmd.Flags().BoolVar(&force, "force", false, "replace an earlier search's evidence in --out")
	cmd.Flags().StringSliceVar(&allows, "allow", nil, "extra allowlisted host (repeatable)")
	cmd.Flags().BoolVar(&lab, "lab", false, "permit lab targets that are also allowlisted")
	cmd.Flags().StringSliceVar(&gates, "gate", nil, "override one validity gate for every probe, as in run --gate")
	cmd.Flags().BoolVar(&highLoad, "allow-high-load", false, "allow probes that schedule more than 10000 arrivals")
	return cmd
}

// checkCapacityRange checks the search interval, the probe window, and
// that one scenario's probe near high stays under the high-load guard
// unless allowed. checkProbeLoad repeats the guard for the plan's total
// once it is loaded.
func checkCapacityRange(low, high float64, window time.Duration, highLoad bool) error {
	if low < 0 || high <= low {
		return errors.New("capacity: need 0 <= --low < --high")
	}
	if window <= 0 {
		return errors.New("capacity: --window must be positive")
	}
	return checkProbeLoad(capacity.Arrivals(high, window), highLoad)
}

// checkProbeLoad refuses a probe of n arrivals in all (every scenario
// together) above the high-load guard unless allowed.
func checkProbeLoad(n uint64, highLoad bool) error {
	if n > 10000 && !highLoad {
		return fmt.Errorf("capacity: a probe near --high schedules up to %d arrivals; pass --allow-high-load to permit more than 10000", n)
	}
	return nil
}

// probeVerdict is the word printed for a probe and, for a probe that ended
// with a tool error, that error. A tool error stops the search.
func probeVerdict(p capacity.ProbeRun) (string, error) {
	switch {
	case p.Summary.ExitCode == 3 || (p.Err != nil && p.Summary.ExitCode != 1 && p.Summary.ExitCode != 2):
		err := p.Err
		if err == nil {
			err = errors.New("probe ended with a tool error")
		}
		return "ERROR " + err.Error(), err
	case p.Summary.ExitCode == 2:
		return "INVALID (generator could not keep up)", nil
	case p.Summary.ExitCode != 0:
		return "FAIL", nil
	}
	return "PASS", nil
}

// writeKnee prints the search's outcome.
func writeKnee(w io.Writer, res capacity.Result) {
	switch {
	case res.Knee > 0 && !anyFailed(res.Steps):
		// Every probe passed: High is still --high, which no probe ran.
		fmt.Fprintf(w, "knee         %.2f/s passes; no probe failed up to --high %.2f/s (not probed); raise --high to find the knee\n", res.Low, res.High)
	case res.Knee > 0:
		fmt.Fprintf(w, "knee         %.2f/s passes; %.2f/s fails\n", res.Low, res.High)
	default:
		fmt.Fprintf(w, "knee         none: no probe passed (lowest probed %.2f/s)\n", res.High)
	}
}

// anyFailed reports whether a probe in steps did not pass.
func anyFailed(steps []capacity.Step) bool {
	for _, s := range steps {
		if !s.OK {
			return true
		}
	}
	return false
}

// checkOutDir refuses to write evidence into a directory that already holds
// files, unless force is set and they are an earlier pulseforge output (an
// evidence bundle, or a capacity search's probe bundles). User files are
// never replaced.
func checkOutDir(dir string, force bool) error {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		if _, ok := errors.AsType[*os.PathError](err); ok {
			if fi, serr := os.Stat(dir); serr == nil && !fi.IsDir() {
				return &ExitError{Code: 3, Err: fmt.Errorf("--out %s exists and is not a directory", dir)}
			}
		}
		return &ExitError{Code: 3, Err: err}
	}
	if len(entries) == 0 {
		return nil
	}
	if !force {
		return &ExitError{Code: 3, Err: fmt.Errorf("--out %s is not empty; pass --force to replace an earlier run's evidence, or choose another directory", dir)}
	}
	if !isEvidenceDir(dir, entries) {
		return &ExitError{Code: 3, Err: fmt.Errorf("--out %s holds files that are not pulseforge evidence; refusing to replace them even with --force", dir)}
	}
	return nil
}

func isEvidenceDir(dir string, entries []os.DirEntry) bool {
	if bundle.Owned(dir) {
		return true
	}
	for _, e := range entries {
		if !e.IsDir() {
			return false
		}
		if !strings.HasPrefix(e.Name(), "probe-") || !bundle.Owned(filepath.Join(dir, e.Name())) {
			return false
		}
	}
	return true
}
