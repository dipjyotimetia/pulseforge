// Package cli is the standalone typhon command set.
package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/engine/report"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	"github.com/dipjyotimetia/typhon/internal/history"
	"github.com/dipjyotimetia/typhon/internal/sysres"
	"github.com/spf13/cobra"
	"golang.org/x/term"
	"google.golang.org/protobuf/proto"
)

// ExitError carries a process status for run and report.
type ExitError struct {
	Code int
	Err  error
}

func (e *ExitError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	return fmt.Sprintf("exit %d", e.Code)
}

func (e *ExitError) Unwrap() error { return e.Err }

func (e *ExitError) ExitCode() int {
	if e.Code == 0 {
		return 1
	}
	return e.Code
}

// Execute runs the CLI with args (not including argv0) and returns the status code.
func Execute(args []string) int {
	tuneProcess()
	ctx, stop := signalContext(context.Background())
	defer stop()
	return execute(ctx, args, os.Stdout, os.Stderr)
}

// tuneProcess raises the soft open-files limit to the hard limit and, in
// a container with a memory limit and no GOMEMLIMIT, gives the Go runtime
// a soft memory limit of 90% of it, so a run with thousands of
// connections does not fail on "too many open files" at the default
// 1,024, and the GC works harder near the limit instead of the process
// being OOM-killed with no evidence. Both are best effort and silent.
func tuneProcess() {
	sysres.ApplyMemoryLimit()
	_, _ = sysres.RaiseNoFile()
}

// execute runs the command tree with args and returns the status code. An
// error is printed to stderr: an ExitError without a cause prints nothing.
func execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	root := newRoot()
	root.SetArgs(args)
	root.SetOut(stdout)
	root.SetErr(stderr)
	return exitCode(stderr, root.ExecuteContext(ctx))
}

// exitCode prints err to w and maps it to a status: 0 for nil, the code
// an ExitError carries, else 3.
func exitCode(w io.Writer, err error) int {
	if err == nil {
		return 0
	}
	if exit, ok := errors.AsType[*ExitError](err); ok {
		if exit.Err != nil {
			fmt.Fprintln(w, exit.Err.Error())
		}
		return exit.ExitCode()
	}
	fmt.Fprintln(w, err.Error())
	return 3
}

// allowLowFDHelp is the --allow-low-fd-limit flag's help.
const allowLowFDHelp = "run even when the users or inFlight journeys that each hold a connection (HTTP/1.1, WebSocket, connectionMode perUser) cannot fit under this process's open-files limit (ulimit -n), instead of refusing before the load; requests that hit the limit are generator_resource_faults and make the run invalid"

// Command groups in typhon --help.
const (
	groupStart    = "start"
	groupResults  = "results"
	groupFleet    = "fleet"
	groupAdvanced = "advanced"
)

// experimental marks a command whose flags and output may change in a 0.x
// minor release (STABILITY.md).
func experimental(c *cobra.Command) *cobra.Command {
	c.Short += " (experimental)"
	if c.Long != "" {
		c.Long += "\n\nExperimental: flags and output may change in a 0.x minor release."
	}
	return c
}

func newRoot() *cobra.Command {
	root := &cobra.Command{
		Use:           "typhon",
		Short:         "Load and journey testing with a verdict you can trust in CI",
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       version(),
	}
	root.AddGroup(
		&cobra.Group{ID: groupStart, Title: "Write and run a test:"},
		&cobra.Group{ID: groupResults, Title: "Results:"},
		&cobra.Group{ID: groupFleet, Title: "Distributed runs:"},
		&cobra.Group{ID: groupAdvanced, Title: "Advanced:"},
	)
	add := func(group string, cmds ...*cobra.Command) {
		for _, c := range cmds {
			c.GroupID = group
			root.AddCommand(c)
		}
	}
	add(groupStart,
		newInit(),
		newValidate(),
		withLogging(newRun(false), "run"),
		newMockServer(),
		newImport(),
	)
	add(groupResults,
		newReport(),
		newCompare(),
		newHistory(),
	)
	add(groupFleet,
		withLogging(newLocal(), "local"),
		withLogging(newController(), "controller"),
		withLogging(newWorker(), "worker"),
		newProvision(),
		experimental(newCollect()),
	)
	add(groupAdvanced,
		withLogging(newRun(true), "run"),
		newAdapters(),
		experimental(newCapacity()),
		newCompile(),
		newPlan(),
		newToken(),
		experimental(newMCP()),
	)
	// Internal roles and test targets: they work, but stay out of --help.
	correlator := newCorrelator()
	correlator.Hidden = true
	root.AddCommand(newVersion(), correlator, newDemoServer())
	root.SetHelpCommandGroupID(groupAdvanced)
	root.SetCompletionCommandGroupID(groupAdvanced)
	return root
}

func newValidate() *cobra.Command {
	return &cobra.Command{
		Use:   "validate <path...>",
		Short: "Parse and statically check scenarios",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 1 && compiler.IsCompiledPlan(args[0]) {
				// A compiled plan validates by loading: contract, known
				// fields and content digest.
				plan, _, err := compiler.Load(args, compiler.Options{})
				if err != nil {
					return &ExitError{Code: 3, Err: err}
				}
				sum, _ := canonical.DigestHex(plan)
				fmt.Fprintf(cmd.OutOrStdout(), "valid (compiled plan %s)\n", sum)
				return nil
			}
			diags, err := compiler.Validate(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return err
			}
			if len(diags) > 0 {
				return &ExitError{Code: 3, Err: diagSummary(diags, errors.New("validation failed"))}
			}
			fmt.Fprintln(cmd.OutOrStdout(), "valid")
			return nil
		},
	}
}

func newCompile() *cobra.Command {
	var out string
	cmd := &cobra.Command{
		Use:   "compile <path...>",
		Short: "Compile scenarios to a plan protobuf",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			plan, err := loadPlanArgs(cmd, args)
			if err != nil {
				return err
			}
			raw, err := proto.Marshal(plan)
			if err != nil {
				return err
			}
			if out == "" {
				out = "plan.pb"
			}
			if err := os.WriteFile(out, raw, 0o644); err != nil {
				return err
			}
			sum, err := canonical.DigestHex(plan)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "%s\n", sum)
			return nil
		},
	}
	cmd.Flags().StringVarP(&out, "out", "o", "plan.pb", "plan protobuf path")
	return cmd
}

func newPlan() *cobra.Command {
	return &cobra.Command{
		Use:   "plan <path...>",
		Short: "Show the plan digest and table sizes",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			plan, err := loadPlanArgs(cmd, args)
			if err != nil {
				return err
			}
			sum, err := canonical.DigestHex(plan)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "digest %s\nscenarios %d\nsteps %d\nmetrics %d\n",
				sum, len(plan.GetScenarios()), len(plan.GetSteps()), len(plan.GetMetrics()))
			return nil
		},
	}
}

// runFlags are the flags of `run` and `debug`.
type runFlags struct {
	outDir    string
	allows    []string
	maxN      uint64
	executors int
	metricsAt string
	lab       bool
	high      bool
	lowFD     bool
	gates     []string
	htmlPath  string
	otelEP    string
	otelInsec bool
	histDir   string
	quiet     bool
	duration  time.Duration
	apdexT    time.Duration
	force     bool
	httpDebug int
	graceful  time.Duration
	obsFlags  observeFlags
}

func (f *runFlags) register(cmd *cobra.Command) {
	cmd.Flags().StringVar(&f.histDir, "history", "", "append this run's summary to DIR/history.jsonl")
	cmd.Flags().BoolVar(&f.quiet, "quiet", false, "print only the JSON verdict, not the readable summary")
	cmd.Flags().DurationVar(&f.duration, "duration", 0, "override the plan's hardEnd (a staged profile longer than this is cut, with a warning)")
	cmd.Flags().DurationVar(&f.graceful, "graceful-stop", 0, "how long journeys in flight at the end may finish before they are cancelled (default: the plan's gracefulStop, else 30s; 0s cancels at once)")
	cmd.Flags().StringVar(&f.outDir, "out", "evidence", "evidence directory (must be empty or new, unless --force)")
	cmd.Flags().BoolVar(&f.force, "force", false, "replace an earlier run's evidence in --out")
	cmd.Flags().IntVar(&f.httpDebug, "http-debug", 0, "print the first N HTTP exchanges (method, URL, status, headers, start of the body; secrets redacted)")
	cmd.Flags().Lookup("http-debug").NoOptDefVal = "10"
	cmd.Flags().StringSliceVar(&f.allows, "allow", nil, "extra allowlisted host (repeatable)")
	cmd.Flags().Uint64Var(&f.maxN, "max-arrivals", 0, "cap arrivals per scenario (0 schedules what the profile needs)")
	cmd.Flags().StringVar(&f.metricsAt, "metrics-listen", "", "serve live Prometheus metrics at http://ADDR/metrics during the run")
	cmd.Flags().IntVar(&f.executors, "executors", 0, "a fixed number of journeys that may run at once; 0 (the default) is an elastic pool that grows while arrivals queue, up to the scenarios' inFlight ceilings or, for a scenario without one, a limit from the memory limit (100,000 when none is set); a fixed pool too small makes arrivals queue and fails the p99_queue_wait gate")
	cmd.Flags().BoolVar(&f.lab, "lab", false, "permit lab targets that are also allowlisted")
	cmd.Flags().BoolVar(&f.high, "allow-high-load", false, "allow a run that schedules more than 100,000,000 arrivals")
	cmd.Flags().BoolVar(&f.lowFD, "allow-low-fd-limit", false, allowLowFDHelp)
	cmd.Flags().StringSliceVar(&f.gates, "gate", nil, "override one validity gate: signal=lte:LIMIT, or signal=off; the other default gates stay. --gate ci loosens the timing gates for shared CI runners. no_load_offered is not a gate and cannot be turned off")
	cmd.Flags().StringVar(&f.htmlPath, "html", "", "also write an HTML report")
	cmd.Flags().DurationVar(&f.apdexT, "apdex-t", report.DefaultApdexT, "APDEX satisfied threshold T for the HTML report")
	cmd.Flags().StringVar(&f.otelEP, "otel-endpoint", "", "OTLP HTTP endpoint (host:port)")
	cmd.Flags().BoolVar(&f.otelInsec, "otel-insecure", false, "send OTLP without TLS")
	f.obsFlags.register(cmd, 0, true)
}

func newRun(debug bool) *cobra.Command {
	use := "run <path...>"
	short := "Execute a scenario and write an evidence bundle"
	long := `Execute a scenario and write an evidence bundle.

The run lasts the plan's hardEnd (30s when it sets none) or --duration; a
scenario whose stages or user ramp last longer is cut there, with a
warning, and the arrivals cut are counted as arrivals.beyond_end.

Exit codes: 0 pass, 1 objective failure, 2 invalid run, 3 tool or
configuration error. A run is invalid when the generator did not deliver
the plan's load: missed arrivals, scheduler lag or executor queue wait
(p99_queue_wait, 5 ms) over their gates, requests that failed because this
machine ran out of open files or local ports (generator_resource_faults),
or no load offered at all. The executor pool grows with the load unless
--executors fixes its size; when arrivals still queue for an executor, the
pool reached the scenario's inFlight or the memory-derived limit, or the
generator is short of CPU. --gate overrides one gate. A failed setup hook stops the run with 3. Every
teardown hook runs even when one fails; a failed one turns a run that
would exit 0 into 3, and a run that already failed keeps its code.`
	if debug {
		use = "debug <path...>"
		short = "Run one session and print source locations"
		long = ""
	}
	var f runFlags
	cmd := &cobra.Command{
		Use:   use,
		Short: short,
		Long:  long,
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Flags().Changed("graceful-stop") && f.graceful <= 0 {
				f.graceful = -1 // an explicit 0s: cancel in-flight journeys at the end
			}
			return f.run(cmd, args, debug)
		},
	}
	f.register(cmd)
	return cmd
}

// run executes the plan named by args and reports its verdict.
func (f *runFlags) run(cmd *cobra.Command, args []string, debug bool) error {
	if !debug {
		if err := checkOutDir(f.outDir, f.force); err != nil {
			return err
		}
	}
	plan, err := loadPlanArgs(cmd, args)
	if err != nil {
		return err
	}
	var runID string
	if logStateOf(cmd).active() {
		// The engine names a run like this when RunID is empty; naming it
		// here puts the id on the log records too.
		runID = fmt.Sprintf("run-%d", time.Now().UnixNano())
		logIDs(cmd, runID, "")
	}
	for _, w := range compiler.Warnings(plan) {
		fmt.Fprintf(cmd.ErrOrStderr(), "warning: %s\n", w)
	}
	cfg, err := f.config(cmd, args[0])
	if err != nil {
		return err
	}
	cfg.Hook = shellHook(filepath.Dir(args[0]), cmd.ErrOrStderr(), runID)
	cfg.Plan = plan
	cfg.Debug = debug
	cfg.RunID = runID
	summary, err := run.Execute(cmd.Context(), cfg)
	if err != nil {
		code := summary.ExitCode
		if code == 0 {
			code = 3
		}
		warnTeardown(cmd.ErrOrStderr(), summary.TeardownErr)
		return &ExitError{Code: code, Err: err}
	}
	return teardownExit(cmd.ErrOrStderr(), f.report(cmd, plan, summary, debug), summary.TeardownErr)
}

// warnTeardown prints a failed teardown hook to w; nil prints nothing.
func warnTeardown(w io.Writer, err error) {
	if err != nil {
		fmt.Fprintf(w, "warning: teardown hook failed: %v\n", err)
	}
}

// teardownExit is the command's result once teardown hooks have run: a
// run that would otherwise succeed fails with exit 3 when a teardown hook
// failed, since the next run starts from an environment it did not leave
// clean. A run that already fails keeps its own code, and the teardown
// failure is printed as a warning.
func teardownExit(w io.Writer, runErr, teardownErr error) error {
	if teardownErr == nil {
		return runErr
	}
	if runErr == nil {
		return &ExitError{Code: 3, Err: fmt.Errorf("teardown hook failed: %w", teardownErr)}
	}
	warnTeardown(w, teardownErr)
	return runErr
}

// config builds the run.Config from the flags, the allow file next to the
// first scenario and, on a terminal, a host prompt. Plan and Debug are left
// to the caller.
func (f *runFlags) config(cmd *cobra.Command, firstScenario string) (run.Config, error) {
	base := filepath.Dir(firstScenario)
	allowFile := allowFilePath(base)
	parsed, err := parseGates(f.gates)
	if err != nil {
		return run.Config{}, &ExitError{Code: 3, Err: err}
	}
	observe, err := f.obsFlags.observe(f.otelEP)
	if err != nil {
		return run.Config{}, &ExitError{Code: 3, Err: err}
	}
	return run.Config{
		Observe:         observe,
		AllowHosts:      append(readAllowFile(allowFile), f.allows...),
		Lab:             f.lab,
		MaxArrivals:     f.maxN,
		Executors:       f.executors,
		MetricsListen:   f.metricsAt,
		OutDir:          f.outDir,
		BaseDir:         base,
		AllowHighLoad:   f.high,
		AllowLowFDLimit: f.lowFD,
		Gates:           parsed,
		Status:          cmd.ErrOrStderr(),
		NoProgress:      f.quiet,
		Prompt:          hostPrompt(cmd.InOrStdin(), rawStderr(cmd)),
		AllowFile:       allowFile,
		OTELEndpoint:    f.otelEP,
		OTELInsecure:    f.otelInsec,
		HardEnd:         f.duration,
		GracefulStop:    f.graceful,
		HTTPDebug:       cmd.ErrOrStderr(),
		HTTPDebugN:      f.httpDebug,
	}, nil
}

// hostPrompt asks on w whether to allow a host and reads the answer from
// in. It is nil, so nothing prompts, unless in is a terminal.
func hostPrompt(in io.Reader, w io.Writer) func(string) (bool, error) {
	f, ok := in.(*os.File)
	if !ok || !isTerminal(f) {
		return nil
	}
	return func(host string) (bool, error) {
		fmt.Fprintf(w, "allow %s? [y/N] ", host)
		var ans string
		if _, err := fmt.Fscanln(in, &ans); err != nil {
			return false, err
		}
		return strings.EqualFold(ans, "y") || strings.EqualFold(ans, "yes"), nil
	}
}

// report prints the run's trace (debug), JSON verdict and readable
// summary, writes the HTML report and history, and maps the verdict to the
// exit status.
func (f *runFlags) report(cmd *cobra.Command, plan *planv0.Plan, summary run.Summary, debug bool) error {
	if debug {
		for _, step := range summary.Trace {
			fmt.Fprintf(cmd.OutOrStdout(), "%s:%d:%d: %s\n", step.File, step.Line, step.Column, step.Detail)
		}
	}
	raw, err := summary.Report.SummaryJSON()
	if err != nil {
		return err
	}
	fmt.Fprintf(cmd.OutOrStdout(), "%s\n", raw)
	if !f.quiet && !debug {
		w, done := blockWriter(cmd, "run summary")
		printRunSummary(w, summary.BundleDir, summary, f.apdexT)
		done()
	}
	if f.htmlPath != "" {
		if err := writeHTMLReport(summary.BundleDir, f.htmlPath, f.apdexT); err != nil {
			return err
		}
	}
	if f.histDir != "" {
		if err := appendHistory(f.histDir, plan, summary); err != nil {
			fmt.Fprintf(cmd.ErrOrStderr(), "history: %v\n", err)
		}
	}
	if err := f.obsFlags.after(cmd, summary, cmd.ErrOrStderr()); err != nil {
		return &ExitError{Code: 3, Err: err}
	}
	if summary.ExitCode != 0 {
		return &ExitError{Code: summary.ExitCode}
	}
	return nil
}

func newReport() *cobra.Command {
	var htmlPath, title string
	var apdexT time.Duration
	var text bool
	cmd := &cobra.Command{
		Use:   "report <bundle>",
		Short: "Print the verdict JSON (and write an HTML report) from an evidence bundle or a fleet run directory",
		Long: `Print a run's verdict as JSON, and optionally write the HTML report
(--html) or print the readable end-of-run summary (--text, on stderr).
<bundle> is a single-run evidence directory, a fleet merged/ directory,
or the fleet run directory above it.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			// A fleet run directory reads its merged/ evidence.
			rep, err := report.LoadVerdict(args[0])
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			raw, err := rep.SummaryJSON()
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "%s\n", raw)
			if text {
				errOut := cmd.ErrOrStderr()
				if err := report.WriteTextDir(args[0], errOut, report.TextOptions{Color: colorFor(errOut), ApdexT: apdexT}); err != nil {
					return &ExitError{Code: 3, Err: err}
				}
			}
			if htmlPath != "" {
				if err := writeHTMLReportOpts(args[0], htmlPath, report.Options{ApdexT: apdexT, Title: title}); err != nil {
					return &ExitError{Code: 3, Err: err}
				}
			}
			if rep.ExitCode != 0 {
				return &ExitError{Code: rep.ExitCode}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&htmlPath, "html", "", "write an HTML report")
	cmd.Flags().StringVar(&title, "title", "", "HTML report page title (default: plan name and run id)")
	cmd.Flags().BoolVar(&text, "text", false, "also print the readable run summary to stderr")
	cmd.Flags().DurationVar(&apdexT, "apdex-t", report.DefaultApdexT, "APDEX satisfied threshold T for the HTML report")
	return cmd
}

// writeHTMLReport renders the evidence in dir as a self-contained HTML file.
func writeHTMLReport(dir, path string, apdexT time.Duration) error {
	return writeHTMLReportOpts(dir, path, report.Options{ApdexT: apdexT})
}

func writeHTMLReportOpts(dir, path string, opts report.Options) error {
	opts.Version = version()
	var buf bytes.Buffer
	if err := report.WriteHTML(dir, &buf, opts); err != nil {
		return fmt.Errorf("html report: %w", err)
	}
	return os.WriteFile(path, buf.Bytes(), 0o644)
}

func newCompare() *cobra.Command {
	var tol, errTol, errRel float64
	var minDelta time.Duration
	cmd := &cobra.Command{
		Use:   "compare <baseline> <candidate>",
		Short: "Compare a run with a baseline run and flag regressions",
		Long: `Compare two evidence directories: latency percentiles per metric, error
rate (run-wide and per step, with an absolute and a relative tolerance),
throughput (over each run's send window) and objective verdicts. Exit 1 on a regression, 2 when
either run is invalid, 0 otherwise. Differences inside the tolerances are
listed but do not fail the comparison.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			res, err := compareBundles(args[0], args[1], history.Options{Tolerance: tol, MinDelta: minDelta, ErrorTolerance: errTol, ErrorRelTolerance: errRel})
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			for _, line := range res.Lines {
				fmt.Fprintln(cmd.OutOrStdout(), line)
			}
			switch code := res.ExitCode(); code {
			case 0:
				fmt.Fprintln(cmd.OutOrStdout(), "no regression")
				return nil
			default:
				return &ExitError{Code: code}
			}
		},
	}
	cmd.Flags().Float64Var(&tol, "tolerance", 0.10, "relative slack on latency and throughput (0.10 = 10%)")
	cmd.Flags().DurationVar(&minDelta, "min-delta", time.Millisecond, "latency changes smaller than this are never regressions")
	cmd.Flags().Float64Var(&errTol, "error-tolerance", 0.01, "how far the error rate (run-wide and per step) may rise, absolute (0.01 = one point)")
	cmd.Flags().Float64Var(&errRel, "error-relative-tolerance", 1, "how far the error rate may rise relative to the baseline (1 = it may double); applies once the rise is at least 0.1 point and the candidate has 5 or more errors")
	return cmd
}

// compareBundles loads two evidence directories and compares candidate
// with baseline.
func compareBundles(baseline, candidate string, opt history.Options) (history.Comparison, error) {
	a, err := run.LoadBundle(baseline)
	if err != nil {
		return history.Comparison{}, err
	}
	b, err := run.LoadBundle(candidate)
	if err != nil {
		return history.Comparison{}, err
	}
	return history.CompareRuns(bundleRun(a), bundleRun(b), opt), nil
}

func bundleRun(b run.Bundle) history.Run {
	return history.Run{Report: b.Report, Counters: b.Counters, Histograms: b.Histograms, Duration: b.Duration, SendWindow: b.SendWindow, Collection: b.Collection}
}

func newAdapters() *cobra.Command {
	parent := &cobra.Command{Use: "adapters", Short: "Manage adapters.lock"}
	var lockPath string
	parent.PersistentFlags().StringVar(&lockPath, "lock", "adapters.lock", "lockfile path")

	parent.AddCommand(&cobra.Command{
		Use:   "list",
		Short: "List pinned adapters",
		RunE: func(cmd *cobra.Command, _ []string) error {
			lock, err := readLock(lockPath)
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					fmt.Fprintln(cmd.OutOrStdout(), "no adapters")
					return nil
				}
				return err
			}
			for _, a := range lock.Adapters {
				fmt.Fprintf(cmd.OutOrStdout(), "%s %s\n", a.Name, a.Digest)
			}
			return nil
		},
	})
	parent.AddCommand(&cobra.Command{
		Use:   "add <name> <file>",
		Short: "Pin a file digest",
		Args:  cobra.ExactArgs(2),
		RunE: func(_ *cobra.Command, args []string) error {
			sum, err := fileSHA(args[1])
			if err != nil {
				return err
			}
			lock, err := readLock(lockPath)
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			return writeLock(lockPath, lock.pin(args[0], sum))
		},
	})
	parent.AddCommand(&cobra.Command{
		Use:   "verify <name> <file>",
		Short: "Check a file against the lock digest",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			lock, err := readLock(lockPath)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			sum, err := fileSHA(args[1])
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if err := lock.verify(args[0], sum); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			fmt.Fprintln(cmd.OutOrStdout(), "ok")
			return nil
		},
	})
	return parent
}

// parseGates applies --gate flags on top of the default validity gates: a
// flag replaces the limit of the signal it names and leaves the others in
// force. "signal=off" drops one gate. Unknown signals are refused, since a
// gate on a counter that does not exist always passes.
func parseGates(raw []string) (map[string]verdict.Gate, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := verdict.DefaultGates()
	for _, item := range raw {
		if item == "ci" {
			// The CI profile replaces the defaults; overrides after it
			// still apply.
			out = verdict.CIGates()
			continue
		}
		name, rest, ok := strings.Cut(item, "=")
		if !ok || name == "" {
			return nil, fmt.Errorf("gate %q must look like signal=lte:1 or signal=off", item)
		}
		if !verdict.KnownSignal(name) {
			return nil, fmt.Errorf("gate %q: unknown signal %q", item, name)
		}
		if rest == "off" {
			delete(out, name)
			continue
		}
		cmp, lim, ok2 := strings.Cut(rest, ":")
		if !ok2 || cmp == "" || !verdict.KnownComparison(cmp) {
			return nil, fmt.Errorf("gate %q must look like signal=lte:1 (lte, lt, gte or gt) or signal=off", item)
		}
		n, err := strconv.ParseFloat(lim, 64)
		if err != nil {
			return nil, fmt.Errorf("gate %q: %w", item, err)
		}
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return nil, fmt.Errorf("gate %q requires a finite limit", item)
		}
		out[name] = verdict.Gate{Comparison: cmp, Limit: n}
	}
	return out, nil
}

// allowFilePath is the allowlist file next to a scenario in base.
func allowFilePath(base string) string {
	return filepath.Join(base, ".typhon", "allow")
}

func readAllowFile(path string) []string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var hosts []string
	for line := range strings.SplitSeq(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		hosts = append(hosts, line)
	}
	return hosts
}

type lockFile struct {
	Adapters []lockEntry `json:"adapters"`
}

type lockEntry struct {
	Name   string `json:"name"`
	Digest string `json:"digest"`
}

// pin sets name's digest, adding an entry when name is not locked yet.
func (l lockFile) pin(name, digest string) lockFile {
	replaced := false
	for i := range l.Adapters {
		if l.Adapters[i].Name == name {
			l.Adapters[i].Digest = digest
			replaced = true
		}
	}
	if !replaced {
		l.Adapters = append(l.Adapters, lockEntry{Name: name, Digest: digest})
	}
	return l
}

// verify checks digest against the first entry for name.
func (l lockFile) verify(name, digest string) error {
	for _, a := range l.Adapters {
		if a.Name == name {
			if a.Digest != digest {
				return fmt.Errorf("digest mismatch for %s", name)
			}
			return nil
		}
	}
	return fmt.Errorf("adapter %s is not locked", name)
}

func readLock(path string) (lockFile, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return lockFile{}, err
	}
	var lock lockFile
	if err := json.Unmarshal(raw, &lock); err != nil {
		return lockFile{}, err
	}
	return lock, nil
}

func writeLock(path string, lock lockFile) error {
	raw, err := json.MarshalIndent(lock, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	return os.WriteFile(path, raw, 0o644)
}

func ensureGitignore(path string) error {
	const want = "evidence/\n*.pb\n"
	existing, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return os.WriteFile(path, []byte(want), 0o644)
		}
		return err
	}
	extra := gitignoreExtra(string(existing))
	if extra == "" {
		return nil
	}
	return appendFile(path, extra)
}

// gitignoreExtra is what a .gitignore holding text lacks of the evidence
// and plan patterns, starting on a new line.
func gitignoreExtra(text string) string {
	var extra string
	if !strings.Contains(text, "evidence/") {
		extra += "evidence/\n"
	}
	if !strings.Contains(text, "*.pb") {
		extra += "*.pb\n"
	}
	if extra != "" && len(text) > 0 && !strings.HasSuffix(text, "\n") {
		extra = "\n" + extra
	}
	return extra
}

// appendFile appends s to the existing file at path.
func appendFile(path, s string) (err error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := f.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()
	_, err = f.WriteString(s)
	return err
}

// colorFor reports whether output to w may use color: only a terminal.
func colorFor(w io.Writer) bool {
	f, ok := w.(*os.File)
	return ok && isTerminal(f)
}

// isTerminal reports whether f is an interactive terminal. /dev/null and
// other character devices are not, so a run fed from one never prompts.
func isTerminal(f *os.File) bool {
	if f == nil {
		return false
	}
	return term.IsTerminal(int(f.Fd()))
}

func fileSHA(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
