// Package cli is the standalone pulseforge command set.
package cli

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/dipjyotimetia/pulseforge/history"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/dipjyotimetia/pulseforge/compiler"
	"github.com/dipjyotimetia/pulseforge/engine/report"
	"github.com/dipjyotimetia/pulseforge/engine/run"
	"github.com/dipjyotimetia/pulseforge/engine/verdict"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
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
	root := newRoot()
	root.SetArgs(args)
	root.SetOut(os.Stdout)
	root.SetErr(os.Stderr)
	ctx, stop := signalContext()
	defer stop()
	err := root.ExecuteContext(ctx)
	if err == nil {
		return 0
	}
	var exit *ExitError
	if errors.As(err, &exit) {
		if exit.Err != nil {
			fmt.Fprintln(os.Stderr, exit.Err.Error())
		}
		return exit.ExitCode()
	}
	fmt.Fprintln(os.Stderr, err.Error())
	return 3
}

func newRoot() *cobra.Command {
	root := &cobra.Command{
		Use:           "pulseforge",
		Short:         "Plan-driven load and journey engine",
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       version(),
	}
	root.AddCommand(
		newVersion(),
		newInit(),
		newValidate(),
		newCompile(),
		newPlan(),
		newRun(false),
		newRun(true),
		newReport(),
		newCompare(),
		newAdapters(),
		newController(),
		newLocal(),
		newToken(),
		newWorker(),
		newCorrelator(),
		newProvision(),
		newHistory(),
		newImport(),
		newMCP(),
		newDemoServer(),
		newCapacity(),
	)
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

func newRun(debug bool) *cobra.Command {
	use := "run <path...>"
	short := "Execute a scenario and write an evidence bundle"
	if debug {
		use = "debug <path...>"
		short = "Run one session and print source locations"
	}
	var (
		outDir    string
		allows    []string
		maxN      uint64
		executors int
		metricsAt string
		lab       bool
		high      bool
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
	)
	cmd := &cobra.Command{
		Use:   use,
		Short: short,
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !debug {
				if err := checkOutDir(outDir, force); err != nil {
					return err
				}
			}
			plan, err := loadPlanArgs(cmd, args)
			if err != nil {
				return err
			}
			for _, w := range compiler.Warnings(plan) {
				fmt.Fprintf(cmd.ErrOrStderr(), "warning: %s\n", w)
			}
			warnHooks(cmd.ErrOrStderr(), plan)
			if cmd.Flags().Changed("graceful-stop") && graceful <= 0 {
				graceful = -1 // an explicit 0s: cancel in-flight journeys at the end
			}
			base := filepath.Dir(args[0])
			allowFile := filepath.Join(base, ".pulseforge", "allow")
			fileAllows := readAllowFile(allowFile)
			parsed, err := parseGates(gates)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			var prompt func(string) (bool, error)
			if isTerminal(os.Stdin) {
				prompt = func(host string) (bool, error) {
					fmt.Fprintf(cmd.ErrOrStderr(), "allow %s? [y/N] ", host)
					var ans string
					if _, err := fmt.Fscanln(os.Stdin, &ans); err != nil {
						return false, err
					}
					return strings.EqualFold(ans, "y") || strings.EqualFold(ans, "yes"), nil
				}
			}
			observe, err := obsFlags.observe(otelEP)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			summary, err := run.Execute(cmd.Context(), run.Config{
				Observe:       observe,
				Plan:          plan,
				AllowHosts:    append(fileAllows, allows...),
				Lab:           lab,
				MaxArrivals:   maxN,
				Executors:     executors,
				MetricsListen: metricsAt,
				OutDir:        outDir,
				BaseDir:       base,
				Debug:         debug,
				AllowHighLoad: high,
				Gates:         parsed,
				Status:        cmd.ErrOrStderr(),
				NoProgress:    quiet,
				Prompt:        prompt,
				AllowFile:     allowFile,
				OTELEndpoint:  otelEP,
				OTELInsecure:  otelInsec,
				HardEnd:       duration,
				GracefulStop:  graceful,
				HTTPDebug:     cmd.ErrOrStderr(),
				HTTPDebugN:    httpDebug,
			})
			if err != nil {
				code := summary.ExitCode
				if code == 0 {
					code = 3
				}
				return &ExitError{Code: code, Err: err}
			}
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
			if !quiet && !debug {
				printRunSummary(cmd.ErrOrStderr(), summary.BundleDir, summary, apdexT)
			}
			if htmlPath != "" {
				if err := writeHTMLReport(summary.BundleDir, htmlPath, apdexT); err != nil {
					return err
				}
			}
			if histDir != "" {
				if err := appendHistory(histDir, plan, summary); err != nil {
					fmt.Fprintf(cmd.ErrOrStderr(), "history: %v\n", err)
				}
			}
			if err := obsFlags.after(cmd, summary, cmd.ErrOrStderr()); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if summary.ExitCode != 0 {
				return &ExitError{Code: summary.ExitCode}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&histDir, "history", "", "append this run's summary to DIR/history.jsonl")
	cmd.Flags().BoolVar(&quiet, "quiet", false, "print only the JSON verdict, not the readable summary")
	cmd.Flags().DurationVar(&duration, "duration", 0, "override the plan's hardEnd")
	cmd.Flags().DurationVar(&graceful, "graceful-stop", 0, "how long journeys in flight at the end may finish before they are cancelled (default: the plan's gracefulStop, else 30s; 0s cancels at once)")
	cmd.Flags().StringVar(&outDir, "out", "evidence", "evidence directory (must be empty or new, unless --force)")
	cmd.Flags().BoolVar(&force, "force", false, "replace an earlier run's evidence in --out")
	cmd.Flags().IntVar(&httpDebug, "http-debug", 0, "print the first N HTTP exchanges (method, URL, status, headers, start of the body; secrets redacted)")
	cmd.Flags().Lookup("http-debug").NoOptDefVal = "10"
	cmd.Flags().StringSliceVar(&allows, "allow", nil, "extra allowlisted host (repeatable)")
	cmd.Flags().Uint64Var(&maxN, "max-arrivals", 0, "cap arrivals per scenario (0 schedules what the profile needs)")
	cmd.Flags().StringVar(&metricsAt, "metrics-listen", "", "serve live Prometheus metrics at http://ADDR/metrics during the run")
	cmd.Flags().IntVar(&executors, "executors", 0, "journeys that may run at once (0 sizes from the scenarios' inFlight ceilings)")
	cmd.Flags().BoolVar(&lab, "lab", false, "permit lab targets that are also allowlisted")
	cmd.Flags().BoolVar(&high, "allow-high-load", false, "allow a run that schedules more than 10000 arrivals")
	cmd.Flags().StringSliceVar(&gates, "gate", nil, "override one validity gate: signal=lte:LIMIT, or signal=off; the other default gates stay")
	cmd.Flags().StringVar(&htmlPath, "html", "", "also write an HTML report")
	cmd.Flags().DurationVar(&apdexT, "apdex-t", report.DefaultApdexT, "APDEX satisfied threshold T for the HTML report")
	cmd.Flags().StringVar(&otelEP, "otel-endpoint", "", "OTLP HTTP endpoint (host:port)")
	cmd.Flags().BoolVar(&otelInsec, "otel-insecure", false, "send OTLP without TLS")
	obsFlags.register(cmd, 0, true)
	return cmd
}

func newReport() *cobra.Command {
	var htmlPath, title string
	var apdexT time.Duration
	var text bool
	cmd := &cobra.Command{
		Use:   "report <bundle>",
		Short: "Regenerate the JSON summary (and an HTML report) from an evidence bundle or a fleet run directory",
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
				color := false
				if f, ok := errOut.(*os.File); ok {
					color = isTerminal(f)
				}
				if err := report.WriteTextDir(args[0], errOut, report.TextOptions{Color: color, ApdexT: apdexT}); err != nil {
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
	var tol, errTol float64
	var minDelta time.Duration
	cmd := &cobra.Command{
		Use:   "compare <baseline> <candidate>",
		Short: "Compare a run with a baseline run and flag regressions",
		Long: `Compare two evidence directories: latency percentiles per metric, error
rate, throughput and objective verdicts. Exit 1 on a regression, 2 when
either run is invalid, 0 otherwise. Differences inside the tolerances are
listed but do not fail the comparison.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			a, err := run.LoadBundle(args[0])
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			b, err := run.LoadBundle(args[1])
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			res := history.CompareRuns(
				history.Run{Report: a.Report, Counters: a.Counters, Histograms: a.Histograms, Duration: a.Duration},
				history.Run{Report: b.Report, Counters: b.Counters, Histograms: b.Histograms, Duration: b.Duration},
				history.Options{Tolerance: tol, MinDelta: minDelta, ErrorTolerance: errTol},
			)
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
	cmd.Flags().Float64Var(&errTol, "error-tolerance", 0.01, "how far the error rate may rise, absolute (0.01 = one point)")
	return cmd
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
				if os.IsNotExist(err) {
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
			if err != nil && !os.IsNotExist(err) {
				return err
			}
			replaced := false
			for i := range lock.Adapters {
				if lock.Adapters[i].Name == args[0] {
					lock.Adapters[i].Digest = sum
					replaced = true
				}
			}
			if !replaced {
				lock.Adapters = append(lock.Adapters, lockEntry{Name: args[0], Digest: sum})
			}
			return writeLock(lockPath, lock)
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
			for _, a := range lock.Adapters {
				if a.Name == args[0] {
					if a.Digest != sum {
						return &ExitError{Code: 3, Err: fmt.Errorf("digest mismatch for %s", args[0])}
					}
					fmt.Fprintln(cmd.OutOrStdout(), "ok")
					return nil
				}
			}
			return &ExitError{Code: 3, Err: fmt.Errorf("adapter %s is not locked", args[0])}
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
		out[name] = verdict.Gate{Comparison: cmp, Limit: n}
	}
	return out, nil
}

func readAllowFile(path string) []string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var hosts []string
	for _, line := range strings.Split(string(raw), "\n") {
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
		if os.IsNotExist(err) {
			return os.WriteFile(path, []byte(want), 0o644)
		}
		return err
	}
	text := string(existing)
	var extra string
	if !strings.Contains(text, "evidence/") {
		extra += "evidence/\n"
	}
	if !strings.Contains(text, "*.pb") {
		extra += "*.pb\n"
	}
	if extra == "" {
		return nil
	}
	if len(text) > 0 && !strings.HasSuffix(text, "\n") {
		extra = "\n" + extra
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(extra)
	return err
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
