// Package cli is the standalone pulseforge command set.
package cli

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/dipjyotimetia/pulseforge/compiler"
	"github.com/dipjyotimetia/pulseforge/engine/run"
	"github.com/dipjyotimetia/pulseforge/engine/verdict"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"github.com/spf13/cobra"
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
	err := root.Execute()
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
		newToken(),
		newWorker(),
		newCorrelator(),
		newProvision(),
		newHistory(),
		newImport(),
		newMCP(),
	)
	return root
}

func newInit() *cobra.Command {
	return &cobra.Command{
		Use:   "init [dir]",
		Short: "Write a starter scenario, allowlist, and gitignore",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			dir := "."
			if len(args) == 1 {
				dir = args[0]
			}
			if err := os.MkdirAll(filepath.Join(dir, ".pulseforge"), 0o755); err != nil {
				return err
			}
			scenario := filepath.Join(dir, "scenario.yaml")
			if _, err := os.Stat(scenario); err != nil {
				if err := os.WriteFile(scenario, []byte(starterScenario), 0o644); err != nil {
					return err
				}
			}
			allow := filepath.Join(dir, ".pulseforge", "allow")
			if _, err := os.Stat(allow); err != nil {
				if err := os.WriteFile(allow, []byte("example.test\n127.0.0.1\n"), 0o644); err != nil {
					return err
				}
			}
			gi := filepath.Join(dir, ".gitignore")
			if err := ensureGitignore(gi); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "wrote %s\n", scenario)
			return nil
		},
	}
}

func newValidate() *cobra.Command {
	return &cobra.Command{
		Use:   "validate <path...>",
		Short: "Parse and statically check scenarios",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			diags, err := compiler.Validate(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return err
			}
			if len(diags) > 0 {
				return &ExitError{Code: 3, Err: errors.New("validation failed")}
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
			plan, diags, err := compiler.Compile(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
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
			plan, diags, err := compiler.Compile(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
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
	)
	cmd := &cobra.Command{
		Use:   use,
		Short: short,
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			plan, diags, err := compiler.Compile(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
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
			summary, err := run.Execute(cmd.Context(), run.Config{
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
				Prompt:        prompt,
				AllowFile:     allowFile,
				OTELEndpoint:  otelEP,
				OTELInsecure:  otelInsec,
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
			if htmlPath != "" {
				if err := os.WriteFile(htmlPath, verdict.HTML(summary.Report), 0o644); err != nil {
					return err
				}
			}
			if summary.ExitCode != 0 {
				return &ExitError{Code: summary.ExitCode}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&outDir, "out", "evidence", "evidence directory")
	cmd.Flags().StringSliceVar(&allows, "allow", nil, "extra allowlisted host (repeatable)")
	cmd.Flags().Uint64Var(&maxN, "max-arrivals", 0, "cap arrivals (0 uses the default cap)")
	cmd.Flags().StringVar(&metricsAt, "metrics-listen", "", "serve live Prometheus metrics at http://ADDR/metrics during the run")
	cmd.Flags().IntVar(&executors, "executors", 0, "journeys that may run at once (0 sizes from the scenarios' inFlight ceilings)")
	cmd.Flags().BoolVar(&lab, "lab", false, "permit lab targets that are also allowlisted")
	cmd.Flags().BoolVar(&high, "allow-high-load", false, "allow more than 10000 arrivals")
	cmd.Flags().StringSliceVar(&gates, "gate", nil, "override one validity gate: signal=lte:LIMIT, or signal=off; the other default gates stay")
	cmd.Flags().StringVar(&htmlPath, "html", "", "also write an HTML report")
	cmd.Flags().StringVar(&otelEP, "otel-endpoint", "", "OTLP HTTP endpoint (host:port)")
	cmd.Flags().BoolVar(&otelInsec, "otel-insecure", false, "send OTLP without TLS")
	return cmd
}

func newReport() *cobra.Command {
	var htmlPath string
	cmd := &cobra.Command{
		Use:   "report <bundle>",
		Short: "Regenerate the JSON summary from an evidence bundle",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			rep, err := run.LoadSummary(args[0])
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			raw, err := rep.SummaryJSON()
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "%s\n", raw)
			if htmlPath != "" {
				if err := os.WriteFile(htmlPath, verdict.HTML(rep), 0o644); err != nil {
					return err
				}
			}
			if rep.ExitCode != 0 {
				return &ExitError{Code: rep.ExitCode}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&htmlPath, "html", "", "write an HTML report")
	return cmd
}

func newCompare() *cobra.Command {
	return &cobra.Command{
		Use:   "compare <bundle> <bundle>",
		Short: "Diff validity and objective verdicts",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			a, err := run.LoadSummary(args[0])
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			b, err := run.LoadSummary(args[1])
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			objDiff, valDiff, lines := diffReports(a, b)
			if len(lines) == 0 {
				fmt.Fprintln(cmd.OutOrStdout(), "match")
				return nil
			}
			for _, line := range lines {
				fmt.Fprintln(cmd.OutOrStdout(), line)
			}
			if valDiff {
				return &ExitError{Code: 2}
			}
			if objDiff {
				return &ExitError{Code: 1}
			}
			return &ExitError{Code: 1}
		},
	}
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

func isTerminal(f *os.File) bool {
	if f == nil {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return fi.Mode()&os.ModeCharDevice != 0
}

func diffReports(a, b verdict.Report) (objDiff, valDiff bool, lines []string) {
	if len(a.Validity) != len(b.Validity) {
		valDiff = true
		lines = append(lines, fmt.Sprintf("validity count %d vs %d", len(a.Validity), len(b.Validity)))
	}
	n := len(a.Validity)
	if len(b.Validity) < n {
		n = len(b.Validity)
	}
	for i := 0; i < n; i++ {
		av, bv := &a.Validity[i], &b.Validity[i]
		if av.GetSignal() != bv.GetSignal() || av.GetPassed() != bv.GetPassed() || av.GetObserved() != bv.GetObserved() || av.GetLimit() != bv.GetLimit() {
			valDiff = true
			lines = append(lines, fmt.Sprintf("validity %s observed %g/%g passed %v vs %s observed %g/%g passed %v",
				av.GetSignal(), av.GetObserved(), av.GetLimit(), av.GetPassed(),
				bv.GetSignal(), bv.GetObserved(), bv.GetLimit(), bv.GetPassed()))
		}
	}
	if len(a.Objectives) != len(b.Objectives) {
		objDiff = true
		lines = append(lines, fmt.Sprintf("objective count %d vs %d", len(a.Objectives), len(b.Objectives)))
	}
	m := len(a.Objectives)
	if len(b.Objectives) < m {
		m = len(b.Objectives)
	}
	for i := 0; i < m; i++ {
		ao, bo := &a.Objectives[i], &b.Objectives[i]
		if ao.GetMetricKey() != bo.GetMetricKey() || ao.GetPassed() != bo.GetPassed() || ao.GetObserved() != bo.GetObserved() || ao.GetStatistic() != bo.GetStatistic() {
			objDiff = true
			lines = append(lines, fmt.Sprintf("objective %s %s observed %g vs %g passed %v/%v",
				ao.GetMetricKey(), ao.GetStatistic(), ao.GetObserved(), bo.GetObserved(), ao.GetPassed(), bo.GetPassed()))
		}
	}
	return objDiff, valDiff, lines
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

const starterScenario = `name: starter
seed: 1
hardEnd: 30s
allowHosts: [example.test, 127.0.0.1]
scenarios:
  - name: ping
    workload: constant:1/s
    overload: Drop
    slots: 1
    inFlight: 4
    steps:
      # Point this at refserver (-http 127.0.0.1:8088) before raising the rate.
      - name: get
        op: http
        kind: get
        url: http://127.0.0.1:8088/control/health
        timeout: 2s
      - end: true
metrics:
  - {scenario: ping, step: get, measure: latency_nano}
thresholds:
  - {metric: 0, statistic: p99, comparison: lte, limit: 5000000000}
`
