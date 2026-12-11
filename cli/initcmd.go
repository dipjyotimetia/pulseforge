package cli

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"
)

// defaultTarget is what `pulseforge demo-server` serves by default.
const (
	defaultDemoListen = "127.0.0.1:8088"
	defaultTarget     = "http://" + defaultDemoListen + "/control/health"
)

func newInit() *cobra.Command {
	var target string
	cmd := &cobra.Command{
		Use:   "init [dir]",
		Short: "Write a starter scenario, allowlist, and gitignore",
		Long: `Write a starter scenario.yaml, a .pulseforge/allow allowlist and a
.gitignore. The scenario sends one GET per second to --target, by default
the health endpoint of ` + "`pulseforge demo-server`" + ` on ` + defaultDemoListen + `.
Existing files are kept.`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			dir := "."
			if len(args) == 1 {
				dir = args[0]
			}
			u, err := url.Parse(target)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("--target %q must be an http or https URL", target)}
			}
			return writeStarter(cmd.OutOrStdout(), dir, target, u.Hostname())
		},
	}
	cmd.Flags().StringVar(&target, "target", defaultTarget, "URL the starter scenario requests (its host is allowlisted)")
	return cmd
}

// writeStarter writes the starter files into dir, keeping any that exist,
// and prints what it did and the next steps to out.
func writeStarter(out io.Writer, dir, target, host string) error {
	if err := os.MkdirAll(filepath.Join(dir, ".pulseforge"), 0o755); err != nil {
		return err
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	wrote, err := writeIfMissing(scenario, starterScenario(target, host))
	if err != nil {
		return err
	}
	if wrote {
		fmt.Fprintf(out, "wrote %s\n", scenario)
	} else {
		fmt.Fprintf(out, "kept existing %s\n", scenario)
	}
	allow := filepath.Join(dir, ".pulseforge", "allow")
	if wrote, err := writeIfMissing(allow, host+"\n"); err != nil {
		return err
	} else if !wrote {
		fmt.Fprintf(out, "kept existing %s\n", allow)
	}
	if err := ensureGitignore(filepath.Join(dir, ".gitignore")); err != nil {
		return err
	}
	fmt.Fprintln(out, "\nnext steps:")
	if dir != "." {
		fmt.Fprintf(out, "  cd %s\n", dir)
	}
	if target == defaultTarget {
		fmt.Fprintf(out, "  pulseforge demo-server &        # a local target on %s; or rerun init with --target URL\n", defaultDemoListen)
	}
	fmt.Fprintln(out, "  pulseforge run scenario.yaml --html report.html")
	return nil
}

// writeIfMissing writes data to path unless something is already there.
func writeIfMissing(path, data string) (bool, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if errors.Is(err, fs.ErrExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if _, err := f.WriteString(data); err != nil {
		f.Close()
		return false, err
	}
	return true, f.Close()
}

func starterScenario(target, host string) string {
	r := strings.NewReplacer("{{TARGET}}", yamlQuote(target), "{{HOST}}", yamlQuote(host))
	return r.Replace(`name: starter
seed: 1
hardEnd: 30s
allowHosts: [{{HOST}}]
scenarios:
  - name: ping
    workload: constant:1/s
    overload: Drop
    slots: 1
    inFlight: 4
    steps:
      - name: get
        op: http
        kind: get
        url: {{TARGET}}
        timeout: 2s
      - end: true
metrics:
  - {scenario: ping, step: get, measure: latency_nano}
thresholds:
  - {metric: 0, statistic: p99, comparison: lte, limit: 5s}
`)
}

// yamlQuote writes s as a double-quoted YAML string.
func yamlQuote(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `"`
}
