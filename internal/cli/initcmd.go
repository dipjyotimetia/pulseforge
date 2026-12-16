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

// The starter scenario's default target is `typhon mock-server`'s shop API.
const (
	defaultMockHost = "127.0.0.1:8080"
)

func newInit() *cobra.Command {
	var target string
	cmd := &cobra.Command{
		Use:   "init [dir]",
		Short: "Write a starter scenario, allowlist, and gitignore",
		Long: `Write a starter scenario.yaml, a .typhon/allow allowlist and a
.gitignore. By default the scenario is a shopper journey (log in, list
products, open one) against ` + "`typhon mock-server`" + ` on ` + defaultMockHost + `.
With --target it sends one GET per second to that URL instead.
Existing files are kept.`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			dir := "."
			if len(args) == 1 {
				dir = args[0]
			}
			if target == "" {
				return writeStarter(cmd.OutOrStdout(), dir, "", "127.0.0.1")
			}
			u, err := url.Parse(target)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("--target %q must be an http or https URL", target)}
			}
			return writeStarter(cmd.OutOrStdout(), dir, target, u.Hostname())
		},
	}
	cmd.Flags().StringVar(&target, "target", "", "URL the starter scenario requests once per second (its host is allowlisted); default: a journey against typhon mock-server")
	return cmd
}

// writeStarter writes the starter files into dir, keeping any that exist,
// and prints what it did and the next steps to out.
func writeStarter(out io.Writer, dir, target, host string) error {
	if err := os.MkdirAll(filepath.Join(dir, ".typhon"), 0o755); err != nil {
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
	allow := filepath.Join(dir, ".typhon", "allow")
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
	if target == "" {
		fmt.Fprintf(out, "  typhon mock-server &        # a local shop API on %s; or rerun init with --target URL\n", defaultMockHost)
	}
	fmt.Fprintln(out, "  typhon run scenario.yaml --html report.html")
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
	if target == "" {
		return starterJourney
	}
	r := strings.NewReplacer("{{TARGET}}", yamlQuote(target), "{{HOST}}", yamlQuote(host))
	return r.Replace(`# One GET per second for 30 seconds. Guide: https://github.com/dipjyotimetia/typhon/blob/main/docs/guide.md
name: starter
hardEnd: 30s
allowHosts: [{{HOST}}]
scenarios:
  - name: ping
    workload: constant:1/s
    steps:
      - name: get
        op: http
        kind: get
        url: {{TARGET}}
        timeout: 2s
thresholds:
  - {step: ping/get, p99: "<1s"}
  - {step: ping/get, error_rate: "<1%"}
`)
}

// starterJourney logs in to typhon mock-server's shop API, keeps the token
// and browses with it: captures, named variables, data and checks in a few
// lines.
const starterJourney = `# A shopper journey against ` + "`typhon mock-server`" + ` (start it first).
# Guide: https://github.com/dipjyotimetia/typhon/blob/main/docs/guide.md
name: starter
hardEnd: 30s
allowHosts: ["127.0.0.1"]
dataSources:
  # One number per journey, as {{n}}: user names and product ids.
  - {location: "range:1-1000", format: generator, selection: sequential}
scenarios:
  - name: shop
    workload: constant:5/s          # open loop: 5 new journeys per second
    steps:
      - name: login
        op: http
        kind: post
        url: http://127.0.0.1:8080/api/login
        json: {user: "u{{n}}"}
        captures:
          - {type: json_pointer, rule: /token, as: token}
      - name: products
        op: http
        kind: get
        url: http://127.0.0.1:8080/api/products
        headers: {Authorization: "Bearer {{token}}"}
      - pause: 100ms-300ms
      - name: product
        op: http
        kind: get
        url: http://127.0.0.1:8080/api/products/{{n}}
        headers: {Authorization: "Bearer {{token}}"}
        checks:
          - {name: got_token, expr: 'token.startsWith("tok_")'}
thresholds:
  - {step: shop/login, p99: "<500ms"}
  - {step: shop/product, p95: "<500ms"}
  - {step: shop/product, error_rate: "<1%"}
  - {metric: checks, statistic: rate, comparison: gte, limit: 99%}
`

// yamlQuote writes s as a double-quoted YAML string.
func yamlQuote(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `"`
}
