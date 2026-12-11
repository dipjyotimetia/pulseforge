package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/dipjyotimetia/pulseforge/importer"
	"github.com/spf13/cobra"
)

var importFormats = []string{"vegeta", "k6", "har", "jmeter", "postman", "openapi"}

func newImport() *cobra.Command {
	var assets, pauses bool
	cmd := &cobra.Command{
		Use:   "import <" + strings.Join(importFormats, "|") + "> <file>",
		Short: "Convert a Vegeta target list, k6 script, HAR capture, JMeter .jmx, Postman collection or OpenAPI 3 spec into scenario YAML",
		Long: `Convert another tool's test into a pulseforge scenario, written to stdout.
Comments at the top list what could not be translated. Review the result,
in particular recorded credentials, before running it.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			raw, err := os.ReadFile(args[1])
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			var yaml string
			switch strings.ToLower(args[0]) {
			case "vegeta":
				dir := filepath.Dir(args[1])
				yaml, err = importer.VegetaWith(string(raw), importer.VegetaOptions{ReadBody: func(p string) ([]byte, error) {
					if !filepath.IsAbs(p) {
						p = filepath.Join(dir, p)
					}
					return os.ReadFile(p)
				}})
			case "k6":
				yaml, err = importer.K6(string(raw))
			case "har":
				yaml, err = importer.HAR(string(raw), importer.HAROptions{IncludeAssets: assets, KeepPauses: pauses})
			case "jmeter", "jmx":
				yaml, err = importer.JMeter(string(raw))
			case "postman":
				yaml, err = importer.Postman(string(raw))
			case "openapi", "oas", "swagger":
				yaml, err = importer.OpenAPI(string(raw))
			default:
				return &ExitError{Code: 3, Err: fmt.Errorf("import: unknown format %s (want %s)", args[0], strings.Join(importFormats, ", "))}
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			fmt.Fprintln(cmd.OutOrStdout(), yaml)
			return nil
		},
	}
	cmd.Flags().BoolVar(&assets, "include-assets", false, "har: keep images, stylesheets, fonts and scripts")
	cmd.Flags().BoolVar(&pauses, "keep-pauses", false, "har: replay the recorded gaps between requests as pauses")
	return cmd
}
