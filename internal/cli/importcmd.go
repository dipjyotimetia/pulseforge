package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/dipjyotimetia/typhon/internal/importer"
	"github.com/spf13/cobra"
)

var importFormats = []string{"vegeta", "k6", "har", "jmeter", "postman", "openapi"}

// convertImport converts raw, read from path, from format into scenario
// YAML. Vegeta body files resolve next to path.
func convertImport(format, path string, raw []byte, har importer.HAROptions) (string, error) {
	switch strings.ToLower(format) {
	case "vegeta":
		dir := filepath.Dir(path)
		return importer.VegetaWith(string(raw), importer.VegetaOptions{ReadBody: func(p string) ([]byte, error) {
			if !filepath.IsAbs(p) {
				p = filepath.Join(dir, p)
			}
			return os.ReadFile(p)
		}})
	case "k6":
		return importer.K6(string(raw))
	case "har":
		return importer.HAR(string(raw), har)
	case "jmeter", "jmx":
		return importer.JMeter(string(raw))
	case "postman":
		return importer.Postman(string(raw))
	case "openapi", "oas", "swagger":
		return importer.OpenAPI(string(raw))
	}
	return "", fmt.Errorf("import: unknown format %s (want %s)", format, strings.Join(importFormats, ", "))
}

func newImport() *cobra.Command {
	var assets, pauses bool
	cmd := &cobra.Command{
		Use:   "import <" + strings.Join(importFormats, "|") + "> <file>",
		Short: "Convert a HAR capture, Postman collection or OpenAPI 3 spec (experimental: JMeter .jmx, k6 script, Vegeta targets) into scenario YAML",
		Long: `Convert another tool's test into a typhon scenario, written to stdout.
Comments at the top list what could not be translated. Review the result,
in particular recorded credentials, before running it.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			raw, err := os.ReadFile(args[1])
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			yaml, err := convertImport(args[0], args[1], raw, importer.HAROptions{IncludeAssets: assets, KeepPauses: pauses})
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
