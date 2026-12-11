package cli

import (
	"fmt"
	"runtime"
	"runtime/debug"

	"github.com/spf13/cobra"
)

// Version, Commit and Date are set by the release build with -ldflags -X.
// A plain "go install" falls back to the module version Go recorded.
var (
	Version = "dev"
	Commit  = ""
	Date    = ""
)

func version() string {
	v := Version
	if v == "dev" {
		if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
			v = bi.Main.Version
		}
	}
	return v
}

func newVersion() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the PulseForge version",
		Args:  cobra.NoArgs,
		Run: func(cmd *cobra.Command, _ []string) {
			fmt.Fprintf(cmd.OutOrStdout(), "pulseforge %s", version())
			if Commit != "" {
				fmt.Fprintf(cmd.OutOrStdout(), " (%s", Commit)
				if Date != "" {
					fmt.Fprintf(cmd.OutOrStdout(), ", %s", Date)
				}
				fmt.Fprint(cmd.OutOrStdout(), ")")
			}
			fmt.Fprintf(cmd.OutOrStdout(), " %s/%s %s\n", runtime.GOOS, runtime.GOARCH, runtime.Version())
		},
	}
}
