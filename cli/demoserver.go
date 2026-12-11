package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/dipjyotimetia/pulseforge/refserver/refsrv"
	"github.com/spf13/cobra"
)

func newDemoServer() *cobra.Command {
	var listen, grpcListen, truth string
	cmd := &cobra.Command{
		Use:   "demo-server",
		Short: "Serve a local target for trying PulseForge (the reference server)",
		Long: `Serve the reference target the starter scenario from ` + "`pulseforge init`" + ` points
at, until interrupted:

  GET  /control/health   {"status":"ok"}
  GET  /http/echo        echoes the request, after a scripted service time
  POST /http/echo
  POST /control/script   sets latency, error and stall behaviour (JSON)
  GET  /control/truth    the server-side service times it recorded

--grpc also serves the gRPC echo service. Port 0 picks a free port; the
bound address is printed.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			srv, err := refsrv.NewServer(listen, grpcListen, truth)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			ctx := cmd.Context()
			if ctx == nil {
				ctx = context.Background()
			}
			ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
			defer stop()
			if err := srv.Start(ctx); err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("demo-server: %w", err)}
			}
			fmt.Fprintf(cmd.OutOrStdout(), "demo server on %s (health: %s/control/health)\n", srv.BaseURL(), srv.BaseURL())
			if srv.GRPCAddr != "" {
				fmt.Fprintf(cmd.OutOrStdout(), "gRPC echo on %s\n", srv.GRPCAddr)
			}
			<-ctx.Done()
			return srv.Close()
		},
	}
	cmd.Flags().StringVar(&listen, "listen", defaultDemoListen, "HTTP listen address")
	cmd.Flags().StringVar(&grpcListen, "grpc", "", "also serve the gRPC echo service at this address")
	cmd.Flags().StringVar(&truth, "truth-log", "", "append server-side service times to this JSONL file")
	return cmd
}
