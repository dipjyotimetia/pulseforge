package cli

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/dipjyotimetia/typhon/internal/refserver"
	"github.com/spf13/cobra"
)

func newDemoServer() *cobra.Command {
	var listen, grpcListen, truth string
	cmd := &cobra.Command{
		Use:    "demo-server",
		Hidden: true,
		Short:  "Serve the reference echo target used by the accuracy harness",
		Long: `Serve the reference echo target used by the accuracy harness and the
documentation samples, until interrupted. To try Typhon, use
` + "`typhon mock-server`" + `, which ` + "`typhon init`" + `'s starter scenario targets.

  GET  /control/health   {"status":"ok"}
  GET  /http/echo        echoes the request, after a scripted service time
  POST /http/echo
  POST /control/script   sets latency, error and stall behaviour (JSON)
  GET  /control/truth    the server-side service times it recorded

--grpc also serves the gRPC echo service. Port 0 picks a free port; the
bound address is printed.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			srv, err := refserver.NewServer(listen, grpcListen, truth)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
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
	cmd.Flags().StringVar(&listen, "listen", "127.0.0.1:8088", "HTTP listen address")
	cmd.Flags().StringVar(&grpcListen, "grpc", "", "also serve the gRPC echo service at this address")
	cmd.Flags().StringVar(&truth, "truth-log", "", "append server-side service times to this JSONL file")
	return cmd
}
