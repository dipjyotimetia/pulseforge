package cli

import (
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/dipjyotimetia/typhon/internal/mockserver"
	"github.com/spf13/cobra"
)

func newMockServer() *cobra.Command {
	var (
		configPath string
		printCfg   bool
		listen     mockserver.Listen
	)
	cmd := &cobra.Command{
		Use:   "mock-server",
		Short: "Serve a multi-protocol system under test (HTTP, WebSocket, gRPC, Pub/Sub, Temporal) with configured latency",
		Long: `Serve mock services with seeded, configured service times and error rates,
for demos and for checking what Typhon reports against the truth:

  HTTP (--http, default :8080)
    POST /api/login           {"user":"u1"} -> {"token":"tok_..."}
    GET  /api/products        a page of 20 products (?page=N)
    GET  /api/products/{id}   one product (any positive id, else 404)
    POST /api/cart            Bearer token; {"sku":"...","qty":1} -> 201 {"cart_id":...}
    POST /api/checkout        Bearer token; {"cart_id":"..."} -> {"order_id":...} (1% 503 by default)
    GET  /ws/chat             WebSocket: "join" -> {"type":"joined"}, else {"type":"ack","echo":...}
    GET  /mock/stats          server-side count, errors, bytes and p50/p90/p95/p99 per endpoint
    POST /mock/reset          clear the stats
    GET  /mock/config         the effective configuration
    GET  /metrics             the same as Prometheus metrics (typhon_mock_*)
  gRPC (--grpc, default :50051): typhon.refserver.v0.Echo/Echo (unary,
    with server reflection) and typhon.stream.v0.Echo/Talk (bidi, the
    grpcstream adapter's default method)
  Pub/Sub REST (--pubsub, default :8085): the typhon-pubsub sidecar's
    emulator option
  Temporal HTTP API (--temporal, default :7243): the typhon-temporal
    sidecar's http option

--config reads a YAML or JSON file over the defaults (see --print-config):
per-endpoint latency (fixed, uniform, or lognormal by median and p99),
errorRate and errorStatus, Pub/Sub subscriptions, and the seed. An empty
listen address turns a protocol off.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := mockserver.LoadConfig(configPath)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			for flag, dst := range map[string]*string{"http": &cfg.Listen.HTTP, "grpc": &cfg.Listen.GRPC, "pubsub": &cfg.Listen.PubSub, "temporal": &cfg.Listen.Temporal} {
				if cmd.Flags().Changed(flag) {
					v, _ := cmd.Flags().GetString(flag)
					*dst = v
				}
			}
			if printCfg {
				fmt.Fprintln(cmd.OutOrStdout(), string(cfg.JSON()))
				return nil
			}
			srv, err := mockserver.New(cfg)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			if err := srv.Start(ctx); err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("mock-server: %w", err)}
			}
			out := cmd.OutOrStdout()
			for _, l := range []struct{ name, addr string }{
				{"http (shop API, /ws/chat, /mock/stats, /metrics)", srv.HTTPAddr},
				{"grpc", srv.GRPCAddr},
				{"pubsub", srv.PubSubAddr},
				{"temporal", srv.TemporalAddr},
			} {
				if l.addr != "" {
					fmt.Fprintf(out, "mock %s on %s\n", l.name, l.addr)
				}
			}
			<-ctx.Done()
			return srv.Close()
		},
	}
	f := cmd.Flags()
	f.StringVar(&configPath, "config", "", "YAML or JSON file of endpoint behaviour over the defaults")
	f.BoolVar(&printCfg, "print-config", false, "print the effective configuration as JSON and exit")
	f.StringVar(&listen.HTTP, "http", "", "HTTP listen address (default :8080; empty turns it off)")
	f.StringVar(&listen.GRPC, "grpc", "", "gRPC listen address (default :50051)")
	f.StringVar(&listen.PubSub, "pubsub", "", "Pub/Sub REST listen address (default :8085)")
	f.StringVar(&listen.Temporal, "temporal", "", "Temporal HTTP API listen address (default :7243)")
	cmd.AddCommand(newMockVerify())
	return cmd
}

func newMockVerify() *cobra.Command {
	var summaryPath, statsURL, mapPath string
	tol := mockserver.DefaultTolerance
	cmd := &cobra.Command{
		Use:   "verify",
		Short: "Check a run's reported counts and latencies against the mock server's own record",
		Long: `Compare a run's summary.json with the mock server's /mock/stats: for each
endpoint in --map, the requests and errors the run reported must equal what
the server handled, and each client p50, p95, p99 and mean must be no more
than --overhead above the server's service time (the network and both HTTP
or gRPC stacks) and no more than --under below it (histogram rounding).
An endpoint that several steps call is compared on the steps' merged
latency histograms, read from the evidence directory beside summary.json;
without them only its mean is checked.

Reset the server's record before the run (POST /mock/reset) so it holds
only that run. Exits 1 when anything differs.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			maps, err := mockserver.LoadMappings(mapPath)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			f, err := os.Open(summaryPath)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			defer f.Close()
			sum, err := mockserver.ReadClientSummary(f)
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("%s: %w", summaryPath, err)}
			}
			if err := sum.LoadHistograms(filepath.Dir(summaryPath), maps); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			snap, err := mockserver.FetchSnapshot(cmd.Context(), statsURL)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			rows := mockserver.Compare(sum, snap, maps, tol)
			out := cmd.OutOrStdout()
			if bad := mockserver.WriteRows(out, rows); bad > 0 {
				fmt.Fprintf(out, "\n%d mismatches\n", bad)
				return &ExitError{Code: 1, Err: fmt.Errorf("the run's report differs from the server's record")}
			}
			fmt.Fprintf(out, "\nall %d endpoints match the server's record\n", len(rows))
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&summaryPath, "summary", "evidence/summary.json", "the run's summary.json")
	f.StringVar(&statsURL, "stats", "http://localhost:8080/mock/stats", "the mock server's /mock/stats URL")
	f.StringVar(&mapPath, "map", "truth-map.yaml", "YAML list of {endpoint, steps, perOp, latency}")
	f.Float64Var(&tol.OverheadMS, "overhead", tol.OverheadMS, "most a client figure may exceed the server's, in ms")
	f.Float64Var(&tol.UnderMS, "under", tol.UnderMS, "most a client figure may fall below the server's, in ms")
	return cmd
}
