package cli

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/dipjyotimetia/pulseforge/compiler"
	"github.com/dipjyotimetia/pulseforge/controller"
	"github.com/dipjyotimetia/pulseforge/engine/correlator"
	"github.com/dipjyotimetia/pulseforge/history"
	"github.com/dipjyotimetia/pulseforge/importer"
	"github.com/dipjyotimetia/pulseforge/mcp"
	"github.com/dipjyotimetia/pulseforge/provisioner"
	"github.com/spf13/cobra"
)

func newController() *cobra.Command {
	var listen, secret string
	var workers, maxWorkers int
	var maxVU uint64
	var maxDur time.Duration
	cmd := &cobra.Command{
		Use:   "controller <scenario...>",
		Short: "Serve the worker control API for one run",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if secret == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --secret is required")}
			}
			plan, diags, err := compiler.Compile(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			lis, err := net.Listen("tcp", listen)
			if err != nil {
				return err
			}
			mgr := controller.New(controller.Options{
				Dir:             "evidence",
				Secret:          secret,
				ExpectedWorkers: workers,
				Limits: controller.Limits{
					MaxWorkers:      maxWorkers,
					MaxVirtualUsers: maxVU,
					MaxDuration:     maxDur,
				},
			})
			op := controller.Identity{Role: controller.RoleOperator, Subject: "cli"}
			if err := mgr.Open(op, plan); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			runID := plan.GetHeader().GetName()
			if runID == "" {
				runID = "run"
			}
			fmt.Fprintf(cmd.OutOrStdout(), "listening %s run %s\n", lis.Addr(), runID)
			errCh := make(chan error, 1)
			go func() { errCh <- mgr.Serve(lis) }()
			tickCtx, tickStop := context.WithCancel(cmd.Context())
			defer tickStop()
			go func() {
				t := time.NewTicker(time.Second)
				defer t.Stop()
				for {
					select {
					case <-tickCtx.Done():
						return
					case now := <-t.C:
						_ = mgr.Tick(now)
					}
				}
			}()
			sc := bufio.NewScanner(os.Stdin)
			for sc.Scan() {
				fields := strings.Fields(sc.Text())
				if len(fields) == 0 {
					continue
				}
				var call error
				switch fields[0] {
				case "start":
					call = mgr.Start(op, runID)
				case "pause":
					call = mgr.Pause(op, runID)
				case "resume":
					call = mgr.Resume(op, runID)
				case "abort":
					call = mgr.Abort(op, runID)
				case "finish":
					call = mgr.Finish(op, runID)
				case "phase":
					ph, err := mgr.Phase(runID, op)
					if err != nil {
						call = err
						break
					}
					fmt.Fprintln(cmd.OutOrStdout(), ph)
				default:
					fmt.Fprintf(cmd.ErrOrStderr(), "unknown command %s\n", fields[0])
				}
				if call != nil {
					fmt.Fprintln(cmd.ErrOrStderr(), call.Error())
				}
			}
			mgr.Stop()
			_ = lis.Close()
			err = <-errCh
			if err != nil && !strings.Contains(err.Error(), "closed") && !strings.Contains(err.Error(), "stopped") {
				return err
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&listen, "listen", "127.0.0.1:9090", "worker gRPC listen address")
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret used to check bearer tokens")
	cmd.Flags().IntVar(&workers, "workers", 1, "expected worker count for shard assignment")
	cmd.Flags().IntVar(&maxWorkers, "max-workers", 0, "cap on active workers (0 is unset)")
	cmd.Flags().Uint64Var(&maxVU, "max-vu", 0, "cap on summed in-flight ceilings")
	cmd.Flags().DurationVar(&maxDur, "max-duration", 0, "cap on hard-end duration")
	return cmd
}

func newWorker() *cobra.Command {
	var addr, secret, subject string
	var shard, count uint32
	cmd := &cobra.Command{
		Use:   "worker <scenario...>",
		Short: "Register with a controller and execute the assigned shard",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if secret == "" || subject == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("worker: --secret and --subject are required")}
			}
			plan, diags, err := compiler.Compile(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			token := controller.IssueToken(secret, controller.RoleWorker, subject)
			if count == 0 {
				count = 1
			}
			err = controller.RunWorker(cmd.Context(), addr, plan, token, nil, shard, count, nil)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&addr, "controller", "127.0.0.1:9090", "controller gRPC address")
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret")
	cmd.Flags().StringVar(&subject, "subject", "", "worker identity subject")
	cmd.Flags().Uint32Var(&shard, "shard", 0, "ignored; the controller binding sets the shard id")
	cmd.Flags().Uint32Var(&count, "shard-count", 1, "ignored; the controller binding sets the shard count")
	return cmd
}

func newCorrelator() *cobra.Command {
	var listen string
	var n, id int
	cmd := &cobra.Command{
		Use:   "correlator",
		Short: "Serve one correlation partition over HTTP",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if n < 1 {
				n = 1
			}
			role := &correlator.Role{Eng: correlator.New(), N: n, ID: id}
			lis, err := net.Listen("tcp", listen)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "listening %s\n", lis.Addr())
			srv := &http.Server{Handler: role.Handler()}
			go func() {
				<-cmd.Context().Done()
				_ = srv.Close()
			}()
			err = srv.Serve(lis)
			if err == http.ErrServerClosed {
				return nil
			}
			return err
		},
	}
	cmd.Flags().StringVar(&listen, "listen", "127.0.0.1:9091", "HTTP listen address")
	cmd.Flags().IntVar(&n, "partitions", 1, "partition count")
	cmd.Flags().IntVar(&id, "id", 0, "this role's partition id")
	return cmd
}

func newProvision() *cobra.Command {
	var image, namespace, out string
	var workers int
	cmd := &cobra.Command{
		Use:   "provision <scenario...>",
		Short: "Render Kubernetes manifests for a distributed run",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			plan, diags, err := compiler.Compile(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			raw, err := provisioner.Render(provisioner.RenderInput{
				Image:     image,
				Namespace: namespace,
				RunID:     plan.GetHeader().GetName(),
				Workers:   workers,
				Plan:      plan,
			})
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if out == "" || out == "-" {
				_, err = cmd.OutOrStdout().Write(raw)
				return err
			}
			return os.WriteFile(out, raw, 0o644)
		},
	}
	cmd.Flags().StringVar(&image, "image", "", "container image (required)")
	cmd.Flags().StringVar(&namespace, "namespace", "", "Kubernetes namespace")
	cmd.Flags().StringVar(&out, "out", "-", "manifest path or - for stdout")
	cmd.Flags().IntVar(&workers, "workers", 1, "worker replicas")
	return cmd
}

func newHistory() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "history list <dir>",
		Short: "List stored run summaries",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if args[0] != "list" {
				return &ExitError{Code: 3, Err: fmt.Errorf("history: unknown subcommand %s", args[0])}
			}
			recs, err := history.List(args[1])
			if err != nil {
				return err
			}
			if len(recs) == 0 {
				fmt.Fprintln(cmd.OutOrStdout(), "empty")
				return nil
			}
			for _, rec := range recs {
				fmt.Fprintf(cmd.OutOrStdout(), "%s %s exit=%d p99=%d\n", rec.RunID, rec.PlanDigest, rec.ExitCode, rec.P99Nanos)
			}
			return nil
		},
	}
	return cmd
}

func newImport() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "import <vegeta|k6> <file>",
		Short: "Convert a vegeta target list or a k6 snippet into scenario YAML",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			raw, err := os.ReadFile(args[1])
			if err != nil {
				return err
			}
			var yaml string
			switch args[0] {
			case "vegeta":
				yaml, err = importer.Vegeta(string(raw))
			case "k6":
				yaml, err = importer.K6(string(raw))
			default:
				return &ExitError{Code: 3, Err: fmt.Errorf("import: unknown format %s", args[0])}
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			fmt.Fprintln(cmd.OutOrStdout(), yaml)
			return nil
		},
	}
	return cmd
}

func newMCP() *cobra.Command {
	return &cobra.Command{
		Use:   "mcp",
		Short: "Serve plan tools over stdio MCP",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return mcp.NewServer().Serve(cmd.Context(), os.Stdin, cmd.OutOrStdout())
		},
	}
}
