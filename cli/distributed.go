package cli

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dipjyotimetia/pulseforge/compiler"
	"github.com/dipjyotimetia/pulseforge/controller"
	"github.com/dipjyotimetia/pulseforge/engine/correlator"
	"github.com/dipjyotimetia/pulseforge/engine/run"
	"github.com/dipjyotimetia/pulseforge/history"
	"github.com/dipjyotimetia/pulseforge/importer"
	"github.com/dipjyotimetia/pulseforge/mcp"
	"github.com/dipjyotimetia/pulseforge/provisioner"
	"github.com/spf13/cobra"
)

// secretEnv names the environment variable that may carry the auth secret, so
// it need not appear in process arguments or pod specs.
const secretEnv = "PULSEFORGE_SECRET"

// tokenEnv carries a pre-issued worker token, so a worker can authenticate
// without holding the secret that mints operator tokens.
const tokenEnv = "PULSEFORGE_TOKEN"

// init names this build for the controller's fleet check, so workers from
// different releases cannot share one run.
func init() {
	if controller.EngineVersion == "" {
		controller.EngineVersion = version()
		if Commit != "" {
			controller.EngineVersion += "+" + Commit
		}
	}
}

func resolveSecret(flag string) string {
	if flag != "" {
		return flag
	}
	return os.Getenv(secretEnv)
}

func newController() *cobra.Command {
	var listen, secret, evidenceDir string
	var workers, maxWorkers int
	var tlsCert, tlsKey, tlsClientCA string
	var maxVU, maxArrivals uint64
	var maxSkew time.Duration
	var allowHigh bool
	var maxDur, registerTimeout, finishGrace time.Duration
	var auto bool
	cmd := &cobra.Command{
		Use:   "controller <scenario...>",
		Short: "Serve the worker control API for one run",
		Long: `Serve the worker control API for one run.

Interactive mode reads commands from stdin: start, pause, resume, abort,
finish, finish partial, phase.

--auto runs the lifecycle unattended (for CI and Kubernetes): wait for every
worker slot to register, start, wait for the hard end and all uploads, finish,
and exit with the fleet verdict code (0 pass, 1 objective fail, 2 invalid,
3 tool error). If uploads are still missing after --finish-grace, the run is
finished partially and judged invalid.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			secret = resolveSecret(secret)
			if secret == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --secret or %s is required", secretEnv)}
			}
			if auto && workers < 1 {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --auto needs --workers of at least 1")}
			}
			if maxArrivals > run.SafetyCap && !allowHigh {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --max-arrivals %d exceeds %d; pass --allow-high-load", maxArrivals, run.SafetyCap)}
			}
			plan, diags, err := compiler.Compile(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			var tlsCfg *tls.Config
			if tlsCert != "" || tlsKey != "" || tlsClientCA != "" {
				tlsCfg, err = controller.ServerTLS(tlsCert, tlsKey, tlsClientCA)
				if err != nil {
					return &ExitError{Code: 3, Err: err}
				}
			}
			lis, err := net.Listen("tcp", listen)
			if err != nil {
				return err
			}
			mgr := controller.New(controller.Options{
				TLS:             tlsCfg,
				Dir:             evidenceDir,
				Secret:          secret,
				ExpectedWorkers: workers,
				MaxArrivals:     maxArrivals,
				MaxClockSkew:    maxSkew,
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
			fmt.Fprintf(cmd.OutOrStdout(), "listening %s run %s (dashboard and /metrics on the same address)\n", lis.Addr(), runID)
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
			var runErr error
			if auto {
				runErr = runAuto(cmd.Context(), cmd, mgr, op, runID, registerTimeout, finishGrace, nil)
			} else {
				runInteractive(cmd, mgr, op, runID)
			}
			// Give workers a moment to read StopWorker before the server goes away.
			time.Sleep(200 * time.Millisecond)
			mgr.Stop()
			_ = lis.Close()
			err = <-errCh
			if err != nil && !strings.Contains(err.Error(), "closed") && !strings.Contains(err.Error(), "stopped") {
				return err
			}
			if runErr != nil {
				return runErr
			}
			rep, ok := mgr.Report()
			if !ok {
				// A run that never started sent no load, so quitting is fine.
				// Aborted, or stdin ended mid-run: there is no verdict to
				// vouch for the load that was sent, so do not report success.
				ph, _ := mgr.Phase(runID, op)
				if ph == controller.PhaseValidated || ph == controller.PhaseCreated {
					return nil
				}
				return &ExitError{Code: 2, Err: fmt.Errorf("controller: run ended in phase %s without a verdict", ph)}
			}
			if rep.ExitCode != 0 {
				return &ExitError{Code: rep.ExitCode}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&listen, "listen", "127.0.0.1:9090", "worker gRPC listen address")
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret used to check bearer tokens (or set "+secretEnv+")")
	cmd.Flags().StringVar(&evidenceDir, "evidence-dir", "evidence", "directory for worker uploads and merged evidence")
	cmd.Flags().IntVar(&workers, "workers", 1, "expected worker count for shard assignment")
	cmd.Flags().IntVar(&maxWorkers, "max-workers", 0, "cap on active workers (0 is unset)")
	cmd.Flags().Uint64Var(&maxVU, "max-vu", 0, "cap on summed in-flight ceilings")
	cmd.Flags().DurationVar(&maxDur, "max-duration", 0, "cap on hard-end duration")
	cmd.Flags().Uint64Var(&maxArrivals, "max-arrivals", 0, "per-scenario arrival budget for the whole fleet (0 keeps the workers' 10000 default)")
	cmd.Flags().BoolVar(&allowHigh, "allow-high-load", false, "allow --max-arrivals above 10000")
	cmd.Flags().DurationVar(&maxSkew, "max-clock-skew", 0, "mark the fleet verdict invalid when a worker's clock offset is uncertain by more than this (0 only records it in fleet.json)")
	cmd.Flags().StringVar(&tlsCert, "tls-cert", "", "serve TLS with this PEM certificate")
	cmd.Flags().StringVar(&tlsKey, "tls-key", "", "PEM private key for --tls-cert")
	cmd.Flags().StringVar(&tlsClientCA, "tls-client-ca", "", "require worker certificates signed by this PEM CA (mutual TLS)")
	cmd.Flags().BoolVar(&auto, "auto", false, "run the lifecycle unattended and exit with the verdict code")
	cmd.Flags().DurationVar(&registerTimeout, "register-timeout", 5*time.Minute, "--auto: how long to wait for every worker slot to register")
	cmd.Flags().DurationVar(&finishGrace, "finish-grace", 2*time.Minute, "--auto: how long after the hard end to wait for uploads")
	return cmd
}

func runInteractive(cmd *cobra.Command, mgr *controller.Manager, op controller.Identity, runID string) {
	sc := bufio.NewScanner(cmd.InOrStdin())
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
			if len(fields) > 1 && fields[1] == "partial" {
				call = mgr.FinishPartial(op, runID)
			} else {
				call = mgr.Finish(op, runID)
			}
			if call == nil {
				printVerdict(cmd, mgr)
			}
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
}

// runAuto drives one run to completion without an operator.
// lost, when not nil, counts worker slots known to be gone for good after
// the start (a local worker process that died): runAuto stops waiting for
// their uploads and finishes partially, so the verdict is invalid.
func runAuto(ctx context.Context, cmd *cobra.Command, mgr *controller.Manager, op controller.Identity, runID string, registerTimeout, finishGrace time.Duration, lost func() int) error {
	if lost == nil {
		lost = func() int { return 0 }
	}
	out := cmd.OutOrStdout()
	poll := func(until time.Time, done func(controller.Progress) bool) (controller.Progress, bool, error) {
		t := time.NewTicker(200 * time.Millisecond)
		defer t.Stop()
		for {
			p := mgr.Progress(time.Now())
			if done(p) {
				return p, true, nil
			}
			if !until.IsZero() && time.Now().After(until) {
				return p, false, nil
			}
			select {
			case <-ctx.Done():
				return p, false, ctx.Err()
			case <-t.C:
			}
		}
	}
	abort := func(err error) error {
		_ = mgr.Abort(op, runID)
		return &ExitError{Code: 3, Err: err}
	}

	p, ok, err := poll(time.Now().Add(registerTimeout), func(p controller.Progress) bool { return p.Registered >= p.Slots })
	if err != nil {
		return abort(err)
	}
	if !ok {
		return abort(fmt.Errorf("controller: %d of %d workers registered within %s", p.Registered, p.Slots, registerTimeout))
	}
	if err := mgr.Start(op, runID); err != nil {
		return abort(err)
	}
	p = mgr.Progress(time.Now())
	fmt.Fprintf(out, "started %d workers; hard end %s\n", p.Slots, p.Deadline.Format(time.RFC3339))
	p, ok, err = poll(p.Deadline.Add(finishGrace), func(p controller.Progress) bool { return p.Uploaded+lost() >= p.Slots })
	if err != nil {
		return abort(err)
	}
	if ok && p.Uploaded < p.Slots {
		fmt.Fprintf(cmd.ErrOrStderr(), "controller: %d of %d workers were lost; finishing partially\n", p.Slots-p.Uploaded, p.Slots)
		err = mgr.FinishPartial(op, runID)
	} else if ok {
		err = mgr.Finish(op, runID)
	} else {
		fmt.Fprintf(cmd.ErrOrStderr(), "controller: %d of %d uploads after the grace period; finishing partially\n", p.Uploaded, p.Slots)
		err = mgr.FinishPartial(op, runID)
	}
	if err != nil {
		return &ExitError{Code: 3, Err: err}
	}
	printVerdict(cmd, mgr)
	return nil
}

func printVerdict(cmd *cobra.Command, mgr *controller.Manager) {
	rep, ok := mgr.Report()
	if !ok {
		return
	}
	out := cmd.OutOrStdout()
	fmt.Fprintf(out, "verdict exit=%d invalid=%t objective_fail=%t\n", rep.ExitCode, rep.Invalid, rep.ObjectiveFail)
	for i := range rep.Validity {
		v := &rep.Validity[i]
		if !v.Passed {
			fmt.Fprintf(out, "  invalid: %s observed=%g limit=%g\n", v.Signal, v.Observed, v.Limit)
		}
	}
	for i := range rep.Objectives {
		o := &rep.Objectives[i]
		if !o.Passed {
			fmt.Fprintf(out, "  objective failed: %s %s observed=%g limit=%g\n", o.MetricKey, o.Statistic, o.Observed, o.Limit)
		}
	}
}

func newWorker() *cobra.Command {
	var addr, secret, subject, token string
	var tlsOn bool
	var tlsCA, tlsCert, tlsKey, tlsServerName, metricsAt string
	var executors int
	var shard, count uint32
	cmd := &cobra.Command{
		Use:   "worker <scenario...>",
		Short: "Register with a controller and execute the assigned shard",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if token == "" {
				token = os.Getenv(tokenEnv)
			}
			if subject == "" {
				subject = os.Getenv("PULSEFORGE_SUBJECT")
			}
			joining := strings.HasPrefix(token, controller.RoleJoin+":")
			if joining && subject == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("worker: a join token needs --subject (or PULSEFORGE_SUBJECT) to name this worker")}
			}
			if token == "" {
				secret = resolveSecret(secret)
				if secret == "" || subject == "" {
					return &ExitError{Code: 3, Err: fmt.Errorf("worker: pass --token (or %s), or --secret (or %s) with --subject (or PULSEFORGE_SUBJECT)", tokenEnv, secretEnv)}
				}
				token = controller.IssueToken(secret, controller.RoleWorker, subject)
			}
			plan, diags, err := compiler.Compile(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if count == 0 {
				count = 1
			}
			ctx := cmd.Context()
			if joining {
				ctx = controller.WithInstanceID(ctx, subject)
			}
			if tlsOn || tlsCA != "" || tlsCert != "" || tlsKey != "" || tlsServerName != "" {
				cfg, terr := controller.ClientTLS(tlsCA, tlsCert, tlsKey, tlsServerName)
				if terr != nil {
					return &ExitError{Code: 3, Err: terr}
				}
				ctx = controller.WithClientTLS(ctx, cfg)
			}
			// Data files resolve next to the first scenario, as in `run`.
			base := filepath.Dir(args[0])
			ctx = controller.WithRunOptions(ctx, func(c *run.Config) {
				c.BaseDir = base
				c.MetricsListen = metricsAt
				c.Executors = executors
				if metricsAt != "" || executors > 0 {
					c.Status = cmd.ErrOrStderr()
				}
			})
			err = controller.RunWorker(ctx, addr, plan, token, nil, shard, count, nil)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&addr, "controller", "127.0.0.1:9090", "controller address: host:port or an http(s):// URL")
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret (or set "+secretEnv+"); prefer --token so workers never hold the secret")
	cmd.Flags().StringVar(&subject, "subject", "", "worker identity subject, unique per worker (or set PULSEFORGE_SUBJECT)")
	cmd.Flags().StringVar(&token, "token", "", "pre-issued worker or join token from `pulseforge token` (or set "+tokenEnv+"); a join token also needs --subject")
	cmd.Flags().StringVar(&metricsAt, "metrics-listen", "", "serve live Prometheus metrics at http://ADDR/metrics while the shard runs")
	cmd.Flags().IntVar(&executors, "executors", 0, "journeys that may run at once (0 sizes from the scenarios' inFlight ceilings)")
	cmd.Flags().BoolVar(&tlsOn, "tls", false, "dial the controller over TLS using the system roots")
	cmd.Flags().StringVar(&tlsCA, "tls-ca", "", "dial over TLS and trust this PEM CA for the controller")
	cmd.Flags().StringVar(&tlsCert, "tls-cert", "", "PEM client certificate for mutual TLS")
	cmd.Flags().StringVar(&tlsKey, "tls-key", "", "PEM private key for --tls-cert")
	cmd.Flags().StringVar(&tlsServerName, "tls-server-name", "", "name to verify on the controller certificate")
	cmd.Flags().Uint32Var(&shard, "shard", 0, "ignored; the controller binding sets the shard id")
	cmd.Flags().Uint32Var(&count, "shard-count", 1, "ignored; the controller binding sets the shard count")
	return cmd
}

func newCorrelator() *cobra.Command {
	var listen, corrToken string
	var n, id int
	var maxQueued int64
	cmd := &cobra.Command{
		Use:   "correlator",
		Short: "Serve one correlation partition over HTTP",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if n < 1 {
				n = 1
			}
			eng := correlator.New()
			eng.SetMaxQueuedBytes(maxQueued)
			if corrToken == "" {
				corrToken = os.Getenv("PULSEFORGE_CORRELATOR_TOKEN")
			}
			if corrToken == "" && !isLoopback(listen) {
				return &ExitError{Code: 3, Err: fmt.Errorf("correlator: listening on %s without a token; pass --token (or PULSEFORGE_CORRELATOR_TOKEN), or listen on a loopback address", listen)}
			}
			role := &correlator.Role{Eng: eng, N: n, ID: id, Token: corrToken}
			lis, err := net.Listen("tcp", listen)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "listening %s\n", lis.Addr())
			srv := &http.Server{
				Handler:           role.Handler(),
				ReadHeaderTimeout: 10 * time.Second,
				IdleTimeout:       2 * time.Minute,
			}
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
	cmd.Flags().Int64Var(&maxQueued, "max-queued-bytes", correlator.DefaultMaxQueuedBytes, "payload bytes held for keys nobody awaits yet; deliveries past it are refused")
	cmd.Flags().StringVar(&corrToken, "token", "", "bearer token every request must carry (or set PULSEFORGE_CORRELATOR_TOKEN); required unless --listen is loopback")
	return cmd
}

func newProvision() *cobra.Command {
	var image, namespace, out, secretName, joinSecretName, secret, evidenceClaim, tlsSecret, corrSecret string
	var workers int
	var correlatorOn, mintJoin bool
	cmd := &cobra.Command{
		Use:   "provision <scenario...>",
		Short: "Render Kubernetes manifests for a distributed run",
		Long: `Render Kubernetes manifests for a distributed run: a ConfigMap with the
scenario files, a controller Service and Job (pulseforge controller --auto),
and a worker Job. Only the controller holds the auth secret. Workers hold a
join token that can only register workers of this run; each worker gets a
token of its own back. Create both Secrets first, for example:

  export PULSEFORGE_SECRET=$(openssl rand -hex 32)
  kubectl create secret generic pulseforge-auth --from-literal=secret=$PULSEFORGE_SECRET
  kubectl create secret generic pulseforge-join \
    --from-literal=token=$(pulseforge token --role join --subject <run id>)

The run id is the scenario's name: field. Or pass --mint-join-token to render
the join Secret into the manifests; a file written with --out is then
created readable by its owner only.

Object names carry the run id (pulseforge-<run id>-controller and so on), so
runs can share a namespace. With --tls-secret, the certificate must name
pulseforge-<run id>-controller.<namespace>.svc. Pods run as the image's
nonroot user under the "restricted" Pod Security Standard, a
PodDisruptionBudget holds off node drains during the run, and finished Jobs
are removed after a day (controller) or an hour (workers).

The scenario files, the files they include and their csv and jsonl data
sources ship in the ConfigMap with their relative layout kept (1 MB in all).
The controller Job exits with the fleet verdict code.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var visited []string
			plan, diags, err := compiler.Compile(args, compiler.Options{Visit: func(p string) { visited = append(visited, p) }})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			support, err := provisioner.SupportFiles(args, visited, plan)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			var joinToken string
			if mintJoin {
				secret = resolveSecret(secret)
				if secret == "" {
					return &ExitError{Code: 3, Err: fmt.Errorf("provision: --mint-join-token needs --secret or %s", secretEnv)}
				}
				joinToken = controller.IssueToken(secret, controller.RoleJoin, controller.PlanRunID(plan))
			}
			files := make([]provisioner.ScenarioFile, 0, len(args))
			for _, path := range args {
				body, err := os.ReadFile(path)
				if err != nil {
					return &ExitError{Code: 3, Err: err}
				}
				files = append(files, provisioner.ScenarioFile{Name: path, Content: body})
			}
			raw, err := provisioner.Render(provisioner.RenderInput{
				Image:            image,
				Namespace:        namespace,
				RunID:            plan.GetHeader().GetName(),
				Workers:          workers,
				Plan:             plan,
				Scenarios:        files,
				Files:            support,
				SecretName:       secretName,
				JoinSecretName:   joinSecretName,
				JoinToken:        joinToken,
				EvidenceClaim:    evidenceClaim,
				Correlator:       correlatorOn,
				TLSSecret:        tlsSecret,
				CorrelatorSecret: corrSecret,
			})
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if out == "" || out == "-" {
				_, err = cmd.OutOrStdout().Write(raw)
				return err
			}
			mode := os.FileMode(0o644)
			if joinToken != "" {
				// The manifest holds a credential.
				mode = 0o600
			}
			return os.WriteFile(out, raw, mode)
		},
	}
	cmd.Flags().StringVar(&image, "image", "", "container image (required)")
	cmd.Flags().StringVar(&namespace, "namespace", "", "Kubernetes namespace")
	cmd.Flags().StringVar(&out, "out", "-", "manifest path or - for stdout")
	cmd.Flags().IntVar(&workers, "workers", 1, "worker replicas")
	cmd.Flags().StringVar(&secretName, "secret-name", "pulseforge-auth", "existing Secret whose key \"secret\" holds the auth secret")
	cmd.Flags().StringVar(&joinSecretName, "join-secret-name", "pulseforge-join", "Secret whose key \"token\" holds the workers' join token")
	cmd.Flags().BoolVar(&mintJoin, "mint-join-token", false, "mint the join token with the auth secret and render its Secret (the manifest then holds the token)")
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret for --mint-join-token (or set "+secretEnv+"); it is never rendered")
	cmd.Flags().StringVar(&evidenceClaim, "evidence-claim", "", "PersistentVolumeClaim for controller evidence (default emptyDir)")
	cmd.Flags().BoolVar(&correlatorOn, "correlator", false, "also render the standalone correlator Service and Deployment")
	cmd.Flags().StringVar(&corrSecret, "correlator-secret", "pulseforge-correlator", "existing Secret whose key \"token\" the correlator requires as a bearer token")
	cmd.Flags().StringVar(&tlsSecret, "tls-secret", "", "existing Secret with tls.crt, tls.key and ca.crt: the controller serves TLS and workers verify it")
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
	var assets, pauses bool
	cmd := &cobra.Command{
		Use:   "import <vegeta|k6|har|jmeter> <file>",
		Short: "Convert a Vegeta target list, k6 script, HAR capture or JMeter .jmx into scenario YAML",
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
			case "har":
				yaml, err = importer.HAR(string(raw), importer.HAROptions{IncludeAssets: assets, KeepPauses: pauses})
			case "jmeter", "jmx":
				yaml, err = importer.JMeter(string(raw))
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
	cmd.Flags().BoolVar(&assets, "include-assets", false, "har: keep images, stylesheets, fonts and scripts")
	cmd.Flags().BoolVar(&pauses, "keep-pauses", false, "har: replay the recorded gaps between requests as pauses")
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

func newToken() *cobra.Command {
	var secret, role, subject string
	cmd := &cobra.Command{
		Use:   "token",
		Short: "Print a bearer token for the controller (viewer, operator or worker)",
		Long: `Print a bearer token signed with the run secret (--secret or ` + secretEnv + `).
A viewer token reads the dashboard, /api/status and the Watch stream; an
operator token can also drive the run. A worker token is one worker's identity.
A join token (--subject is the run id, the scenario name) only registers
workers of that run: each worker gets its own token back, so a whole fleet can
share it without holding the secret.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			secret = resolveSecret(secret)
			if secret == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("token: --secret or %s is required", secretEnv)}
			}
			switch role {
			case controller.RoleViewer, controller.RoleOperator, controller.RoleWorker, controller.RoleJoin:
			default:
				return &ExitError{Code: 3, Err: fmt.Errorf("token: unknown role %q", role)}
			}
			if subject == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("token: --subject is required")}
			}
			fmt.Fprintln(cmd.OutOrStdout(), controller.IssueToken(secret, role, subject))
			return nil
		},
	}
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret (or set "+secretEnv+")")
	cmd.Flags().StringVar(&role, "role", controller.RoleViewer, "viewer, operator, worker or join")
	cmd.Flags().StringVar(&subject, "subject", "", "who the token is for")
	return cmd
}

// isLoopback reports whether a listen address only accepts local clients.
func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
