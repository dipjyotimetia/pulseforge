package cli

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/controller"
	"github.com/dipjyotimetia/typhon/internal/engine/data"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/envvar"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"github.com/spf13/cobra"
)

// adminTokenEnv names the admin token for submit, runs and cancel.
const adminTokenEnv = "TYPHON_ADMIN_TOKEN"

// newControllerServe is `typhon controller serve`: a multi-run controller.
func newControllerServe() *cobra.Command {
	var listen, secret, evidenceDir, stateDir string
	var tlsCert, tlsKey, tlsClientCA string
	var liveSteps int
	var maxRuns, maxWorkers, maxUploads, maxUploadMiB, maxBundleMiB, maxBundleSeries, retain, maxPlanMiB int
	var memMiB, evMiB uint64
	var retainFor, leaseTTL, maxSkew, maxDur time.Duration
	var maxVU uint64
	var sharedUploads, metricsToken string
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Host many runs, for many teams, behind one controller",
		Long: `Serve a multi-run controller: one listener in front of many concurrent runs,
each with its own plan, run id, credentials, evidence directory and worker
fleet (ADR-030). One controller per run (typhon controller <scenario>) is
still the simplest model; serve is for a team or platform that runs many
tests and wants one place to admit, list and cancel them.

The admin token is an operator token signed with --secret (or ` + secretEnv + `):
  typhon token --role operator --subject admin
It admits runs (typhon controller submit, or the RunAdmin Connect/gRPC
service), lists them (typhon controller runs, GET /api/runs) and cancels
them (typhon controller cancel). It is good on no run's worker API.

Each admitted run gets a random secret of its own and three tokens scoped
to it: a join token for its workers (typhon worker --token), a viewer token
(Watch, /api/status, /runs/<run>/ dashboard) and an operator token (also
cancels the run). The controller routes every worker call by the run its
token names and checks the token against that run's secret, so a token of
one run can never register, upload or read on another. The run id is the
plan name (or a suffixed one when a run of that plan is already in
progress; workers take it from their join token), or the execution id for
a strict run. A plan's data sources must be among its submitted files: a
location that is absolute or leaves them is refused.

Each run is driven as controller --auto drives one: it waits for its
workers (or --min-workers of them), starts, waits for the hard end and the
uploads, and is finished with the same verdict a single-run controller
gives; serve adds no tolerance. Evidence goes to <evidence-dir>/<evidence
id>/ (strict: <evidence-dir>/<execution id>/) and stays there.

Admission is fail-closed: a run is refused (not queued) when --max-runs
are in progress, when it asks for more workers than --max-workers-per-run,
or when its reservation does not fit the budgets. Each run in progress
reserves memory for its upload buffers (--max-concurrent-uploads per run
times --max-upload-mib), 64 MiB for its merge and 256 KiB per worker, from
--memory-budget-mib; and, with --evidence-budget-mib, workers times
--max-upload-mib of evidence. A finished run releases both.

Finished runs stay listed for --retain-for, at most --retain-finished of
them; older ones are dropped from memory (their evidence stays on disk).

/metrics has the controller's own gauges (typhon_serve_*) and every listed
run's controller gauges with a run label, so the label's cardinality is
bounded by --max-runs plus --retain-finished. It names every team's runs,
so it needs the admin token or --metrics-token (or ` + metricsTokenEnv + `) as a
bearer token. /runs/<run>/metrics and /runs/<run>/api/status need that
run's viewer or operator token (or the admin token); an unknown run and a
bad token get the same 401.

SIGINT or SIGTERM cancels every run in progress (a started run stops its
load and is finished partially, invalid) and exits.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			secret = resolveSecret(secret)
			if secret == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller serve: --secret or %s is required", secretEnv)}
			}
			if metricsToken == "" {
				metricsToken = os.Getenv(metricsTokenEnv)
			}
			if maxUploads < 0 || maxUploadMiB < 1 || maxUploadMiB > 2047 || maxBundleMiB < 1 || maxBundleSeries < 1 {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller serve: --max-concurrent-uploads must be 0 or more, --max-upload-mib 1 to 2047, --max-bundle-mib and --max-bundle-series at least 1")}
			}
			if maxRuns < 1 || maxWorkers < 1 || retain < 1 || memMiB < 1 || maxPlanMiB < 1 {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller serve: --max-runs, --max-workers-per-run, --retain-finished, --memory-budget-mib and --max-plan-mib must be at least 1")}
			}
			if err := checkLeaseTTL(leaseTTL); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if err := controller.CheckSharedUploadDir(sharedUploads); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			var tlsCfg *tls.Config
			var err error
			if tlsCert != "" || tlsKey != "" || tlsClientCA != "" {
				tlsCfg, err = controller.ServerTLS(tlsCert, tlsKey, tlsClientCA)
				if err != nil {
					return &ExitError{Code: 3, Err: err}
				}
			}
			host, err := controller.NewHost(controller.HostOptions{
				Secret:               secret,
				MetricsToken:         metricsToken,
				Dir:                  evidenceDir,
				StateDir:             stateDir,
				MaxRuns:              maxRuns,
				MaxWorkersPerRun:     maxWorkers,
				MemoryBudgetBytes:    memMiB << 20,
				EvidenceBudgetBytes:  evMiB << 20,
				RetainFinished:       retain,
				RetainFor:            retainFor,
				MaxPlanBytes:         maxPlanMiB << 20,
				TLS:                  tlsCfg,
				EngineVersion:        engineVersion(),
				MaxUploadBytes:       maxUploadMiB << 20,
				MaxConcurrentUploads: maxUploads,
				MaxBundleBytes:       uint64(maxBundleMiB) << 20,
				MaxBundleSeries:      maxBundleSeries,
				LeaseTTL:             leaseTTL,
				MaxClockSkew:         maxSkew,
				SharedUploadDir:      sharedUploads,
				LiveSteps:            liveStepsOption(liveSteps),
				Limits:               controller.Limits{MaxVirtualUsers: maxVU, MaxDuration: maxDur},
				Compile:              compileHostedPlan,
				ParseGates:           parseGates,
				Logger:               logging.FromContext(cmd.Context()),
			})
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			lis, err := listenTCP("tcp", listen)
			if err != nil {
				_ = host.Shutdown(context.Background())
				return err
			}
			if tlsCfg == nil && !isLoopback(listen) {
				warnPlaintext(cmd.ErrOrStderr(), "the controller", listen)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "serving runs on %s (admin API, worker API, /api/runs, /metrics)\n", lis.Addr())
			ctx, stop := signalContext(cmd.Context())
			defer stop()
			errCh := make(chan error, 1)
			go func() { errCh <- host.Serve(lis) }()
			var serveErr error
			select {
			case <-ctx.Done():
			case serveErr = <-errCh:
			}
			fmt.Fprintln(cmd.ErrOrStderr(), "controller serve: stopping; cancelling runs in progress")
			sctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			if err := host.Shutdown(sctx); err != nil {
				fmt.Fprintf(cmd.ErrOrStderr(), "controller serve: shutdown: %v\n", err)
			}
			_ = lis.Close()
			if serveErr == nil {
				serveErr = <-errCh
			}
			if serveErr != nil && !serverClosed(serveErr) {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller serve: %w", serveErr)}
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&listen, "listen", "127.0.0.1:9090", "listen address for the admin API, every run's worker API, status and /metrics")
	f.StringVar(&secret, "secret", "", "admin secret, at least 32 bytes, that signs the admin token (or set "+secretEnv+"); each run gets its own random secret")
	f.StringVar(&evidenceDir, "evidence-dir", "evidence", "evidence root: each run writes <evidence-dir>/<evidence id>/ (strict: <execution id>/)")
	f.StringVar(&stateDir, "state-dir", "", "where submitted plans are kept while their run is listed (default <evidence-dir>/.typhon-serve)")
	f.IntVar(&maxRuns, "max-runs", controller.DefaultHostMaxRuns, "most runs in progress at once; more are refused")
	f.IntVar(&maxWorkers, "max-workers-per-run", controller.DefaultHostMaxWorkersPerRun, "most worker slots one run may ask for")
	f.Uint64Var(&memMiB, "memory-budget-mib", controller.DefaultHostMemoryBudget>>20, "memory the runs in progress reserve from, in MiB; a run that does not fit is refused")
	f.Uint64Var(&evMiB, "evidence-budget-mib", 0, "evidence the runs in progress may write, counted as workers times --max-upload-mib, in MiB (0 does not cap it)")
	f.IntVar(&retain, "retain-finished", controller.DefaultHostRetainFinished, "finished runs kept listed (evidence stays on disk regardless)")
	f.DurationVar(&retainFor, "retain-for", controller.DefaultHostRetainFor, "how long a finished run stays listed")
	f.IntVar(&maxPlanMiB, "max-plan-mib", controller.DefaultHostMaxPlanBytes>>20, "largest submitted plan (scenarios and data files), in MiB")
	f.StringVar(&tlsCert, "tls-cert", "", "serve TLS with this PEM certificate")
	f.StringVar(&tlsKey, "tls-key", "", "PEM private key for --tls-cert")
	f.StringVar(&tlsClientCA, "tls-client-ca", "", "require client certificates signed by this PEM CA (mutual TLS)")
	f.IntVar(&maxUploads, "max-concurrent-uploads", controller.DefaultHostUploadsPerRun, "evidence uploads one run reads at once; the rest queue")
	f.IntVar(&maxUploadMiB, "max-upload-mib", controller.DefaultMaxUploadBytes>>20, "largest worker evidence upload accepted, in MiB")
	f.IntVar(&maxBundleMiB, "max-bundle-mib", controller.DefaultMaxBundleBytes>>20, "largest decompressed size of one worker bundle, in MiB")
	f.IntVar(&maxBundleSeries, "max-bundle-series", controller.DefaultMaxBundleSeries, "most run-total histogram series one worker bundle may carry")
	f.DurationVar(&leaseTTL, "lease-ttl", 0, "worker lease TTL for every run (0 sizes it by the run's worker count)")
	f.DurationVar(&maxSkew, "max-clock-skew", 0, "mark a run invalid when a worker's clock offset is uncertain by more than this (0 only records it)")
	f.Uint64Var(&maxVU, "max-vu", 0, "cap on one run's summed in-flight ceilings (0 is unset)")
	f.DurationVar(&maxDur, "max-duration", 0, "cap on one run's hard-end duration (0 is unset)")
	f.IntVar(&liveSteps, "live-steps", controller.DefaultLiveSteps, liveStepsHelp)
	f.StringVar(&metricsToken, "metrics-token", "", "bearer token that may scrape /metrics besides the admin token (or set "+metricsTokenEnv+")")
	f.StringVar(&sharedUploads, "shared-upload-dir", "", "absolute path of a volume the workers mount at the same path (as controller --shared-upload-dir)")
	return cmd
}

// metricsTokenEnv holds controller serve's --metrics-token.
const metricsTokenEnv = "TYPHON_METRICS_TOKEN"

// compileHostedPlan compiles a submitted plan for serve, and for a strict
// run digests its data as the workers will read it (next to the first
// scenario). The plan's data files must be among its own files under dir:
// a location that is absolute or leaves dir is refused, and data is read
// only through an os.Root on dir, so a submitted plan cannot make the
// controller read its host's files.
func compileHostedPlan(dir string, scenarios []string, strict bool) (*planv0.Plan, []byte, error) {
	plan, _, err := compiler.Compile(scenarios, compiler.Options{DataRoot: dir})
	if err != nil {
		return nil, nil, err
	}
	if err := warnProfileCuts(io.Discard, plan, false); err != nil {
		return nil, nil, err
	}
	if !strict {
		return plan, nil, nil
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	base, err := filepath.Rel(dir, filepath.Dir(scenarios[0]))
	if err != nil {
		return nil, nil, err
	}
	sum, err := data.DigestIn(plan, root, base)
	if err != nil {
		return nil, nil, err
	}
	return plan, sum, nil
}

// adminClientFlags are the connection flags of submit, runs and cancel.
type adminClientFlags struct {
	addr, token                  string
	tlsCA, tlsCert, tlsKey, name string
	tlsOn                        bool
}

func (f *adminClientFlags) register(cmd *cobra.Command) {
	cmd.Flags().StringVar(&f.addr, "controller", "127.0.0.1:9090", "address of the multi-run controller (host:port or URL)")
	cmd.Flags().StringVar(&f.token, "token", "", "admin token, or for runs/cancel of one run its operator token (or set "+adminTokenEnv+")")
	cmd.Flags().BoolVar(&f.tlsOn, "tls", false, "dial over TLS")
	cmd.Flags().StringVar(&f.tlsCA, "tls-ca", "", "PEM CA that signs the controller's certificate")
	cmd.Flags().StringVar(&f.tlsCert, "tls-cert", "", "client certificate for mutual TLS")
	cmd.Flags().StringVar(&f.tlsKey, "tls-key", "", "client key for --tls-cert")
	cmd.Flags().StringVar(&f.name, "tls-server-name", "", "expected controller certificate name")
}

func (f *adminClientFlags) client(ctx context.Context) (context.Context, interface {
	CreateRun(context.Context, *workerv0.CreateRunRequest) (*workerv0.CreateRunResponse, error)
	ListRuns(context.Context, *workerv0.ListRunsRequest) (*workerv0.ListRunsResponse, error)
	GetRun(context.Context, *workerv0.GetRunRequest) (*workerv0.RunSummary, error)
	CancelRun(context.Context, *workerv0.CancelRunRequest) (*workerv0.RunSummary, error)
}, func(), error) {
	tok := f.token
	if tok == "" {
		tok = envvar.Get(adminTokenEnv)
	}
	if tok == "" {
		return nil, nil, nil, fmt.Errorf("--token or %s is required", adminTokenEnv)
	}
	var tlsCfg *tls.Config
	if f.tlsOn || f.tlsCA != "" || f.tlsCert != "" {
		c, err := controller.ClientTLS(f.tlsCA, f.tlsCert, f.tlsKey, f.name)
		if err != nil {
			return nil, nil, nil, err
		}
		tlsCfg = c
	}
	c, closeIdle, err := controller.NewRunAdminClient(f.addr, tlsCfg)
	if err != nil {
		return nil, nil, nil, err
	}
	return controller.WithBearer(ctx, tok), c, closeIdle, nil
}

// newControllerSubmit is `typhon controller submit`.
func newControllerSubmit() *cobra.Command {
	var cf adminClientFlags
	var workers, minWorkers int
	var executionID, team string
	var maxLost float64
	var maxArrivals uint64
	var allowHigh, allowPause, wait bool
	var registerTimeout, finishGrace time.Duration
	var gates []string
	cmd := &cobra.Command{
		Use:   "submit <scenario.yaml> [file...]",
		Short: "Submit a run to a multi-run controller (typhon controller serve)",
		Long: `Submit a run to a multi-run controller and print its run id and tokens.

Every argument is uploaded: the scenario files (.yaml, .yml) and the files
they read (data files), at their paths relative to the first scenario's
directory, which they must stay inside. The controller compiles the plan,
admits the run (or refuses it: exit 3) and prints:

  run_id        the run id the workers register for
  evidence_id   the run's directory under the controller's evidence root
  join_token    for the run's workers: typhon worker --token <join_token>
  viewer_token  for Watch, /api/status and /runs/<run_id>/
  operator_token  also cancels the run (typhon controller cancel)

The tokens are good for this run only. Start --workers workers with the
same scenario files and the join token. --wait then waits for the verdict
and exits with its code (0 pass, 1 objectives failed, 2 invalid, 3 no
verdict).`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if workers < 1 || minWorkers < 0 || minWorkers > workers {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: --workers must be at least 1 and --min-workers between 0 and --workers")}
			}
			if err := checkMaxLostShare(maxLost); err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: %w", err)}
			}
			if maxArrivals > run.SafetyCap && !allowHigh {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: --max-arrivals %d exceeds %d; pass --allow-high-load", maxArrivals, run.SafetyCap)}
			}
			files, scenarios, err := planFiles(args)
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: %w", err)}
			}
			executionID, err = resolveExecution(executionID)
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: %w", err)}
			}
			ctx, client, closeIdle, err := cf.client(cmd.Context())
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: %w", err)}
			}
			defer closeIdle()
			res, err := client.CreateRun(ctx, &workerv0.CreateRunRequest{
				Files:               files,
				Scenarios:           scenarios,
				Workers:             uint32(workers),
				MinWorkers:          uint32(minWorkers),
				ExecutionId:         executionID,
				MaxLostShare:        maxLost,
				MaxArrivals:         maxArrivals,
				RegisterTimeoutNano: int64(registerTimeout),
				FinishGraceNano:     int64(finishGrace),
				AllowPause:          allowPause,
				Gates:               gates,
				Team:                team,
			})
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: %w", err)}
			}
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "run_id %s\nevidence_id %s\njoin_token %s\nviewer_token %s\noperator_token %s\n",
				res.GetRunId(), res.GetEvidenceId(), res.GetJoinToken(), res.GetViewerToken(), res.GetOperatorToken())
			if !wait {
				return nil
			}
			octx := controller.WithBearer(cmd.Context(), res.GetOperatorToken())
			return waitForRun(octx, cmd, client, res.GetRunId())
		},
	}
	cf.register(cmd)
	f := cmd.Flags()
	f.IntVar(&workers, "workers", 1, "worker slots the plan is sharded over")
	f.IntVar(&minWorkers, "min-workers", 0, "start with at least this many workers when the register timeout passes (0: wait for every worker); not with --execution-id")
	f.StringVar(&executionID, "execution-id", "", "strict profile: run as this execution (or set "+executionEnv+")")
	f.StringVar(&team, "team", "", "label for the team that owns the run, shown in listings")
	f.Float64Var(&maxLost, "max-lost-share", 0, maxLostShareHelp)
	f.Uint64Var(&maxArrivals, "max-arrivals", 0, "cap arrivals per scenario for the whole fleet (0 schedules what the profile needs)")
	f.BoolVar(&allowHigh, "allow-high-load", false, "allow --max-arrivals above 100,000,000")
	f.BoolVar(&allowPause, "allow-pause", false, "let a run that was paused pass")
	f.StringSliceVar(&gates, "gate", nil, "override one validity gate of the run's verdict, as controller --gate")
	f.DurationVar(&registerTimeout, "register-timeout", 5*time.Minute, "how long the run waits for its workers")
	f.DurationVar(&finishGrace, "finish-grace", 0, "how long after the hard end the run waits for uploads (0: 2m plus 250ms per worker)")
	f.BoolVar(&wait, "wait", false, "wait for the verdict and exit with its code")
	return cmd
}

// planFiles reads args as a plan's files, relative to the first one's
// directory, and names the scenarios among them.
func planFiles(args []string) ([]*workerv0.PlanFile, []string, error) {
	base, err := filepath.Abs(filepath.Dir(args[0]))
	if err != nil {
		return nil, nil, err
	}
	var files []*workerv0.PlanFile
	var scenarios []string
	for _, a := range args {
		abs, err := filepath.Abs(a)
		if err != nil {
			return nil, nil, err
		}
		rel, err := filepath.Rel(base, abs)
		if err != nil || !filepath.IsLocal(rel) {
			return nil, nil, fmt.Errorf("%s is outside %s, the first scenario's directory", a, base)
		}
		b, err := os.ReadFile(abs)
		if err != nil {
			return nil, nil, err
		}
		p := filepath.ToSlash(rel)
		files = append(files, &workerv0.PlanFile{Path: p, Content: b})
		if ext := filepath.Ext(p); ext == ".yaml" || ext == ".yml" {
			scenarios = append(scenarios, p)
		}
	}
	if len(scenarios) == 0 {
		return nil, nil, errors.New("no scenario (.yaml or .yml) among the files")
	}
	return files, scenarios, nil
}

// waitForRun polls a run until it has finished and returns its verdict
// code as the exit code.
func waitForRun(ctx context.Context, cmd *cobra.Command, client interface {
	GetRun(context.Context, *workerv0.GetRunRequest) (*workerv0.RunSummary, error)
}, runID string) error {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		s, err := client.GetRun(ctx, &workerv0.GetRunRequest{RunId: runID})
		if err != nil {
			return &ExitError{Code: 3, Err: fmt.Errorf("controller submit: %w", err)}
		}
		if s.GetFinishedUnixNano() != 0 {
			printHostedRun(cmd.OutOrStdout(), s)
			if !s.GetVerdictReady() {
				return &ExitError{Code: 3, Err: fmt.Errorf("run %s ended in phase %s without a verdict: %s", runID, s.GetPhase(), s.GetError())}
			}
			if s.GetExitCode() != 0 {
				return &ExitError{Code: int(s.GetExitCode())}
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return &ExitError{Code: 3, Err: ctx.Err()}
		case <-t.C:
		}
	}
}

func printHostedRun(w io.Writer, s *workerv0.RunSummary) {
	verdict := "-"
	if s.GetVerdictReady() {
		verdict = fmt.Sprintf("exit=%d", s.GetExitCode())
	}
	team := s.GetTeam()
	if team == "" {
		team = "-"
	}
	line := fmt.Sprintf("%s\t%s\t%s\tworkers=%d registered=%d uploaded=%d\tverdict %s\t%s", s.GetRunId(), team, s.GetPhase(), s.GetWorkers(), s.GetRegistered(), s.GetUploaded(), verdict, s.GetEvidenceId())
	if e := s.GetError(); e != "" {
		line += "\t" + e
	}
	fmt.Fprintln(w, line)
}

// newControllerRuns is `typhon controller runs`.
func newControllerRuns() *cobra.Command {
	var cf adminClientFlags
	cmd := &cobra.Command{
		Use:   "runs [run-id]",
		Short: "List the runs of a multi-run controller, or show one",
		Long: `List the runs a multi-run controller (typhon controller serve) holds, in
progress first and newest first, one per line: run id, team, phase, worker
counts, verdict and evidence id. With a run id, show that run only (the
run's own viewer or operator token is then enough).`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, client, closeIdle, err := cf.client(cmd.Context())
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller runs: %w", err)}
			}
			defer closeIdle()
			if len(args) == 1 {
				s, err := client.GetRun(ctx, &workerv0.GetRunRequest{RunId: args[0]})
				if err != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("controller runs: %w", err)}
				}
				printHostedRun(cmd.OutOrStdout(), s)
				return nil
			}
			res, err := client.ListRuns(ctx, &workerv0.ListRunsRequest{})
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller runs: %w", err)}
			}
			for _, s := range res.GetRuns() {
				printHostedRun(cmd.OutOrStdout(), s)
			}
			return nil
		},
	}
	cf.register(cmd)
	return cmd
}

// newControllerCancel is `typhon controller cancel`.
func newControllerCancel() *cobra.Command {
	var cf adminClientFlags
	cmd := &cobra.Command{
		Use:   "cancel <run-id>",
		Short: "Cancel a run on a multi-run controller",
		Long: `Cancel a run on a multi-run controller (admin token or the run's operator
token). A run that has not started is aborted. A started run stops its
load, merges what its workers upload within 30 seconds and is finished
partially, so its verdict is invalid.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, client, closeIdle, err := cf.client(cmd.Context())
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller cancel: %w", err)}
			}
			defer closeIdle()
			s, err := client.CancelRun(ctx, &workerv0.CancelRunRequest{RunId: args[0]})
			if err != nil {
				if connect.CodeOf(err) == connect.CodeNotFound {
					return &ExitError{Code: 3, Err: fmt.Errorf("controller cancel: no run %q", args[0])}
				}
				return &ExitError{Code: 3, Err: fmt.Errorf("controller cancel: %w", err)}
			}
			fmt.Fprintf(cmd.OutOrStdout(), "cancel requested: %s\n", strings.TrimSpace(s.GetRunId()))
			return nil
		},
	}
	cf.register(cmd)
	return cmd
}
