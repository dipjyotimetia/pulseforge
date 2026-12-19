package cli

import (
	"bufio"
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/dipjyotimetia/typhon/internal/envvar"

	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/controller"
	"github.com/dipjyotimetia/typhon/internal/engine/correlator"
	"github.com/dipjyotimetia/typhon/internal/engine/data"
	"github.com/dipjyotimetia/typhon/internal/engine/report"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/execid"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"github.com/dipjyotimetia/typhon/internal/mcp"
	"github.com/dipjyotimetia/typhon/internal/provisioner"
	"github.com/spf13/cobra"
)

// secretEnv names the environment variable that may carry the auth secret, so
// it need not appear in process arguments or pod specs.
const secretEnv = "TYPHON_SECRET"

// joinNonceEnv carries the per-run join nonce for the controller.
const joinNonceEnv = "TYPHON_JOIN_NONCE"

// executionEnv carries a strict execution id to the controller and workers.
const executionEnv = "TYPHON_EXECUTION_ID"

// resolveExecution returns the --execution-id flag or its environment
// variable, checked; empty means the legacy (non-strict) profile.
func resolveExecution(flag string) (string, error) {
	id := cmp.Or(flag, envvar.Get(executionEnv))
	if id == "" {
		return "", nil
	}
	if err := execid.Check(id); err != nil {
		return "", err
	}
	return id, nil
}

// validNonce allows 16-128 characters of [A-Za-z0-9._-].
func validNonce(s string) bool {
	if len(s) < 16 || len(s) > 128 {
		return false
	}
	for _, r := range s {
		ok := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-'
		if !ok {
			return false
		}
	}
	return true
}

// listenTCP opens the controller's listener. Tests replace it to make the
// server fail.
var listenTCP = net.Listen

// tokenEnv carries a pre-issued worker token, so a worker can authenticate
// without holding the secret that mints operator tokens.
const tokenEnv = "TYPHON_TOKEN"

// engineVersion names this build for the controller's fleet check, so
// workers from different releases cannot share one run, and for the
// merged evidence.
func engineVersion() string {
	if Commit != "" {
		return version() + "+" + Commit
	}
	return version()
}

func resolveSecret(flag string) string {
	if flag != "" {
		return flag
	}
	return envvar.Get(secretEnv)
}

func newController() *cobra.Command {
	var listen, secret, evidenceDir string
	var workers, maxWorkers int
	var tlsCert, tlsKey, tlsClientCA string
	var maxVU, maxArrivals uint64
	var maxSkew time.Duration
	var allowHigh bool
	var maxDur, registerTimeout, finishGrace, apdexT time.Duration
	var linger time.Duration
	var auto bool
	var leaseTTL time.Duration
	var joinNonce, htmlPath, outDir string
	var executionID, image string
	var gates []string
	var allowPause, force bool
	var maxUploads, maxUploadMiB, maxBundleMiB, maxBundleSeries int
	var maxLost float64
	var minWorkers, liveSteps int
	var resume bool
	var sharedUploads string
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
finished partially and judged invalid.

SIGINT or SIGTERM stops the load, merges the evidence the workers upload
within the grace (at most 30s) and exits 2: an interrupted run is invalid.
A second signal quits at once. Interactive input that ends (EOF) while the
run could still send load aborts it.

Each run keeps its evidence under <evidence-dir>/<plan>-<UTC time>-<suffix>/
(workers/ and merged/): a second run of the same plan never overwrites the
first, and the merged run.json carries that id as run_id and the plan name as
run_name. The run id workers and join tokens use is still the plan name.

--out copies the merged evidence to a directory that, as in ` + "`run`" + `, must be
empty or new unless --force replaces an earlier run's evidence there; it is
checked before the run starts.

By default a worker lost after the start (its slot failed over to a
replacement, or never uploaded) makes the fleet invalid. --max-lost-share F
(0 < F < 1) tolerates it: the verdict then computes the share of the plan's
load the lost slots owned over the windows that have no evidence
(lost_load_share, the worst scenario's) and is invalid only when it exceeds
F. The share is stated in the verdict and in fleet.json; nothing measured is
scaled up to stand for the lost load. A strict run with a tolerance keeps
the rest of the fleet running when a worker is lost.

--min-workers N starts a quorum: with --auto, when --register-timeout
passes and at least N of the --workers slots are registered, the run starts
with those workers. The controller re-shards the whole plan over them (each
worker gets its new binding with the start), so the target still sees the
plan's load from fewer generators; the verdict records workers_started and
fleet.json planned_workers and started_workers. Workers of a build that
cannot take a binding at start are refused while a quorum start is possible.
Not available with --execution-id.

Workers upload their evidence in 4 MiB chunks, each with its SHA-256 and
the bundle's on the last (workers of older builds send one message). With
--shared-upload-dir, workers that mount the same volume at the same path
(worker --shared-upload-dir) write their bundle there and send only its
file:// reference and SHA-256; the controller reads it only from inside
that directory. Either way a bundle is held to --max-upload-mib.

A pause skips arrivals, so a paused run is invalid (paused_arrival_rate)
unless --allow-pause is set.

Join tokens (typhon token --role join) carry an expiry and a nonce;
--join-nonce (or TYPHON_JOIN_NONCE) makes the controller accept only
join tokens minted with that nonce, so a token for an earlier run of the
same name cannot join this one.

--execution-id (or TYPHON_EXECUTION_ID) selects the strict profile: the
execution id, not the scenario name, is the run id, and the controller claims
<evidence-dir>/<execution id> once and for all. It refuses an execution that
was already admitted there, writes a start intent before any worker may
start, commits each worker slot's first bundle with a receipt, and publishes
final.json last. ` + "`typhon collect`" + ` reads the result back from that
directory even after this process is gone. Workers must run this build and
the same data files. See docs/strict-execution.md.

Controller state lives in memory. Without --resume a controller that
restarts loses the run (workers' leases lapse and they stop). In the strict
profile, --resume makes the execution survive a restart: started again with
the same --execution-id, --evidence-dir, plan and data, the controller
rehydrates the run from the execution's journal (roster, fencing tokens,
start, uploads already committed) and finishes it. Workers are told they
may keep their load until the hard end through a controller outage and keep
retrying their upload for 10 minutes after it; each outage is journaled
(resume-NNN.json) and recorded in the verdict (controller_outage_seconds).
A slot whose evidence never arrives is judged as missing as usual. Without
--resume the execution is never run again: collect it.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			secret = resolveSecret(secret)
			if secret == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --secret or %s is required", secretEnv)}
			}
			if err := controller.CheckSecret(secret); err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: %w", err)}
			}
			if workers < 1 {
				// Without an expected count every worker would run the whole
				// plan as shard 0 of 1.
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --workers must be at least 1 (got %d); it sets how the plan is sharded", workers)}
			}
			if !cmd.Flags().Changed("finish-grace") {
				finishGrace = controller.DefaultFinishGrace(finishGrace, workers)
			}
			if maxUploads < 0 || maxUploadMiB < 1 || maxUploadMiB > 2047 || maxBundleMiB < 1 || maxBundleSeries < 1 {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --max-concurrent-uploads must be 0 or more, --max-upload-mib 1 to 2047, --max-bundle-mib and --max-bundle-series at least 1")}
			}
			if err := checkLeaseTTL(leaseTTL); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if outDir != "" {
				if err := checkFleetOutDir(outDir, force); err != nil {
					return err
				}
			}
			if joinNonce == "" {
				joinNonce = envvar.Get(joinNonceEnv)
			}
			if joinNonce != "" && !validNonce(joinNonce) {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --join-nonce must be 16-128 characters of [A-Za-z0-9._-]")}
			}
			parsedGates, err := parseGates(gates)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if err := checkMaxLostShare(maxLost); err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: %w", err)}
			}
			if minWorkers < 0 || minWorkers > workers {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --min-workers must be between 0 and --workers (%d)", workers)}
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
			warnHooks(cmd.ErrOrStderr(), plan, "typhon controller")
			if err := warnProfileCuts(cmd.ErrOrStderr(), plan, false); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			executionID, err = resolveExecution(executionID)
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: %w", err)}
			}
			if err := controller.CheckSharedUploadDir(sharedUploads); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if resume && executionID == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: --resume needs the strict profile (--execution-id): a legacy run keeps no journal of its roster and fencing tokens and may hand a slot to a replacement, so a restarted controller could not tell which worker owns which share of the load (see docs/adr/ADR-026.md)")}
			}
			runID := controller.PlanRunID(plan)
			var dataDigest []byte
			if executionID != "" {
				if evidenceDir == "" {
					return &ExitError{Code: 3, Err: fmt.Errorf("controller: --execution-id needs --evidence-dir")}
				}
				runID = executionID
				// The submitted data, read as the workers read it (next to
				// the first scenario): workers must match it, not only
				// each other.
				dataDigest, err = data.Digest(plan, filepath.Dir(args[0]))
				if err != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("controller: %w", err)}
				}
			}
			logIDs(cmd, runID, "")
			var tlsCfg *tls.Config
			if tlsCert != "" || tlsKey != "" || tlsClientCA != "" {
				tlsCfg, err = controller.ServerTLS(tlsCert, tlsKey, tlsClientCA)
				if err != nil {
					return &ExitError{Code: 3, Err: err}
				}
			}
			lis, err := listenTCP("tcp", listen)
			if err != nil {
				return err
			}
			if tlsCfg == nil && !isLoopback(listen) {
				warnPlaintext(cmd.ErrOrStderr(), "the controller", listen)
			}
			mgr := controller.New(controller.Options{
				EngineVersion:        engineVersion(),
				TLS:                  tlsCfg,
				Dir:                  evidenceDir,
				Secret:               secret,
				ExpectedWorkers:      workers,
				MaxArrivals:          maxArrivals,
				MaxClockSkew:         maxSkew,
				LeaseTTL:             leaseTTL,
				JoinNonce:            joinNonce,
				ExecutionID:          executionID,
				Image:                image,
				DataDigest:           dataDigest,
				AllowPausedLoad:      allowPause,
				Gates:                parsedGates,
				MaxLostShare:         maxLost,
				MinWorkers:           minWorkers,
				LiveSteps:            liveStepsOption(liveSteps),
				Resume:               resume,
				SharedUploadDir:      sharedUploads,
				Logger:               logging.FromContext(cmd.Context()),
				MaxConcurrentUploads: maxUploads,
				MaxUploadBytes:       maxUploadMiB << 20,
				MaxBundleBytes:       uint64(maxBundleMiB) << 20,
				MaxBundleSeries:      maxBundleSeries,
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
			fmt.Fprintf(cmd.OutOrStdout(), "listening %s run %s (dashboard and /metrics on the same address)\n", lis.Addr(), runID)
			// The server and the lifecycle share one cancel scope: a server
			// that fails ends the run at once, instead of leaving it waiting
			// for workers that can no longer reach it.
			ctx, serveFailed := context.WithCancelCause(cmd.Context())
			defer serveFailed(nil)
			errCh := make(chan error, 1)
			go func() {
				err := mgr.Serve(lis)
				if err != nil && !serverClosed(err) {
					serveFailed(&ExitError{Code: 3, Err: fmt.Errorf("controller: serve: %w", err)})
				}
				errCh <- err
			}()
			tickCtx, tickStop := context.WithCancel(ctx)
			var ticker sync.WaitGroup
			ticker.Go(func() { tickManager(tickCtx, mgr, managerTickEvery) })
			defer func() {
				tickStop()
				ticker.Wait()
			}()
			var runErr error
			var endPhase controller.Phase
			if auto {
				runErr = runAuto(ctx, cmd.Context(), cmd, mgr, op, runID, registerTimeout, finishGrace, nil, minWorkers)
			} else {
				endPhase = runInteractive(ctx, cmd.Context(), cmd, mgr, op, runID, finishGrace)
			}
			// The server keeps serving while lingering, so probes, the
			// dashboard and /metrics stay up.
			lingerAfterVerdict(ctx, cmd.ErrOrStderr(), linger)
			// Shutdown lets every worker read what is still queued for it
			// (StopWorker) and lets requests under way finish.
			shutdownServer(cmd.ErrOrStderr(), mgr)
			_ = lis.Close()
			err = <-errCh
			if err != nil && !serverClosed(err) {
				return &ExitError{Code: 3, Err: fmt.Errorf("controller: serve: %w", err)}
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
				if ph == controller.PhaseValidated || ph == controller.PhaseCreated ||
					endPhase == controller.PhaseValidated || endPhase == controller.PhaseCreated {
					return nil
				}
				return &ExitError{Code: 2, Err: fmt.Errorf("controller: run ended in phase %s without a verdict", ph)}
			}
			if sum, ok := fleetSummary(mgr, runID); ok {
				if err := fleetOutputs(cmd.ErrOrStderr(), mgr, plan, sum, outDir, force, htmlPath, "", apdexT); err != nil {
					fmt.Fprintf(cmd.ErrOrStderr(), "controller: %v\n", err)
					// As local: a missing --html or --out fails a passing
					// run; a worse verdict keeps its own exit code.
					if rep.ExitCode == 0 {
						return &ExitError{Code: 3, Err: err}
					}
				}
			}
			if rep.ExitCode != 0 {
				return &ExitError{Code: rep.ExitCode}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&listen, "listen", "127.0.0.1:9090", "worker gRPC listen address")
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret used to check bearer tokens (or set "+secretEnv+")")
	cmd.Flags().StringVar(&evidenceDir, "evidence-dir", "evidence", "directory for worker uploads and merged evidence; each run gets its own <plan>-<UTC time>-<suffix> directory under it")
	cmd.Flags().IntVar(&workers, "workers", 1, "expected worker count for shard assignment (at least 1)")
	cmd.Flags().IntVar(&maxWorkers, "max-workers", 0, "cap on active workers (0 is unset)")
	cmd.Flags().Uint64Var(&maxVU, "max-vu", 0, "cap on summed in-flight ceilings")
	cmd.Flags().DurationVar(&maxDur, "max-duration", 0, "cap on hard-end duration")
	cmd.Flags().Uint64Var(&maxArrivals, "max-arrivals", 0, "cap arrivals per scenario for the whole fleet (0 schedules what the profile needs)")
	cmd.Flags().BoolVar(&allowHigh, "allow-high-load", false, "allow --max-arrivals above 100,000,000")
	cmd.Flags().DurationVar(&leaseTTL, "lease-ttl", 0, "how long a worker's lease outlives its last heartbeat before its slot fails over (0 is 3 heartbeats, at least 5s, plus 1s per 100 workers past 100, at most 15s)")
	cmd.Flags().StringVar(&joinNonce, "join-nonce", "", "accept only join tokens minted with this nonce (or set "+joinNonceEnv+")")
	cmd.Flags().BoolVar(&allowPause, "allow-pause", false, "let a run that was paused pass (by default skipped paused arrivals make it invalid)")
	cmd.Flags().StringSliceVar(&gates, "gate", nil, "override one validity gate of the fleet verdict: signal=lte:LIMIT, or signal=off; --gate ci loosens the timing gates for shared CI runners. no_load_offered and the fleet records (workers, failovers) are not gates")
	cmd.Flags().StringVar(&htmlPath, "html", "", "write an HTML report of the merged evidence")
	cmd.Flags().DurationVar(&apdexT, "apdex-t", report.DefaultApdexT, "APDEX satisfied threshold T for the --html report")
	cmd.Flags().StringVar(&outDir, "out", "", "also copy the merged evidence to this directory (must be empty or new, unless --force)")
	cmd.Flags().BoolVar(&force, "force", false, "replace an earlier run's evidence in --out")
	cmd.Flags().DurationVar(&maxSkew, "max-clock-skew", 0, "mark the fleet verdict invalid when a worker's clock offset is uncertain by more than this (0 only records it in fleet.json)")
	cmd.Flags().StringVar(&tlsCert, "tls-cert", "", "serve TLS with this PEM certificate")
	cmd.Flags().StringVar(&tlsKey, "tls-key", "", "PEM private key for --tls-cert")
	cmd.Flags().StringVar(&tlsClientCA, "tls-client-ca", "", "require worker certificates signed by this PEM CA (mutual TLS)")
	cmd.Flags().BoolVar(&auto, "auto", false, "run the lifecycle unattended and exit with the verdict code")
	cmd.Flags().DurationVar(&registerTimeout, "register-timeout", 5*time.Minute, "--auto: how long to wait for registration and strict worker preparation")
	cmd.Flags().DurationVar(&finishGrace, "finish-grace", 2*time.Minute, "--auto: how long after the hard end to wait for uploads (unset: 2m plus 250ms per worker)")
	cmd.Flags().IntVar(&maxUploads, "max-concurrent-uploads", 0, "evidence uploads read and stored at once; the rest queue and keep their place (0 is one per CPU, 4 to 16)")
	cmd.Flags().IntVar(&maxUploadMiB, "max-upload-mib", controller.DefaultMaxUploadBytes>>20, "largest worker evidence upload accepted, in MiB (workers are told the limit)")
	cmd.Flags().IntVar(&maxBundleMiB, "max-bundle-mib", controller.DefaultMaxBundleBytes>>20, "largest decompressed size of one worker bundle, in MiB")
	cmd.Flags().IntVar(&maxBundleSeries, "max-bundle-series", controller.DefaultMaxBundleSeries, "most run-total histogram series one worker bundle may carry")
	cmd.Flags().DurationVar(&linger, "linger", 0, "stay up this long after the verdict (evidence can be copied; SIGTERM ends it early)")
	cmd.Flags().StringVar(&executionID, "execution-id", "", "strict profile: run as this execution (or set "+executionEnv+"); see docs/strict-execution.md")
	cmd.Flags().StringVar(&image, "image", "", "strict profile: the container image, recorded in the admission record")
	cmd.Flags().Float64Var(&maxLost, "max-lost-share", 0, maxLostShareHelp)
	cmd.Flags().StringVar(&sharedUploads, "shared-upload-dir", "", "absolute path of a directory on a volume the workers mount at the same path: workers started with the same --shared-upload-dir write their bundles there and upload a file:// reference (checked for containment and SHA-256) instead of the bytes")
	cmd.Flags().BoolVar(&resume, "resume", false, "strict profile: resume this execution after a controller restart from its journal under --evidence-dir, and let workers keep their load through a controller outage (see above)")
	cmd.Flags().IntVar(&minWorkers, "min-workers", 0, "--auto: when --register-timeout passes with at least this many of --workers registered, start with them and re-shard the plan over them (0: wait for every worker); not with --execution-id")
	cmd.Flags().IntVar(&liveSteps, "live-steps", controller.DefaultLiveSteps, liveStepsHelp)
	// A multi-run controller and its client commands (ADR-030).
	cmd.AddCommand(withLogging(newControllerServe(), "controller"), newControllerSubmit(), newControllerRuns(), newControllerCancel())
	return cmd
}

// liveStepsHelp is the --live-steps help on controller, local and serve.
const liveStepsHelp = "live per-step fleet p50/p95/p99 (dashboard, /api/status, /metrics) for this many steps, those with the most operations since the start (0 turns it off; at most 100)"

// liveStepsOption maps the --live-steps flag (0 is off) onto
// controller.Options.LiveSteps (0 is the default, negative is off).
func liveStepsOption(n int) int {
	if n <= 0 {
		return -1
	}
	return n
}

// maxLostShareHelp is the --max-lost-share help on controller and local.
const maxLostShareHelp = "tolerate lost workers: the fleet is invalid only when the share of the plan's load lost workers owned over windows with no evidence exceeds this fraction (0, the default, makes any lost worker invalid)"

// checkMaxLostShare accepts 0 (no tolerance) up to, not including, 1.
func checkMaxLostShare(f float64) error {
	if !(f >= 0 && f < 1) {
		return fmt.Errorf("--max-lost-share must be at least 0 and under 1 (got %g)", f)
	}
	return nil
}

// shutdownGrace bounds how long the controller waits, as it exits, for
// workers to read their last frames and for requests under way to end.
const shutdownGrace = 10 * time.Second

// shutdownServer stops mgr's server gracefully, within shutdownGrace.
func shutdownServer(errOut io.Writer, mgr *controller.Manager) {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	if err := mgr.Shutdown(ctx); err != nil {
		fmt.Fprintf(errOut, "controller: shutdown: %v\n", err)
	}
}

// abandonRun ends a run nobody can drive any more: one that could still
// send load is aborted, one waiting to finish is failed, so no worker is
// left running unattended.
func abandonRun(errOut io.Writer, mgr *controller.Manager, op controller.Identity, runID string, ph controller.Phase, why string) {
	switch ph {
	case controller.PhaseValidated, controller.PhaseRunning, controller.PhasePaused:
		fmt.Fprintf(errOut, "controller: %s in phase %s; aborting the run\n", why, ph)
		if err := mgr.Abort(op, runID); err != nil {
			fmt.Fprintln(errOut, err.Error())
		}
	case controller.PhaseFinalizing:
		fmt.Fprintf(errOut, "controller: %s before finish; failing the run\n", why)
		_ = mgr.Fail(op, runID)
	}
}

// runInteractive reads operator commands from stdin until EOF, a signal
// (sig ends) or the end of ctx (the server failed). It returns the phase
// the run was in when input ended, before anything was done about it.
// Input that ends (EOF), or a server that fails, while workers could still
// be sending load aborts the run, so no worker is left running unattended;
// a signal interrupts it the way --auto does (stop load, collect evidence,
// finish partially, invalid).
func runInteractive(ctx, sig context.Context, cmd *cobra.Command, mgr *controller.Manager, op controller.Identity, runID string, grace time.Duration) controller.Phase {
	lines := make(chan string)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(cmd.InOrStdin())
		for sc.Scan() {
			select {
			case lines <- sc.Text():
			case <-ctx.Done():
				return
			}
		}
	}()
	errOut := cmd.ErrOrStderr()
	for {
		var line string
		var ok bool
		select {
		case <-ctx.Done():
			ph, _ := mgr.Phase(runID, op)
			if sig != nil && sig.Err() == nil {
				// The server failed: no worker can upload what an
				// interrupt would wait for.
				abandonRun(errOut, mgr, op, runID, ph, "the server failed")
				return ph
			}
			interruptRun(cmd, mgr, op, runID, grace, nil)
			return ph
		case line, ok = <-lines:
		}
		if !ok {
			ph, _ := mgr.Phase(runID, op)
			abandonRun(errOut, mgr, op, runID, ph, "input ended")
			return ph
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		var call error
		switch fields[0] {
		case "start":
			call = mgr.Start(op, runID)
		case "pause":
			call = mgr.Pause(op, runID)
			if call == nil {
				fmt.Fprintln(errOut, "paused: arrivals skipped while paused make the verdict invalid unless the controller runs with --allow-pause")
			}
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
			fmt.Fprintf(errOut, "unknown command %s\n", fields[0])
		}
		if call != nil {
			fmt.Fprintln(errOut, call.Error())
		}
	}
}

// interruptGraceCap bounds how long an interrupted run waits for uploads.
const interruptGraceCap = 30 * time.Second

// interruptRun handles SIGINT/SIGTERM. A run that has started stops its
// load (every worker gets AbortScenario and uploads what it measured), the
// uploads that arrive within the grace are merged, and the run is
// finished partially with an invalid verdict (run_interrupted). A run
// that has not started is aborted. A second signal kills the process.
func interruptRun(cmd *cobra.Command, mgr *controller.Manager, op controller.Identity, runID string, grace time.Duration, lost func() int) {
	errOut := cmd.ErrOrStderr()
	if lost == nil {
		lost = func() int { return 0 }
	}
	ph, _ := mgr.Phase(runID, op)
	switch ph {
	case controller.PhaseRunning, controller.PhasePaused, controller.PhaseFinalizing:
	default:
		fmt.Fprintf(errOut, "controller: interrupted in phase %s; aborting\n", ph)
		_ = mgr.Abort(op, runID)
		return
	}
	if grace <= 0 || grace > interruptGraceCap {
		grace = interruptGraceCap
	}
	fmt.Fprintf(errOut, "controller: interrupted; stopping load and collecting evidence for up to %s (signal again to quit at once)\n", grace)
	if err := mgr.Interrupt(op, runID); err != nil {
		fmt.Fprintln(errOut, err.Error())
	}
	deadline := time.Now().Add(grace)
	for time.Now().Before(deadline) {
		p := mgr.Progress(time.Now())
		if p.Slots > 0 && p.Uploaded+p.Lost+lost() >= p.Slots {
			break
		}
		if p.Slots == 0 && p.Uploaded > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := mgr.FinishPartial(op, runID); err != nil {
		fmt.Fprintln(errOut, err.Error())
		return
	}
	printVerdict(cmd, mgr)
}

// runAuto drives one run to completion without an operator.
// lost, when not nil, counts worker slots known to be gone for good after
// the start (a local worker process that died): runAuto stops waiting for
// their uploads and finishes partially, so the verdict is invalid.
// When sig ends (SIGINT/SIGTERM) the run is interrupted: see interruptRun.
// It then returns nil, and the verdict (invalid) says how the run ended.
//
// minWorkers > 0 allows a quorum start: when the register timeout passes
// with at least that many workers registered, the run starts with them
// (the controller re-shards the plan over them).
func runAuto(ctx, sig context.Context, cmd *cobra.Command, mgr *controller.Manager, op controller.Identity, runID string, registerTimeout, finishGrace time.Duration, lost func() int, minWorkers int) error {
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
				return p, false, context.Cause(ctx)
			case <-t.C:
			}
		}
	}
	abort := func(err error) error {
		if sig != nil && sig.Err() != nil {
			interruptRun(cmd, mgr, op, runID, finishGrace, lost)
			if _, ok := mgr.Report(); ok {
				return nil
			}
			return &ExitError{Code: 2, Err: fmt.Errorf("controller: interrupted before the run produced a verdict")}
		}
		_ = mgr.Abort(op, runID)
		if ee, ok := errors.AsType[*ExitError](err); ok {
			return ee
		}
		return &ExitError{Code: 3, Err: err}
	}

	if p := mgr.Progress(time.Now()); p.Phase == controller.PhaseRunning || p.Phase == controller.PhasePaused || p.Phase == controller.PhaseFinalizing {
		// A resumed execution: it started under an earlier controller.
		fmt.Fprintf(out, "resumed %d workers; hard end %s\n", p.Slots, p.Deadline.Format(time.RFC3339))
		return awaitUploads(ctx, cmd, mgr, op, runID, p, finishGrace, lost, poll, abort)
	}
	p, ok, err := poll(time.Now().Add(registerTimeout), func(p controller.Progress) bool {
		if p.RequiresPrepare {
			return p.Prepared >= p.Slots
		}
		return p.Registered >= p.Slots
	})
	if err != nil {
		return abort(err)
	}
	if !ok && minWorkers > 0 && !p.RequiresPrepare && p.Registered >= minWorkers {
		fmt.Fprintf(cmd.ErrOrStderr(), "controller: %d of %d workers registered within %s; starting with them (--min-workers %d)\n", p.Registered, p.Slots, registerTimeout, minWorkers)
		ok = true
	}
	if !ok {
		if p.RequiresPrepare {
			return abort(fmt.Errorf("controller: %d of %d workers prepared within %s (%d registered)", p.Prepared, p.Slots, registerTimeout, p.Registered))
		}
		return abort(fmt.Errorf("controller: %d of %d workers registered within %s", p.Registered, p.Slots, registerTimeout))
	}
	if err := mgr.Start(op, runID); err != nil {
		return abort(err)
	}
	p = mgr.Progress(time.Now())
	fmt.Fprintf(out, "started %d workers; hard end %s\n", p.Slots, p.Deadline.Format(time.RFC3339))
	return awaitUploads(ctx, cmd, mgr, op, runID, p, finishGrace, lost, poll, abort)
}

// awaitUploads waits for a started run's uploads, finishes it (partially
// when some never came) and prints the verdict.
func awaitUploads(_ context.Context, cmd *cobra.Command, mgr *controller.Manager, op controller.Identity, runID string, p controller.Progress, finishGrace time.Duration, lost func() int,
	poll func(time.Time, func(controller.Progress) bool) (controller.Progress, bool, error), abort func(error) error) error {
	// A strict run that lost a worker stops at once: the lost slots'
	// uploads never come, so stop waiting when the rest are in.
	p, ok, err := poll(p.Deadline.Add(finishGrace), func(p controller.Progress) bool { return p.Uploaded+p.Lost+lost() >= p.Slots })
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
	fmt.Fprintf(out, "verdict exit=%d invalid=%t objective_fail=%t journey_fail=%t\n", rep.ExitCode, rep.Invalid, rep.ObjectiveFail, rep.JourneyFail)
	for i := range rep.Validity {
		v := &rep.Validity[i]
		switch {
		case !v.Passed:
			fmt.Fprintf(out, "  invalid: %s observed=%g limit=%g\n", v.Signal, v.Observed, v.Limit)
		case v.Signal == controller.LostLoadShare:
			// A tolerated loss is still stated: the verdict covers less
			// than the plan's load.
			fmt.Fprintf(out, "  tolerated: %s observed=%g limit=%g\n", v.Signal, v.Observed, v.Limit)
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
	var otelEP string
	var otelInsecure bool
	var obsFlags observeFlags
	var executors int
	// --shard and --shard-count are still accepted so old scripts keep
	// working; the controller's binding decides the shard.
	var shard, count uint32
	var allows []string
	var duration time.Duration
	var allowHigh, allowLowFD, lab bool
	var executionID string
	var sharedUploads string
	var spare bool
	cmd := &cobra.Command{
		Use:   "worker <scenario...>",
		Short: "Register with a controller and execute the assigned shard",
		Long: `Register with a controller and execute the shard it assigns.

A worker retries Register for two minutes while the controller is not up
or every slot is held. --spare makes it a standby (N+k): it keeps retrying
about every second until the run reaches its hard end, takes over the
first slot that fails over (its holder's lease lapsed), and exits 0 if the
run ends without needing it. A takeover is judged as any failover: the
verdict is invalid unless --max-lost-share on the controller tolerates the
share of the load the lost worker owned (ADR-024). Strict executions never
hand a started slot on, so a spare is of no use there.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if token == "" {
				token = envvar.Get(tokenEnv)
			}
			if subject == "" {
				subject = envvar.Get("TYPHON_SUBJECT")
			}
			joining := strings.HasPrefix(token, controller.RoleJoin+":")
			if joining && subject == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("worker: a join token needs --subject (or TYPHON_SUBJECT) to name this worker")}
			}
			if token == "" {
				secret = resolveSecret(secret)
				if secret == "" || subject == "" {
					return &ExitError{Code: 3, Err: fmt.Errorf("worker: pass --token (or %s), or --secret (or %s) with --subject (or TYPHON_SUBJECT)", tokenEnv, secretEnv)}
				}
				if err := controller.CheckSecret(secret); err != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("worker: %w", err)}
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
			// The controller's plan digest covers the hard end, so a
			// --duration override must match the controller's.
			applyDuration(plan, duration)
			executionID, err = resolveExecution(executionID)
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("worker: %w", err)}
			}
			if spare && executionID != "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("worker: --spare is not for strict executions: a started strict slot is never handed to another worker")}
			}
			logIDs(cmd, cmp.Or(executionID, controller.PlanRunID(plan)), workerLogID(token, subject, joining))
			wcfg := controller.WorkerConfig{
				Addr:            addr,
				Plan:            plan,
				Token:           token,
				EngineVersion:   engineVersion(),
				ExecutionID:     executionID,
				SharedUploadDir: sharedUploads,
				Spare:           spare,
			}
			if joining {
				wcfg.InstanceID = subject
			}
			if tlsOn || tlsCA != "" || tlsCert != "" || tlsKey != "" || tlsServerName != "" {
				cfg, terr := controller.ClientTLS(tlsCA, tlsCert, tlsKey, tlsServerName)
				if terr != nil {
					return &ExitError{Code: 3, Err: terr}
				}
				wcfg.TLS = cfg
			}
			// Data files resolve next to the first scenario, as in `run`.
			base := filepath.Dir(args[0])
			fileAllows := readAllowFile(allowFilePath(base))
			observe, oerr := obsFlags.observe(otelEP)
			if oerr != nil {
				return &ExitError{Code: 3, Err: oerr}
			}
			wcfg.Tune = func(c *run.Config) {
				// The worker already set Observe.Registry and WorkerID.
				c.Observe.MetricsLinger = observe.MetricsLinger
				c.Observe.RemoteWrite = observe.RemoteWrite
				c.Observe.OutRequests = observe.OutRequests
				c.Observe.SampleRate = observe.SampleRate
				// Tracing: spans per journey and request, traceparent on
				// requests, and trace_id exemplars on this worker's
				// /metrics, as in `run`.
				c.OTELEndpoint = otelEP
				c.OTELInsecure = otelInsecure
				c.Observe.Tracing = observe.Tracing
				c.Observe.OTELInterval = observe.OTELInterval
				c.Observe.OTELNoMetrics = observe.OTELNoMetrics
				if observe.RemoteWrite != nil || observe.OutRequests != "" {
					c.Status = cmd.ErrOrStderr()
				}
				c.BaseDir = base
				c.MetricsListen = metricsAt
				c.Executors = executors
				c.AllowHosts = append(append([]string(nil), fileAllows...), allows...)
				if allowHigh {
					c.AllowHighLoad = true
				}
				c.AllowLowFDLimit = allowLowFD
				c.Lab = lab
				if metricsAt != "" || executors > 0 {
					c.Status = cmd.ErrOrStderr()
				}
			}
			err = controller.RunWorker(cmd.Context(), wcfg)
			if errors.Is(err, controller.ErrSpareUnused) {
				fmt.Fprintln(cmd.ErrOrStderr(), "worker: spare not needed; the run ended")
				return nil
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&addr, "controller", "127.0.0.1:9090", "controller address: host:port or an http(s):// URL")
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret (or set "+secretEnv+"); prefer --token so workers never hold the secret")
	cmd.Flags().StringVar(&subject, "subject", "", "worker identity subject, unique per worker (or set TYPHON_SUBJECT)")
	cmd.Flags().StringVar(&token, "token", "", "pre-issued worker or join token from `typhon token` (or set "+tokenEnv+"); a join token also needs --subject")
	cmd.Flags().StringVar(&metricsAt, "metrics-listen", "", "serve live Prometheus metrics at http://ADDR/metrics while the shard runs")
	obsFlags.register(cmd, 15*time.Second, false)
	cmd.Flags().StringVar(&otelEP, "otel-endpoint", "", "OTLP HTTP endpoint (host:port) for this worker's spans and metrics")
	cmd.Flags().BoolVar(&otelInsecure, "otel-insecure", false, "send OTLP without TLS")
	cmd.Flags().IntVar(&executors, "executors", 0, "a fixed number of journeys that may run at once (0: an elastic pool up to the scenarios' inFlight ceilings or a memory-derived limit)")
	cmd.Flags().StringSliceVar(&allows, "allow", nil, "extra allowlisted host (repeatable), on top of the plan's allowHosts and .typhon/allow")
	cmd.Flags().DurationVar(&duration, "duration", 0, "override the plan's hardEnd (must match the controller's --duration)")
	cmd.Flags().BoolVar(&allowHigh, "allow-high-load", false, "allow a run that schedules more than 100,000,000 arrivals in all (the fleet total; a controller --max-arrivals also lifts it)")
	cmd.Flags().BoolVar(&allowLowFD, "allow-low-fd-limit", false, allowLowFDHelp+"; checked on this worker's share as soon as it registers, so a refusal comes before the fleet starts")
	cmd.Flags().BoolVar(&lab, "lab", false, "as run --lab: permit lab targets that are also allowlisted, and in-memory Kafka (and Pub/Sub and Temporal sidecar) stand-ins")
	cmd.Flags().BoolVar(&tlsOn, "tls", false, "dial the controller over TLS using the system roots")
	cmd.Flags().StringVar(&tlsCA, "tls-ca", "", "dial over TLS and trust this PEM CA for the controller")
	cmd.Flags().StringVar(&tlsCert, "tls-cert", "", "PEM client certificate for mutual TLS")
	cmd.Flags().StringVar(&tlsKey, "tls-key", "", "PEM private key for --tls-cert")
	cmd.Flags().StringVar(&tlsServerName, "tls-server-name", "", "name to verify on the controller certificate")
	cmd.Flags().StringVar(&sharedUploads, "shared-upload-dir", "", "where this worker mounts the controller's --shared-upload-dir volume; when the paths match the bundle is written there and uploaded as a file:// reference")
	cmd.Flags().StringVar(&executionID, "execution-id", "", "strict profile: the execution to join (or set "+executionEnv+"); must match the controller's")
	cmd.Flags().BoolVar(&spare, "spare", false, "standby worker: keep retrying Register until a slot fails over or the run ends (then exit 0); see above")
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
				corrToken = envvar.Get("TYPHON_CORRELATOR_TOKEN")
			}
			if corrToken == "" && !isLoopback(listen) {
				return &ExitError{Code: 3, Err: fmt.Errorf("correlator: listening on %s without a token; pass --token (or TYPHON_CORRELATOR_TOKEN), or listen on a loopback address", listen)}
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
			stop := context.AfterFunc(cmd.Context(), func() { _ = srv.Close() })
			defer stop()
			err = srv.Serve(lis)
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		},
	}
	cmd.Flags().StringVar(&listen, "listen", "127.0.0.1:9091", "HTTP listen address")
	cmd.Flags().IntVar(&n, "partitions", 1, "partition count")
	cmd.Flags().IntVar(&id, "id", 0, "this role's partition id")
	cmd.Flags().Int64Var(&maxQueued, "max-queued-bytes", correlator.DefaultMaxQueuedBytes, "payload bytes held for keys nobody awaits yet; deliveries past it are refused")
	cmd.Flags().StringVar(&corrToken, "token", "", "bearer token every request must carry (or set TYPHON_CORRELATOR_TOKEN); required unless --listen is loopback")
	return cmd
}

// joinTTLSlack is how long a minted join token outlives the run's hard end:
// time for the Jobs to be applied and the pods scheduled first.
const joinTTLSlack = 2 * time.Hour

func newProvision() *cobra.Command {
	var image, namespace, out, secretName, joinSecretName, secret, evidenceClaim, tlsSecret, corrSecret string
	var workers, minWorkers, spareWorkers int
	var correlatorOn, mintJoin, strict, ctrlResume bool
	var executionID string
	var hard provisionHardening
	cmd := &cobra.Command{
		Use:   "provision <scenario...>",
		Short: "Render Kubernetes manifests for a distributed run",
		Long: `Render Kubernetes manifests for a distributed run: a ConfigMap with the
scenario files, a controller Service and Job (typhon controller --auto),
and a worker Job. Only the controller holds the auth secret. Workers hold a
join token that can only register workers of this run; each worker gets a
token of its own back. Create both Secrets first, for example:

  export TYPHON_SECRET=$(openssl rand -hex 32)
  kubectl create secret generic typhon-auth --from-literal=secret=$TYPHON_SECRET
  kubectl create secret generic typhon-<run id>-join \
    --from-literal=token=$(typhon token --role join --subject <run id>)

The run id is the scenario's name: field. A join token expires (24h by
default; a token from --mint-join-token lasts the run's hardEnd plus 2h when
that is longer, so a replacement pod can still join a long soak run). Or pass --mint-join-token to render the join Secret into the
manifests with a fresh per-run nonce that the controller Job also gets, so
only this render's token can join; a file written with --out is then
created readable by its owner only (also when it replaces an existing
file).

Object names carry the run id (typhon-<run id>-controller and so on), so
runs can share a namespace. By default a throwaway CA and controller
certificate are generated into a per-run Secret (the manifest then holds a
private key; --insecure-plaintext opts out). With --tls-secret, the
certificate must name typhon-<run id>-controller.<namespace>.svc.
NetworkPolicies admit only the run's workers (and --metrics-namespace /
--metrics-pod-labels for scraping). Every object carries the
typhon/run-id label; the cleanup command is printed. Pods run as the image's
nonroot user under the "restricted" Pod Security Standard, a
PodDisruptionBudget holds off node drains during the run, and finished Jobs
are removed after a day (controller) or an hour (workers).

The scenario files, the files they include and their csv and jsonl data
sources ship in the ConfigMap with their relative layout kept (1 MB in all).
The controller Job exits with the fleet verdict code.

--strict renders a strict execution (docs/strict-execution.md): a fresh
opaque execution id (or --execution-id) names and labels every object
instead of the scenario name, and is printed before anything is submitted.
The controller claims the execution on a PersistentVolumeClaim of its own
(--evidence-size is required) and commits its result there; read it back
with ` + "`typhon collect`" + `, not from the Job's status. The image must be
pinned by digest. Submit with ` + "`kubectl create -f`" + ` (create-only); the printed
cleanup spares the claim, and the printed purge deletes it after export. A
join token's subject is the execution id.

--resume (strict only) lets the execution survive a controller restart: the
controller runs with --resume, its Job may start a new pod up to three times
(the new pod resumes the execution from the journal on the claim), and the
workers keep their load through the outage until the hard end.

--min-workers K passes a quorum start to the controller (controller
--min-workers): when its register timeout passes with at least K of the
--workers pods registered, the run starts with them and re-shards the plan
over them. Worker pods are then sized for a K-way share, since each of K
workers may carry the whole plan's N/K. --spare-workers k runs k more
worker pods than slots, all with worker --spare: the pods that do not get
a slot wait and take over a failed slot as soon as its lease lapses (a
failover in the verdict as before), and exit 0 when the run ends. Neither
is available with --strict.`,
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
			if executionID != "" {
				strict = true
			}
			if strict && executionID == "" {
				if executionID, err = execid.New(); err != nil {
					return &ExitError{Code: 3, Err: err}
				}
			}
			if strict {
				if err := execid.Check(executionID); err != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("provision: %w", err)}
				}
				// Printed before anything is submitted, so the execution
				// can be collected by id whatever happens to the CI job.
				fmt.Fprintf(cmd.ErrOrStderr(), "execution id: %s\n", executionID)
			}
			// A join token is scoped to the run id the workers register:
			// the execution id in the strict profile.
			runID := cmp.Or(executionID, controller.PlanRunID(plan))
			var joinToken, joinNonce string
			if mintJoin {
				secret = resolveSecret(secret)
				if secret == "" {
					return &ExitError{Code: 3, Err: fmt.Errorf("provision: --mint-join-token needs --secret or %s", secretEnv)}
				}
				if err := controller.CheckSecret(secret); err != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("provision: %w", err)}
				}
				// The nonce binds the token to this render: the controller
				// Job gets it as TYPHON_JOIN_NONCE, so a join token from
				// an earlier run of the same name cannot join.
				n, err := controller.NewJoinNonce()
				if err != nil {
					return &ExitError{Code: 3, Err: err}
				}
				joinNonce = n
				// A replacement pod registers with this token whenever a
				// worker is evicted, so it must outlive the run: a fixed
				// 24h stopped failover half way through a 48h soak run.
				ttl := max(controller.DefaultJoinTTL, provisioner.HardEnd(plan)+joinTTLSlack)
				joinToken = controller.IssueJoinToken(secret, runID, joinNonce, time.Now().Add(ttl))
			}
			files := make([]provisioner.ScenarioFile, 0, len(args))
			for _, path := range args {
				body, err := os.ReadFile(path)
				if err != nil {
					return &ExitError{Code: 3, Err: err}
				}
				files = append(files, provisioner.ScenarioFile{Name: path, Content: body})
			}
			in := provisioner.RenderInput{
				Image:            image,
				Namespace:        namespace,
				RunID:            plan.GetHeader().GetName(),
				ExecutionID:      executionID,
				ControllerResume: ctrlResume,
				Workers:          workers,
				MinWorkers:       minWorkers,
				SpareWorkers:     spareWorkers,
				Plan:             plan,
				Scenarios:        files,
				Files:            support,
				SecretName:       secretName,
				JoinSecretName:   joinSecretName,
				JoinToken:        joinToken,
				JoinNonce:        joinNonce,
				EvidenceClaim:    evidenceClaim,
				Correlator:       correlatorOn,
				TLSSecret:        tlsSecret,
				CorrelatorSecret: corrSecret,
			}
			if err := hard.apply(&in); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			manifest, err := provisioner.RenderManifest(in)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			reportManifest(cmd.ErrOrStderr(), manifest)
			raw := manifest.YAML
			if out == "" || out == "-" {
				_, err = cmd.OutOrStdout().Write(raw)
				return err
			}
			mode := os.FileMode(0o644)
			if manifest.Sensitive {
				// The manifest holds a credential (join token or TLS key).
				mode = 0o600
			}
			// A temporary file renamed into place: writing over an existing
			// file would keep its old, perhaps world-readable, mode.
			return writeFileAtomic(out, raw, mode)
		},
	}
	cmd.Flags().StringVar(&image, "image", "", "container image (required)")
	cmd.Flags().StringVar(&namespace, "namespace", "", "Kubernetes namespace")
	cmd.Flags().StringVar(&out, "out", "-", "manifest path or - for stdout")
	cmd.Flags().IntVar(&workers, "workers", 1, "worker replicas")
	cmd.Flags().IntVar(&minWorkers, "min-workers", 0, "controller --min-workers: start with at least this many workers when the register timeout passes (pods are sized for it); not with --strict")
	cmd.Flags().IntVar(&spareWorkers, "spare-workers", 0, "extra standby worker pods (worker --spare) that take over a failed slot; not with --strict")
	cmd.Flags().StringVar(&secretName, "secret-name", "typhon-auth", "existing Secret whose key \"secret\" holds the auth secret")
	cmd.Flags().StringVar(&joinSecretName, "join-secret-name", "", "Secret whose key \"token\" holds the workers' join token (default typhon-<run id>-join)")
	cmd.Flags().BoolVar(&mintJoin, "mint-join-token", false, "mint the join token with the auth secret and render its Secret (the manifest then holds the token)")
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret for --mint-join-token (or set "+secretEnv+"); it is never rendered")
	cmd.Flags().StringVar(&evidenceClaim, "evidence-claim", "", "PersistentVolumeClaim for controller evidence (default emptyDir)")
	cmd.Flags().BoolVar(&correlatorOn, "correlator", false, "also render the standalone correlator Service and Deployment")
	cmd.Flags().StringVar(&corrSecret, "correlator-secret", "typhon-correlator", "existing Secret whose key \"token\" the correlator requires as a bearer token")
	cmd.Flags().StringVar(&tlsSecret, "tls-secret", "", "existing Secret with tls.crt, tls.key and ca.crt: the controller serves TLS and workers verify it")
	cmd.Flags().BoolVar(&ctrlResume, "resume", false, "strict only: let a restarted controller pod resume the execution from its journal (controller --resume, Job backoff 3)")
	cmd.Flags().BoolVar(&strict, "strict", false, "experimental: render a strict execution with a fresh execution id (see docs/strict-execution.md)")
	cmd.Flags().StringVar(&executionID, "execution-id", "", "render a strict execution with this id instead of a fresh one")
	hard.register(cmd)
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
			return listHistory(cmd.OutOrStdout(), args[1])
		},
	}
	return cmd
}

func newMCP() *cobra.Command {
	return &cobra.Command{
		Use:   "mcp",
		Short: "Serve plan tools over stdio MCP",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return mcp.NewServer().Serve(cmd.Context(), cmd.InOrStdin(), cmd.OutOrStdout())
		},
	}
}

func newToken() *cobra.Command {
	var secret, role, subject, nonce string
	var ttl time.Duration
	cmd := &cobra.Command{
		Use:   "token",
		Short: "Print a bearer token for the controller (viewer, operator, worker or join)",
		Long: `Print a bearer token signed with the run secret (--secret or ` + secretEnv + `).
A viewer token reads the dashboard, /api/status and the Watch stream; an
operator token can also drive the run. A worker token is one worker's identity.
--ttl gives a viewer, operator or worker token an expiry (0, the default,
never expires).

A join token (--subject is the run id, the scenario name) only registers
workers of that run: each worker gets its own token back, so a whole fleet can
share it without holding the secret. A join token always expires (--ttl,
default 24h) and carries a per-run nonce: pass --nonce, or one is generated
and printed on stderr. Start the controller with the same --join-nonce (or
TYPHON_JOIN_NONCE) so a join token minted for another run of the same
name cannot join this one.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			secret = resolveSecret(secret)
			if secret == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("token: --secret or %s is required", secretEnv)}
			}
			if err := controller.CheckSecret(secret); err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("token: %w", err)}
			}
			switch role {
			case controller.RoleViewer, controller.RoleOperator, controller.RoleWorker, controller.RoleJoin:
			default:
				return &ExitError{Code: 3, Err: fmt.Errorf("token: unknown role %q", role)}
			}
			if subject == "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("token: --subject is required")}
			}
			if strings.ContainsAny(subject, "|:") {
				return &ExitError{Code: 3, Err: fmt.Errorf("token: --subject may not contain '|' or ':'")}
			}
			if ttl < 0 {
				return &ExitError{Code: 3, Err: fmt.Errorf("token: --ttl must not be negative")}
			}
			if role == controller.RoleJoin {
				if ttl == 0 {
					ttl = controller.DefaultJoinTTL
				}
				if nonce == "" {
					n, err := controller.NewJoinNonce()
					if err != nil {
						return &ExitError{Code: 3, Err: err}
					}
					nonce = n
					fmt.Fprintf(cmd.ErrOrStderr(), "join nonce %s (start the controller with --join-nonce %s or %s=%s)\n", nonce, nonce, joinNonceEnv, nonce)
				}
				if !validNonce(nonce) {
					return &ExitError{Code: 3, Err: fmt.Errorf("token: --nonce must be 16-128 characters of [A-Za-z0-9._-]")}
				}
				fmt.Fprintln(cmd.OutOrStdout(), controller.IssueJoinToken(secret, subject, nonce, time.Now().Add(ttl)))
				return nil
			}
			if nonce != "" {
				return &ExitError{Code: 3, Err: fmt.Errorf("token: --nonce is only for join tokens")}
			}
			if ttl > 0 {
				fmt.Fprintln(cmd.OutOrStdout(), controller.IssueScopedToken(secret, role, subject, "", time.Now().Add(ttl)))
				return nil
			}
			fmt.Fprintln(cmd.OutOrStdout(), controller.IssueToken(secret, role, subject))
			return nil
		},
	}
	cmd.Flags().StringVar(&secret, "secret", "", "auth secret, at least 32 bytes (or set "+secretEnv+")")
	cmd.Flags().StringVar(&role, "role", controller.RoleViewer, "viewer, operator, worker or join")
	cmd.Flags().StringVar(&subject, "subject", "", "who the token is for (for join: the run id)")
	cmd.Flags().DurationVar(&ttl, "ttl", 0, "token lifetime (join: default 24h; others: 0 never expires)")
	cmd.Flags().StringVar(&nonce, "nonce", "", "join: the run's nonce (default: a new random one, printed on stderr)")
	return cmd
}

// managerTickEvery is how often the CLI drives Manager.Tick, which expires
// leases and moves a run past its hard end to finalizing.
const managerTickEvery = time.Second

// tickManager calls mgr.Tick every interval until ctx ends.
func tickManager(ctx context.Context, mgr *controller.Manager, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			_ = mgr.Tick(now)
		}
	}
}

// serverClosed reports whether err from Manager.Serve only says that the
// listener or server was shut down on purpose (Stop, or the listener
// closed first), which is how every controller run ends.
func serverClosed(err error) bool {
	return errors.Is(err, net.ErrClosed) || errors.Is(err, http.ErrServerClosed)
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
