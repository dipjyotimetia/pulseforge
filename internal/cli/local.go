package cli

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/controller"
	"github.com/dipjyotimetia/typhon/internal/engine/report"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/logging"
)

// workerExecutable is the binary `local` starts for each worker process.
// Tests point it at a binary built from this package.
var workerExecutable = os.Executable

func newLocal() *cobra.Command {
	var processes, remote, executors int
	var minWorkers, spares, liveSteps int
	var listen, evidenceDir, advertise string
	var maxArrivals uint64
	var allowHigh, allowLowFD, quiet, force, lab bool
	var registerTimeout, finishGrace, apdexT time.Duration
	var leaseTTL, joinTTL, duration time.Duration
	var tlsCert, tlsKey, tlsClientCA string
	var gates, allows []string
	var maxLost float64
	var htmlPath, histDir, outDir, metricsBase string
	var otel localOTel
	cmd := &cobra.Command{
		Use:   "local <scenario...>",
		Short: "Run a distributed test from one command: a controller and N worker processes",
		Long: `Run a distributed test without Kubernetes: one command starts a controller
in this process and --processes worker processes on this machine, shards the
plan across them, merges their evidence and exits with the fleet verdict
code (0 pass, 1 objective fail, 2 invalid, 3 tool error or a failed setup
or teardown hook).

Worker processes spread the load over CPU cores and give each its own
connection pools and garbage collector, as Locust's --processes does. A
worker that dies mid-run makes the verdict invalid, as in any fleet run,
unless --max-lost-share tolerates the share of the load it owned (see
` + "`typhon controller --help`" + `).
Worker processes run in their own process group and are stopped when
` + "`local`" + ` exits or is killed. SIGINT or SIGTERM stops the load, merges what
the workers measured and exits 2 (an interrupted run is invalid); a second
signal quits at once.

--gate, --allow, --duration, --html, --history, --out and --force work as in
` + "`run`" + `,
on the merged evidence. --otel-endpoint (with --otel-insecure, --otel-traces,
--otel-metrics, --otel-interval) is handed to every worker process: each
sends its spans and traceparent, and with --metrics-listen-base its /metrics
carries trace_id exemplars. --max-arrivals 0 schedules what the profile needs,
as in ` + "`run`" + `.

--remote adds worker slots for other machines. The controller then listens
on --listen (pick a reachable address), and prints the command each remote
machine runs; that command carries a join token good for this run only and
for --join-ttl. Without --tls-cert and --tls-key that traffic is plaintext.
Remote machines need the same scenario and data files and the same
Typhon version: the controller refuses a worker whose build or data
files differ.

--min-workers K starts a quorum (as controller --min-workers): when
--register-timeout passes with at least K of the slots registered, the run
starts with them and the plan is re-sharded over them; a worker process
that dies before the start then ends the run only when fewer than K can
still come.

--spare-workers k starts k more worker processes than slots (N+k), all
with worker --spare: the first N to register take the slots, the others
wait, and when a worker process dies mid-run a spare takes its slot over
as soon as its lease lapses, instead of the slot staying empty. A
takeover is still a failover: the verdict is invalid unless
--max-lost-share tolerates the share of the load the lost worker owned
before the spare took over (ADR-024). Spares that were not needed exit
when the run ends.

The dashboard is served on the controller address; paste the viewer token
printed at the start.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) (cmdErr error) {
			if !cmd.Flags().Changed("finish-grace") {
				finishGrace = controller.DefaultFinishGrace(finishGrace, processes+remote)
			}
			if err := checkLocalFlags(processes, remote, maxArrivals, allowHigh, leaseTTL, joinTTL, duration); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if outDir != "" {
				if err := checkFleetOutDir(outDir, force); err != nil {
					return err
				}
			}
			if err := checkMaxLostShare(maxLost); err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("local: %w", err)}
			}
			if minWorkers < 0 || minWorkers > processes+remote || spares < 0 {
				return &ExitError{Code: 3, Err: fmt.Errorf("local: --min-workers must be between 0 and the worker slots (%d), --spare-workers 0 or more", processes+remote)}
			}
			parsedGates, err := parseGates(gates)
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
			plan, diags, err := compiler.Compile(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			applyDuration(plan, duration)
			logIDs(cmd, controller.PlanRunID(plan), "")
			if err := warnProfileCuts(cmd.ErrOrStderr(), plan, duration > 0); err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			secret, err := randomSecret()
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			nonce, err := controller.NewJoinNonce()
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			errOut := cmd.ErrOrStderr()

			// Worker processes on this machine always dial a loopback
			// listener in plaintext; it is not reachable from elsewhere.
			// Remote workers and the dashboard use the public listener,
			// served with TLS when it is configured.
			loopLis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			var pubLis net.Listener
			if listen == "" && remote > 0 {
				listen = "0.0.0.0:9090"
			}
			if listen != "" {
				pubLis, err = net.Listen("tcp", listen)
				if err != nil {
					_ = loopLis.Close()
					return &ExitError{Code: 3, Err: err}
				}
				if tlsCfg == nil && !isLoopback(listen) {
					warnPlaintext(errOut, "typhon local", pubLis.Addr().String())
				}
			} else if tlsCfg != nil {
				_ = loopLis.Close()
				return &ExitError{Code: 3, Err: fmt.Errorf("local: --tls-cert applies to the --listen address (or --remote); without either the controller is loopback only")}
			}
			mgr := controller.New(controller.Options{
				EngineVersion:   engineVersion(),
				Dir:             evidenceDir,
				Secret:          secret,
				ExpectedWorkers: processes + remote,
				MaxArrivals:     maxArrivals,
				LeaseTTL:        leaseTTL,
				TLS:             tlsCfg,
				JoinNonce:       nonce,
				Gates:           parsedGates,
				MaxLostShare:    maxLost,
				MinWorkers:      minWorkers,
				LiveSteps:       liveStepsOption(liveSteps),
				Logger:          logging.FromContext(cmd.Context()),
			})
			op := controller.Identity{Role: controller.RoleOperator, Subject: "local"}
			if err := mgr.Open(op, plan); err != nil {
				_ = loopLis.Close()
				if pubLis != nil {
					_ = pubLis.Close()
				}
				return &ExitError{Code: 3, Err: err}
			}
			runID := controller.PlanRunID(plan)
			// The servers and the run share one cancel scope: a server that
			// fails ends the run at once instead of leaving it waiting for
			// workers that can no longer reach it.
			srvCtx, serveFailed := context.WithCancelCause(cmd.Context())
			defer serveFailed(nil)
			serve := func(fn func(net.Listener) error, lis net.Listener, done chan<- error) {
				err := fn(lis)
				if err != nil && !serverClosed(err) {
					serveFailed(&ExitError{Code: 3, Err: fmt.Errorf("local: serve %s: %w", lis.Addr(), err)})
				}
				done <- err
			}
			// Worker processes on this machine dial the loopback listener
			// in plaintext even when the public one serves TLS.
			loopErr := make(chan error, 1)
			go serve(mgr.ServePlaintext, loopLis, loopErr)
			errCh := make(chan error, 1)
			if pubLis != nil {
				go serve(mgr.Serve, pubLis, errCh)
			} else {
				errCh <- nil
			}
			defer func() {
				// Shutdown lets every worker read what is still queued for
				// it (StopWorker) and lets requests under way finish.
				shutdownServer(errOut, mgr)
				_ = loopLis.Close()
				<-loopErr
				if pubLis != nil {
					_ = pubLis.Close()
				}
				<-errCh
			}()

			ctx, cancel := context.WithCancel(srvCtx)
			defer cancel()
			var ticker sync.WaitGroup
			ticker.Go(func() { tickManager(ctx, mgr, managerTickEvery) })
			defer func() {
				cancel()
				ticker.Wait()
			}()

			local := loopLis.Addr().String()
			dash, scheme := local, "http"
			if pubLis != nil {
				dash = pubLis.Addr().String()
				if host, port, err := net.SplitHostPort(dash); err == nil && (host == "0.0.0.0" || host == "::") {
					dash = net.JoinHostPort("127.0.0.1", port)
				}
				if tlsCfg != nil {
					scheme = "https"
				}
			}
			hard := time.Duration(plan.GetHeader().GetHardEndUnixNano())
			if hard < time.Second {
				hard = 30 * time.Second
			}
			viewer := controller.IssueScopedToken(secret, controller.RoleViewer, "local", runID, time.Now().Add(registerTimeout+hard+finishGrace+time.Hour))
			fmt.Fprintf(errOut, "typhon local: run %s, %d worker process(es)", runID, processes)
			if spares > 0 {
				fmt.Fprintf(errOut, " + %d spare(s)", spares)
			}
			if remote > 0 {
				fmt.Fprintf(errOut, " and %d remote slot(s)", remote)
			}
			fmt.Fprintf(errOut, "\ndashboard %s://%s/ (paste this viewer token, good for this run only: %s)\n", scheme, dash, viewer)
			if remote > 0 {
				join := controller.IssueJoinToken(secret, runID, nonce, time.Now().Add(joinTTL))
				target := advertise
				if target == "" {
					target = pubLis.Addr().String()
				}
				// The line is pasted into a shell: quote every value (the
				// join token holds '|'). The <...> placeholders stay bare
				// for the user to replace.
				var extra []string
				for _, a := range workerPassThrough(duration, allows, allowHigh, allowLowFD, lab, executors) {
					extra = append(extra, shellQuote(a))
				}
				if tlsCfg != nil {
					extra = append(extra, "--tls-ca", "<CA that signed --tls-cert>")
				}
				var files []string
				for _, a := range relArgs(args) {
					files = append(files, shellQuote(a))
				}
				fmt.Fprintf(errOut, "on each remote machine, from a directory with the same scenario files, run (the token expires in %s):\n  typhon worker --controller %s --token %s --subject <unique name> %s\n",
					joinTTL, shellQuote(target), shellQuote(join), strings.Join(append(extra, files...), " "))
			}

			// Setup hooks run once, here, before any worker starts;
			// teardown hooks run once after the fleet ends.
			hookDir := filepath.Dir(args[0])
			if err := runHooks(cmd.Context(), plan, "setup", hookDir, errOut, runID); err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("local: %w", err)}
			}
			defer func() {
				err := runTeardownHooks(context.WithoutCancel(cmd.Context()), plan, hookDir, errOut, runID)
				cmdErr = teardownExit(errOut, cmdErr, err)
			}()

			// Workers are this binary in worker mode, each with its own
			// worker token; none sees the secret.
			exe, err := workerExecutable()
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("local: find the typhon binary: %w", err)}
			}
			var wg sync.WaitGroup
			failed := make(chan error, processes+spares)
			procs := make([]*workerProc, 0, processes+spares)
			defer func() {
				stopProcs(procs)
				wg.Wait()
			}()
			for i := 0; i < processes+spares; i++ {
				name := fmt.Sprintf("local-%d", i+1)
				wargs := []string{"worker", "--controller", local}
				if spares > 0 {
					// Every process may end up the spare: whichever
					// registers last waits for a slot to free up.
					wargs = append(wargs, "--spare")
				}
				wargs = append(wargs, workerPassThrough(duration, allows, allowHigh, allowLowFD, lab, executors)...)
				wargs = append(wargs, workerLogArgs(cmd)...)
				wargs = append(wargs, otel.workerArgs()...)
				if metricsBase != "" {
					addr, err := workerMetricsAddr(metricsBase, i)
					if err != nil {
						return &ExitError{Code: 3, Err: fmt.Errorf("local: %w", err)}
					}
					wargs = append(wargs, "--metrics-listen", addr)
				}
				wargs = append(wargs, args...)
				c := exec.Command(exe, wargs...)
				c.SysProcAttr = workerSysProcAttr()
				c.Env = append(scrubEnv(os.Environ()), tokenEnv+"="+controller.IssueToken(secret, controller.RoleWorker, name))
				stdout, _ := c.StdoutPipe()
				stderr, _ := c.StderrPipe()
				if err := c.Start(); err != nil {
					cancel()
					return &ExitError{Code: 3, Err: fmt.Errorf("local: start worker %s: %w", name, err)}
				}
				wp := &workerProc{cmd: c, done: make(chan struct{})}
				procs = append(procs, wp)
				var pipes sync.WaitGroup
				pipes.Add(2)
				go func() { defer pipes.Done(); relayWorker(errOut, name, stdout, quiet) }()
				go func() { defer pipes.Done(); relayWorker(errOut, name, stderr, quiet) }()
				wg.Go(func() {
					defer close(wp.done)
					pipes.Wait()
					if err := c.Wait(); err != nil && ctx.Err() == nil {
						failed <- fmt.Errorf("worker %s exited: %w", name, err)
					}
				})
			}

			// A worker process that dies leaves a slot nobody else will take
			// on this machine, so stop waiting for it instead of sitting out
			// the register timeout or the finish grace.
			// Before the start, a dead worker means the run cannot start:
			// stop. After it, the others finish, the run is finished
			// partially, and the verdict is invalid, as for any fleet run
			// that lost a worker.
			autoCtx, autoCancel := context.WithCancel(ctx)
			defer autoCancel()
			var errMu sync.Mutex
			var workerErr error
			var lost atomic.Int64
			// need is how many workers must still be able to come before
			// the start; sparesLeft how many dead processes a spare
			// stands in for.
			need := processes + remote
			if minWorkers > 0 {
				need = minWorkers
			}
			alive, sparesLeft := processes+spares, spares
			go func() {
				for {
					select {
					case err := <-failed:
						if cmd.Context().Err() != nil {
							// Interrupted: workers stopping is expected.
							lost.Add(1)
							continue
						}
						fmt.Fprintf(errOut, "typhon local: %v\n", err)
						alive--
						covered := sparesLeft > 0
						if covered {
							// A spare takes the slot over (before the
							// start it simply registers for it).
							sparesLeft--
						}
						ph, _ := mgr.Phase(runID, op)
						switch ph {
						case controller.PhaseRunning, controller.PhasePaused, controller.PhaseFinalizing:
							if !covered {
								lost.Add(1)
							}
						default:
							if alive+remote >= need {
								continue
							}
							errMu.Lock()
							workerErr = err
							errMu.Unlock()
							autoCancel()
							return
						}
					case <-autoCtx.Done():
						return
					}
				}
			}()
			runErr := runAuto(autoCtx, cmd.Context(), cmd, mgr, op, runID, registerTimeout, finishGrace, func() int { return int(lost.Load()) }, minWorkers)
			if runErr != nil {
				errMu.Lock()
				werr := workerErr
				errMu.Unlock()
				if werr != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("local: %w", werr)}
				}
				return runErr
			}
			sum, ok := fleetSummary(mgr, runID)
			if !ok {
				return &ExitError{Code: 3, Err: fmt.Errorf("local: the run ended without a verdict")}
			}
			if !quiet {
				printRunSummary(cmd.OutOrStdout(), mgr.MergedDir(), sum, 0)
			}
			fmt.Fprintf(errOut, "merged evidence: %s\n", mgr.MergedDir())
			if err := fleetOutputs(errOut, mgr, plan, sum, outDir, force, htmlPath, histDir, apdexT); err != nil {
				fmt.Fprintf(errOut, "local: %v\n", err)
				if sum.ExitCode == 0 {
					return &ExitError{Code: 3, Err: err}
				}
			}
			if sum.ExitCode != 0 {
				return &ExitError{Code: sum.ExitCode}
			}
			return nil
		},
	}
	cmd.Flags().IntVar(&processes, "processes", 0, "worker processes on this machine (default: one per CPU core, up to 8, when --remote is 0)")
	cmd.Flags().IntVar(&remote, "remote", 0, "extra worker slots for other machines to join")
	cmd.Flags().IntVar(&minWorkers, "min-workers", 0, "start with at least this many workers when --register-timeout passes, re-sharding the plan over them (0: wait for every slot)")
	cmd.Flags().IntVar(&liveSteps, "live-steps", controller.DefaultLiveSteps, liveStepsHelp)
	cmd.Flags().IntVar(&spares, "spare-workers", 0, "start this many standby worker processes beyond the slots; one takes over a dead worker's slot as soon as its lease lapses (still a failover in the verdict)")
	cmd.Flags().StringVar(&listen, "listen", "", "controller address for the dashboard and remote workers (default: loopback only; 0.0.0.0:9090 with --remote)")
	cmd.Flags().StringVar(&advertise, "advertise", "", "address remote workers dial, when it differs from --listen")
	cmd.Flags().StringVar(&evidenceDir, "evidence-dir", "evidence", "directory for worker uploads and the merged evidence; each run gets its own <plan>-<UTC time>-<suffix> directory under it")
	cmd.Flags().StringVar(&outDir, "out", "", "also copy the merged evidence to this directory (must be empty or new, unless --force)")
	cmd.Flags().BoolVar(&force, "force", false, "replace an earlier run's evidence in --out")
	cmd.Flags().IntVar(&executors, "executors", 0, "a fixed number of journeys each worker may run at once (0: an elastic pool up to the scenarios' inFlight ceilings or a memory-derived limit)")
	cmd.Flags().Uint64Var(&maxArrivals, "max-arrivals", 0, "cap arrivals per scenario for the whole fleet (0 schedules what the profile needs)")
	cmd.Flags().BoolVar(&allowHigh, "allow-high-load", false, "allow a run that schedules more than 100,000,000 arrivals (or --max-arrivals above it)")
	cmd.Flags().BoolVar(&allowLowFD, "allow-low-fd-limit", false, allowLowFDHelp)
	cmd.Flags().BoolVar(&lab, "lab", false, "as run --lab, on every worker: permit lab targets that are also allowlisted, and in-memory Kafka (and Pub/Sub and Temporal sidecar) stand-ins")
	cmd.Flags().StringSliceVar(&allows, "allow", nil, "extra allowlisted host (repeatable); .typhon/allow next to the scenario is read too")
	cmd.Flags().DurationVar(&duration, "duration", 0, "override the plan's hardEnd (a staged profile longer than this is cut, with a warning)")
	cmd.Flags().StringSliceVar(&gates, "gate", nil, "override one validity gate: signal=lte:LIMIT, or signal=off; the other default gates stay. --gate ci loosens the timing gates for shared CI runners. no_load_offered and the fleet records (workers, failovers) are not gates")
	cmd.Flags().StringVar(&htmlPath, "html", "", "also write an HTML report of the merged evidence")
	cmd.Flags().DurationVar(&apdexT, "apdex-t", report.DefaultApdexT, "APDEX satisfied threshold T for the --html report")
	cmd.Flags().StringVar(&metricsBase, "metrics-listen-base", "", "serve Prometheus /metrics from each worker process: worker i listens on this host:port plus i (e.g. 127.0.0.1:9465)")
	cmd.Flags().StringVar(&histDir, "history", "", "append this run's summary to DIR/history.jsonl")
	otel.register(cmd)
	cmd.Flags().BoolVar(&quiet, "quiet", false, "do not echo worker output or print the summary")
	cmd.Flags().DurationVar(&registerTimeout, "register-timeout", 2*time.Minute, "how long to wait for every worker to register")
	cmd.Flags().DurationVar(&finishGrace, "finish-grace", time.Minute, "how long after the hard end to wait for uploads (unset: 1m plus 250ms per worker)")
	cmd.Flags().DurationVar(&leaseTTL, "lease-ttl", 0, "how long a worker's lease outlives its last heartbeat (0 is 3 heartbeats, at least 5s)")
	cmd.Flags().Float64Var(&maxLost, "max-lost-share", 0, maxLostShareHelp)
	cmd.Flags().DurationVar(&joinTTL, "join-ttl", controller.DefaultJoinTTL, "how long the printed remote join token stays good")
	cmd.Flags().StringVar(&tlsCert, "tls-cert", "", "serve the --listen address with TLS using this PEM certificate")
	cmd.Flags().StringVar(&tlsKey, "tls-key", "", "PEM private key for --tls-cert")
	cmd.Flags().StringVar(&tlsClientCA, "tls-client-ca", "", "require remote worker certificates signed by this PEM CA (mutual TLS)")
	cmd.PreRun = func(cmd *cobra.Command, _ []string) {
		if !cmd.Flags().Changed("processes") && remote == 0 {
			processes = defaultProcesses()
		}
	}
	return cmd
}

// checkLocalFlags rejects `local` flag values that cannot make a run,
// before anything is compiled, listened on or started.
func checkLocalFlags(processes, remote int, maxArrivals uint64, allowHigh bool, leaseTTL, joinTTL, duration time.Duration) error {
	if processes < 0 || remote < 0 || processes+remote < 1 {
		return fmt.Errorf("local: need at least one worker (--processes or --remote)")
	}
	if maxArrivals > run.SafetyCap && !allowHigh {
		return fmt.Errorf("local: --max-arrivals %d exceeds %d; pass --allow-high-load", maxArrivals, run.SafetyCap)
	}
	if err := checkLeaseTTL(leaseTTL); err != nil {
		return fmt.Errorf("local: %w", err)
	}
	if joinTTL <= 0 {
		return fmt.Errorf("local: --join-ttl must be positive")
	}
	if duration < 0 {
		return fmt.Errorf("local: --duration must not be negative")
	}
	return nil
}

// workerMetricsAddr is worker i's metrics address: base's port plus i.
func workerMetricsAddr(base string, i int) (string, error) {
	host, port, err := net.SplitHostPort(base)
	if err != nil {
		return "", fmt.Errorf("--metrics-listen-base %q: %w", base, err)
	}
	p, err := strconv.Atoi(port)
	if err != nil || p <= 0 || p+i > 65535 {
		return "", fmt.Errorf("--metrics-listen-base %q: need a port that leaves room for every worker", base)
	}
	return net.JoinHostPort(host, strconv.Itoa(p+i)), nil
}

// localOTel are `local`'s tracing flags, handed to every worker process:
// each exports its own spans, sends traceparent and, with
// --metrics-listen-base, puts trace_id exemplars on its /metrics.
type localOTel struct {
	endpoint string
	insecure bool
	traces   bool
	metrics  bool
	interval time.Duration
}

func (o *localOTel) register(cmd *cobra.Command) {
	f := cmd.Flags()
	f.StringVar(&o.endpoint, "otel-endpoint", "", "OTLP HTTP endpoint (host:port) every worker process sends spans and metrics to")
	f.BoolVar(&o.insecure, "otel-insecure", false, "send OTLP without TLS")
	f.BoolVar(&o.traces, "otel-traces", true, "with --otel-endpoint: export journey and request spans and send W3C traceparent on requests")
	f.BoolVar(&o.metrics, "otel-metrics", true, "with --otel-endpoint: also push metrics over OTLP (false sends only spans)")
	f.DurationVar(&o.interval, "otel-interval", 5*time.Second, "OTLP metric export interval")
}

// workerArgs are the worker flags for these settings; none without an
// endpoint.
func (o *localOTel) workerArgs() []string {
	if o.endpoint == "" {
		return nil
	}
	out := []string{"--otel-endpoint", o.endpoint,
		"--otel-traces=" + strconv.FormatBool(o.traces),
		"--otel-metrics=" + strconv.FormatBool(o.metrics),
		"--otel-interval", o.interval.String()}
	if o.insecure {
		out = append(out, "--otel-insecure")
	}
	return out
}

// workerPassThrough is the worker flags that must match `local`'s own:
// the hard end is part of the plan digest, and the allowlist and load cap
// are checked on each worker.
func workerPassThrough(duration time.Duration, allows []string, allowHigh, allowLowFD, lab bool, executors int) []string {
	var out []string
	if lab {
		out = append(out, "--lab")
	}
	if duration > 0 {
		out = append(out, "--duration", duration.String())
	}
	for _, a := range allows {
		out = append(out, "--allow", a)
	}
	if allowHigh {
		out = append(out, "--allow-high-load")
	}
	if allowLowFD {
		out = append(out, "--allow-low-fd-limit")
	}
	if executors > 0 {
		out = append(out, "--executors", strconv.Itoa(executors))
	}
	return out
}

func defaultProcesses() int {
	n := max(min(runtime.NumCPU(), 8), 1)
	return n
}

func randomSecret() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("local: secret: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// scrubEnv drops credentials a worker process must not inherit.
func scrubEnv(env []string) []string {
	out := env[:0:0]
	for _, kv := range env {
		k, _, _ := strings.Cut(kv, "=")
		switch k {
		case secretEnv, tokenEnv, "TYPHON_SUBJECT":
			continue
		}
		out = append(out, kv)
	}
	return out
}

// shellQuote returns s as one POSIX shell word: bare when it holds only
// characters no shell treats specially, otherwise single-quoted, with each
// single quote inside closed, escaped with a backslash and reopened.
func shellQuote(s string) string {
	if s == "" {
		return "''"
	}
	safe := true
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("_@%+=:,./-", r)) {
			safe = false
			break
		}
	}
	if safe {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// relArgs prints scenario paths relative to the working directory, as a
// remote machine with the same layout would name them.
func relArgs(args []string) []string {
	wd, err := os.Getwd()
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = a
		if err != nil || !filepath.IsAbs(a) {
			continue
		}
		if rel, rerr := filepath.Rel(wd, a); rerr == nil && !strings.HasPrefix(rel, "..") {
			out[i] = rel
		}
	}
	return out
}

func prefixLines(w io.Writer, prefix string, r io.Reader, quiet bool) {
	if r == nil {
		return
	}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		if !quiet {
			fmt.Fprintln(w, prefix+sc.Text())
		}
	}
	_, _ = io.Copy(io.Discard, r)
}

// workerProc is one started worker process; done closes once it exited.
type workerProc struct {
	cmd  *exec.Cmd
	done chan struct{}
}

func (w *workerProc) exited() bool {
	select {
	case <-w.done:
		return true
	default:
		return false
	}
}

// stopProcs asks every worker process still running to stop (SIGTERM to
// its process group), then kills the groups of any that have not exited
// after a grace period. Each worker runs in its own process group, so this
// also reaches anything a worker started.
func stopProcs(procs []*workerProc) {
	for _, w := range procs {
		if !w.exited() {
			if err := signalGroup(w.cmd.Process, syscall.SIGTERM); err != nil {
				_ = w.cmd.Process.Signal(os.Interrupt)
			}
		}
	}
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for _, w := range procs {
		select {
		case <-w.done:
		case <-timer.C:
			for _, k := range procs {
				if !k.exited() {
					_ = signalGroup(k.cmd.Process, syscall.SIGKILL)
					_ = k.cmd.Process.Kill()
				}
			}
			return
		}
	}
}
