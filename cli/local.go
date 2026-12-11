package cli

import (
	"bufio"
	"context"
	"crypto/rand"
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
	"time"

	"github.com/spf13/cobra"

	"github.com/dipjyotimetia/pulseforge/compiler"
	"github.com/dipjyotimetia/pulseforge/controller"
	"github.com/dipjyotimetia/pulseforge/engine/run"
)

// workerExecutable is the binary `local` starts for each worker process.
// Tests point it at a binary built from this package.
var workerExecutable = os.Executable

func newLocal() *cobra.Command {
	var processes, remote, executors int
	var listen, evidenceDir, advertise string
	var maxArrivals uint64
	var allowHigh, quiet bool
	var registerTimeout, finishGrace time.Duration
	cmd := &cobra.Command{
		Use:   "local <scenario...>",
		Short: "Run a distributed test from one command: a controller and N worker processes",
		Long: `Run a distributed test without Kubernetes: one command starts a controller
in this process and --processes worker processes on this machine, shards the
plan across them, merges their evidence and exits with the fleet verdict
code (0 pass, 1 objective fail, 2 invalid, 3 tool error).

Worker processes spread the load over CPU cores and give each its own
connection pools and garbage collector, as Locust's --processes does. A
worker that dies mid-run makes the verdict invalid, as in any fleet run.

--remote adds worker slots for other machines. The controller then listens
on --listen (pick a reachable address), and prints the command each remote
machine runs; that command carries a join token good for this run only.
Remote machines need the same scenario and data files and the same
PulseForge version: the controller refuses a worker whose build or data
files differ.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if processes < 0 || remote < 0 || processes+remote < 1 {
				return &ExitError{Code: 3, Err: fmt.Errorf("local: need at least one worker (--processes or --remote)")}
			}
			if maxArrivals > run.SafetyCap && !allowHigh {
				return &ExitError{Code: 3, Err: fmt.Errorf("local: --max-arrivals %d exceeds %d; pass --allow-high-load", maxArrivals, run.SafetyCap)}
			}
			plan, diags, err := compiler.Compile(args, compiler.Options{})
			for _, d := range diags {
				fmt.Fprintln(cmd.ErrOrStderr(), d.Error())
			}
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			if listen == "" {
				listen = "127.0.0.1:0"
				if remote > 0 {
					listen = "0.0.0.0:9090"
				}
			}
			secret, err := randomSecret()
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			lis, err := net.Listen("tcp", listen)
			if err != nil {
				return &ExitError{Code: 3, Err: err}
			}
			mgr := controller.New(controller.Options{
				Dir:             evidenceDir,
				Secret:          secret,
				ExpectedWorkers: processes + remote,
				MaxArrivals:     maxArrivals,
			})
			op := controller.Identity{Role: controller.RoleOperator, Subject: "local"}
			if err := mgr.Open(op, plan); err != nil {
				_ = lis.Close()
				return &ExitError{Code: 3, Err: err}
			}
			runID := controller.PlanRunID(plan)
			errCh := make(chan error, 1)
			go func() { errCh <- mgr.Serve(lis) }()
			defer func() {
				mgr.Stop()
				_ = lis.Close()
				<-errCh
			}()

			ctx, cancel := context.WithCancel(cmd.Context())
			defer cancel()
			go func() {
				t := time.NewTicker(time.Second)
				defer t.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case now := <-t.C:
						_ = mgr.Tick(now)
					}
				}
			}()

			addr := lis.Addr().String()
			local := addr
			if host, port, err := net.SplitHostPort(addr); err == nil && (host == "0.0.0.0" || host == "::") {
				local = net.JoinHostPort("127.0.0.1", port)
			}
			errOut := cmd.ErrOrStderr()
			fmt.Fprintf(errOut, "pulseforge local: run %s, %d worker process(es)", runID, processes)
			if remote > 0 {
				fmt.Fprintf(errOut, " and %d remote slot(s)", remote)
			}
			fmt.Fprintf(errOut, "; dashboard at http://%s/\n", local)
			if remote > 0 {
				join := controller.IssueToken(secret, controller.RoleJoin, runID)
				target := advertise
				if target == "" {
					target = addr
				}
				fmt.Fprintf(errOut, "on each remote machine, from a directory with the same scenario files, run:\n  pulseforge worker --controller %s --token %s --subject <unique name> %s\n",
					target, join, strings.Join(relArgs(args), " "))
			}

			// Workers are this binary in worker mode, each with its own
			// worker token; none sees the secret.
			exe, err := workerExecutable()
			if err != nil {
				return &ExitError{Code: 3, Err: fmt.Errorf("local: find the pulseforge binary: %w", err)}
			}
			var wg sync.WaitGroup
			failed := make(chan error, processes)
			procs := make([]*workerProc, 0, processes)
			for i := 0; i < processes; i++ {
				name := fmt.Sprintf("local-%d", i+1)
				wargs := []string{"worker", "--controller", local}
				if executors > 0 {
					wargs = append(wargs, "--executors", strconv.Itoa(executors))
				}
				wargs = append(wargs, args...)
				c := exec.Command(exe, wargs...)
				c.Env = append(scrubEnv(os.Environ()), tokenEnv+"="+controller.IssueToken(secret, controller.RoleWorker, name))
				stdout, _ := c.StdoutPipe()
				stderr, _ := c.StderrPipe()
				if err := c.Start(); err != nil {
					cancel()
					stopProcs(procs)
					return &ExitError{Code: 3, Err: fmt.Errorf("local: start worker %s: %w", name, err)}
				}
				wp := &workerProc{cmd: c, done: make(chan struct{})}
				procs = append(procs, wp)
				var pipes sync.WaitGroup
				pipes.Add(2)
				go func() { defer pipes.Done(); prefixLines(errOut, "["+name+"] ", stdout, quiet) }()
				go func() { defer pipes.Done(); prefixLines(errOut, "["+name+"] ", stderr, quiet) }()
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer close(wp.done)
					pipes.Wait()
					if err := c.Wait(); err != nil && ctx.Err() == nil {
						failed <- fmt.Errorf("worker %s exited: %w", name, err)
					}
				}()
			}
			defer func() {
				stopProcs(procs)
				wg.Wait()
			}()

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
			go func() {
				for {
					select {
					case err := <-failed:
						fmt.Fprintf(errOut, "pulseforge local: %v\n", err)
						ph, _ := mgr.Phase(runID, op)
						switch ph {
						case controller.PhaseRunning, controller.PhasePaused, controller.PhaseFinalizing:
							lost.Add(1)
						default:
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
			runErr := runAuto(autoCtx, cmd, mgr, op, runID, registerTimeout, finishGrace, func() int { return int(lost.Load()) })
			if runErr != nil {
				errMu.Lock()
				werr := workerErr
				errMu.Unlock()
				if werr != nil {
					return &ExitError{Code: 3, Err: fmt.Errorf("local: %w", werr)}
				}
				return runErr
			}
			rep, ok := mgr.Report()
			if !ok {
				return &ExitError{Code: 3, Err: fmt.Errorf("local: the run ended without a verdict")}
			}
			started, completed, failedJ, interrupted, span := mgr.MergedJourneys()
			if !quiet {
				writeHuman(cmd.OutOrStdout(), run.Summary{
					ExitCode:    rep.ExitCode,
					Report:      rep,
					Dispatched:  started,
					Completed:   completed,
					Failed:      failedJ,
					Interrupted: interrupted,
					Counters:    mgr.MergedCounters(),
					Histograms:  mgr.MergedHistograms(),
					Duration:    span,
					RunID:       runID,
				})
			}
			fmt.Fprintf(errOut, "merged evidence: %s\n", filepath.Join(evidenceDir, runID, "merged"))
			if rep.ExitCode != 0 {
				return &ExitError{Code: rep.ExitCode}
			}
			return nil
		},
	}
	cmd.Flags().IntVar(&processes, "processes", 0, "worker processes on this machine (default: one per CPU core, up to 8, when --remote is 0)")
	cmd.Flags().IntVar(&remote, "remote", 0, "extra worker slots for other machines to join")
	cmd.Flags().StringVar(&listen, "listen", "", "controller listen address (default 127.0.0.1 on a free port; 0.0.0.0:9090 with --remote)")
	cmd.Flags().StringVar(&advertise, "advertise", "", "address remote workers dial, when it differs from --listen")
	cmd.Flags().StringVar(&evidenceDir, "evidence-dir", "evidence", "directory for worker uploads and the merged evidence")
	cmd.Flags().IntVar(&executors, "executors", 0, "journeys each worker may run at once (0 sizes from the scenarios' inFlight ceilings)")
	cmd.Flags().Uint64Var(&maxArrivals, "max-arrivals", 0, "per-scenario arrival budget for the whole fleet (0 keeps the 10000 default)")
	cmd.Flags().BoolVar(&allowHigh, "allow-high-load", false, "allow --max-arrivals above 10000")
	cmd.Flags().BoolVar(&quiet, "quiet", false, "do not echo worker output or print the summary")
	cmd.Flags().DurationVar(&registerTimeout, "register-timeout", 2*time.Minute, "how long to wait for every worker to register")
	cmd.Flags().DurationVar(&finishGrace, "finish-grace", time.Minute, "how long after the hard end to wait for uploads")
	cmd.PreRun = func(cmd *cobra.Command, _ []string) {
		if !cmd.Flags().Changed("processes") && remote == 0 {
			processes = defaultProcesses()
		}
	}
	return cmd
}

func defaultProcesses() int {
	n := runtime.NumCPU()
	if n > 8 {
		n = 8
	}
	if n < 1 {
		n = 1
	}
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
		case secretEnv, tokenEnv, "PULSEFORGE_SUBJECT":
			continue
		}
		out = append(out, kv)
	}
	return out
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

// stopProcs asks every worker process still running to stop, then kills
// any that has not exited after a grace period.
func stopProcs(procs []*workerProc) {
	for _, w := range procs {
		if !w.exited() {
			_ = w.cmd.Process.Signal(os.Interrupt)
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
					_ = k.cmd.Process.Kill()
				}
			}
			return
		}
	}
}
