package controller

import (
	"archive/zip"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	hdr "github.com/HdrHistogram/hdrhistogram-go"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/contracts/worker/v0/workerv0connect"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/engine/data"
	"github.com/dipjyotimetia/typhon/internal/engine/export"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/execid"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"google.golang.org/protobuf/proto"
)

// DialFunc opens a connection for RunWorker. Tests use it with a bufconn listener.
type DialFunc func(ctx context.Context, addr string) (net.Conn, error)

// WorkerConfig is what RunWorker joins a run with.
type WorkerConfig struct {
	// Addr is the controller: host:port or an http(s) URL.
	Addr string
	// Plan is the compiled plan; its digest must match the controller's.
	Plan *planv0.Plan
	// Token is a worker token, or a join token with InstanceID.
	Token string
	// InstanceID, when set, is the id the worker registers as instead of
	// the token's subject. A join token names no worker, so it needs one;
	// a pod name is a good choice because a replacement pod gets a new one.
	InstanceID string
	// EngineVersion is reported at Register, so the controller can refuse
	// a fleet that mixes builds. The CLI passes its release version.
	EngineVersion string
	// Resources is reported at Register; nil reports none.
	Resources *workerv0.WorkerResources
	// TLS dials the controller over TLS (HTTP/2) instead of plaintext h2c.
	// Build it with ClientTLS.
	TLS *tls.Config
	// ExecutionID, when set, is the strict execution this worker joins: it
	// is the run id the worker registers, uploads and labels its evidence
	// with, instead of the plan name. It must match the controller's.
	ExecutionID string
	// Dial, when set, replaces the plain TCP dial.
	Dial DialFunc
	// Tune is applied to the engine config after the controller's binding
	// is filled in, for local settings such as the executor pool or a
	// metrics listener. It also runs once on an empty config first, so the
	// data digest reads the data directory it names.
	Tune func(*run.Config)
	// Exec runs the shard; nil runs run.Execute.
	Exec ExecFunc
	// SharedUploadDir is where this worker mounts the controller's shared
	// upload volume. When it is the directory the controller advertises
	// (RunBinding.shared_upload_dir), the worker writes its bundle there
	// and uploads its file:// URI instead of the bytes.
	SharedUploadDir string
	// Spare makes this worker a standby (N+k): while every slot is held
	// by a live worker it keeps retrying Register, every second or so,
	// until the run reaches its hard end, instead of giving up after two
	// minutes. When a slot fails over (its holder's lease lapsed) the
	// spare is the next to register and takes it over, already started
	// and with its plan compiled. A spare that never got a slot returns
	// ErrSpareUnused once the controller says the run is past its hard
	// end. A spare that does get a slot runs exactly as any worker; the
	// controller judges its takeover as any failover (ADR-024).
	Spare bool
}

// ErrSpareUnused is RunWorker's answer for a spare worker (WorkerConfig.
// Spare) that never got a slot: the run ended without needing it.
var ErrSpareUnused = errors.New("controller: spare worker was not needed; the run ended")

// spareRegisterRetry is a spare's Register policy: short backoff, so a
// freed slot is taken within about a second, and no time bound of its own
// (the controller ends it when the run reaches its hard end).
var spareRegisterRetry = retryPolicy{giveUpAfter: 1 << 62, first: 250 * time.Millisecond, growBelow: time.Second, quiet: true}

// ExecFunc runs one worker shard. A nil exec in RunWorker calls run.Execute.
type ExecFunc func(context.Context, run.Config) (run.Summary, error)

// retryPolicy is how a worker retries a call that failed in transit: it
// waits a jittered backoff that starts at first and doubles while it is
// under growBelow, and gives up once giveUpAfter has passed.
type retryPolicy struct {
	giveUpAfter time.Duration
	first       time.Duration
	growBelow   time.Duration
	// quiet logs each retry at debug, not info: a spare retries for the
	// whole run.
	quiet bool
}

// next is the backoff after b.
func (p retryPolicy) next(b time.Duration) time.Duration {
	if b < p.growBelow {
		return 2 * b
	}
	return b
}

// workerRetries are RunWorker's retry policies.
type workerRetries struct {
	// register bounds how long a worker keeps retrying Register while
	// the controller is not up yet (Unavailable) or every slot is held by
	// a live worker (ResourceExhausted). A replacement worker waits here
	// until the dead holder's lease lapses and its slot frees up.
	register retryPolicy
	// upload bounds how long a worker retries an evidence upload that
	// failed in transit. The controller accepts the upload only while the
	// lease is live, so retrying past it is pointless.
	upload retryPolicy
	// session bounds how long a worker keeps reopening a broken Session
	// stream. The lease lapses after its TTL without heartbeats, and the
	// controller then fails the slot over, so retrying far past that only
	// delays the error.
	session retryPolicy
}

// defaultAutonomousUploadWindow is how long an autonomous worker keeps
// trying to upload after the hard end and graceful stop when the
// controller names no window.
const defaultAutonomousUploadWindow = 10 * time.Minute

// uploadGiveUp bounds one worker's upload, queueing included.
const uploadGiveUp = 30 * time.Minute

func defaultWorkerRetries() workerRetries {
	return workerRetries{
		register: retryPolicy{giveUpAfter: 2 * time.Minute, first: 250 * time.Millisecond, growBelow: 5 * time.Second},
		// A large fleet's uploads queue at the controller (it admits a
		// few at a time) after the hard end; a worker at the back of the
		// queue must keep its place, not give up after a minute and leave
		// a missing upload. The lease bounds it in practice: the worker
		// keeps heartbeating while it uploads, and once the controller
		// finishes the run it stops renewing and refuses the upload.
		upload:  retryPolicy{giveUpAfter: uploadGiveUp, first: 250 * time.Millisecond, growBelow: 4 * time.Second},
		session: retryPolicy{giveUpAfter: 2 * time.Minute, first: 100 * time.Millisecond, growBelow: 2 * time.Second},
	}
}

// RunWorker dials cfg.Addr, registers, heartbeats until StartScenario,
// runs cfg.Exec, and uploads a zip of the evidence directory.
// It speaks ConnectRPC over HTTP/2 (h2c in plaintext, HTTP/2 over TLS with
// cfg.TLS).
// A Session stream that breaks is reopened with the same worker id, so a
// network blip does not cost the worker its Stop, Pause or Abort frames.
// Shard id, shard count, and the scenario filter come from the register
// binding. HardEnd is the plan deadline with no extra cap.
// The logger in ctx (logging.NewContext) receives the worker's lifecycle
// events with component=worker, run_id and worker_id; the token never
// appears in them.
func RunWorker(ctx context.Context, cfg WorkerConfig) error {
	if ctx == nil {
		ctx = context.Background()
	}
	addr, plan, token, resources, exec := cfg.Addr, cfg.Plan, cfg.Token, cfg.Resources, cfg.Exec
	if plan == nil {
		return fmt.Errorf("controller: nil plan")
	}
	if exec == nil {
		exec = run.Execute
	}
	if err := checkControllerScheme(addr, cfg.TLS != nil); err != nil {
		return err
	}
	client, closeIdle := newWorkerClient(addr, cfg.TLS, cfg.Dial)
	defer closeIdle()

	subject := "worker"
	if sub := TokenWorkerID(token); sub != "" {
		// A token with an expiry carries subject|run|expiry; the worker
		// id is the subject alone.
		subject = sub
	}
	if cfg.InstanceID != "" {
		subject = cfg.InstanceID
	}
	runID := planRunID(plan)
	if r := TokenRun(token); r != "" && cfg.ExecutionID == "" {
		// A run-scoped token names the run: a multi-run controller may
		// host two runs of one plan, so the run id is not always the plan
		// name. A single-run controller scopes its tokens to the plan
		// name, so nothing changes there.
		runID = r
	}
	if cfg.ExecutionID != "" {
		if err := execid.Check(cfg.ExecutionID); err != nil {
			return fmt.Errorf("controller: %w", err)
		}
		runID = cfg.ExecutionID
	}
	baseLog := logging.FromContext(ctx).With(logging.KeyComponent, logging.ComponentWorker, logging.KeyRunID, runID)
	log := baseLog.With(logging.KeyWorkerID, subject)
	ctx = logging.NewContext(ctx, log)
	sum, err := canonical.Digest(plan)
	if err != nil {
		return fmt.Errorf("controller: plan digest: %w", err)
	}
	// The local options name the data directory; the data digest reads
	// the same files the engine will.
	var probe run.Config
	tune := cfg.Tune
	if tune != nil {
		tune(&probe)
	}
	dataSum, err := data.Digest(plan, probe.BaseDir)
	if err != nil {
		return fmt.Errorf("controller: data digest: %w", err)
	}
	auth := http.Header{}
	auth.Set("Authorization", "Bearer "+token)
	retries := defaultWorkerRetries()
	if cfg.Spare {
		retries.register = spareRegisterRetry
		logging.Event(log, slog.LevelInfo, evSpareWaiting, "spare worker: registering, and waiting for a free slot until the run ends")
	}
	logging.Event(log, slog.LevelDebug, evWorkerRegistering, "registering with the controller",
		slog.String("controller", redactURL(controllerURL(addr, cfg.TLS != nil))))
	reg, err := registerWithRetry(ctx, client, auth, retries.register, &workerv0.RegisterRequest{
		RunId:             runID,
		WorkerInstanceId:  subject,
		PlanContentDigest: append([]byte(nil), sum[:]...),
		EngineVersion:     cfg.EngineVersion,
		DataDigest:        dataSum,
		Resources:         resources,
		// RunWorker applies StartScenario.binding (quorum starts).
		AcceptsStartBinding: true,
	})
	if err != nil {
		if cfg.Spare && runEnded(err) {
			logging.Event(log, slog.LevelInfo, evSpareUnused, "spare worker not needed; the run ended", slog.String("reason", err.Error()))
			return ErrSpareUnused
		}
		return fmt.Errorf("controller: register: %w", err)
	}
	sessHeader := auth.Clone()
	if t := reg.GetSessionToken(); t != "" {
		// Registered with a join token: the rest of the run uses the
		// worker token the controller minted for this instance.
		sessHeader.Set("Authorization", "Bearer "+t)
	}
	sessHeader.Set("Worker-Id", reg.GetWorkerId())

	interval := time.Duration(reg.GetBinding().GetHeartbeatIntervalNano())
	if interval <= 0 {
		interval = defaultHeartbeat
	}
	if id := reg.GetWorkerId(); id != "" && id != subject {
		log = baseLog.With(logging.KeyWorkerID, id)
		ctx = logging.NewContext(ctx, log)
	}
	logging.Event(log, slog.LevelInfo, evWorkerRegistered, "registered with the controller",
		scenariosAttr(reg.GetBinding().GetScenarioIndices()),
		slog.Uint64("shard", uint64(reg.GetBinding().GetShardId())),
		slog.Uint64("shard_count", uint64(reg.GetBinding().GetShardCount())),
		slog.Uint64("fence", reg.GetFencingToken()),
		logging.Millis("heartbeat_ms", interval),
		slog.Time("lease_expiry", time.Unix(0, reg.GetLeaseExpiryUnixNano())),
		slog.Bool("join", reg.GetSessionToken() != ""),
	)
	ctl := newRunControl()
	ctl.log = log
	sess := &workerSession{
		log:        log,
		client:     client,
		header:     sessHeader,
		interval:   interval,
		retry:      retries.session,
		ctl:        ctl,
		done:       make(chan struct{}),
		clockReady: make(chan struct{}),
		live:       export.NewRegistry(runID, reg.GetWorkerId()),
		cpu:        export.NewCPUSampler(),
	}
	sess.setLease(reg.GetLeaseExpiryUnixNano())
	sessCtx, sessCancel := context.WithCancel(ctx)
	go sess.run(sessCtx)
	defer func() {
		sessCancel()
		<-sess.done
	}()

	strict := cfg.ExecutionID != ""
	if reg.GetPrepareBeforeStart() != strict {
		return errors.New("controller: worker and controller disagree on prepared start; use the same pinned build")
	}
	// Refuse before the fleet starts rather than after it: a share that
	// cannot fit under this process's open-files limit would fail at
	// Execute after the Start and leave the share unmeasured. Workers
	// still connected decide the start; this one leaves now. (A strict
	// worker refuses the same way during preparation, before the barrier.)
	if err := preflightShare(plan, reg.GetBinding(), tune); err != nil {
		logging.Event(log, slog.LevelError, evWorkerPreflight, "refused before the start: this worker's share does not fit its resources", slog.String("error", err.Error()))
		return fmt.Errorf("controller: %w", err)
	}
	maxArrivals := reg.GetPreparationMaxArrivals()
	var start *workerv0.StartScenario
	if !strict {
		start, err = sess.awaitStart(ctx)
		if err != nil {
			return err
		}
		maxArrivals = start.GetMaxArrivals()
	}

	outDir, err := os.MkdirTemp("", "typhon-worker-*")
	if err != nil {
		return fmt.Errorf("controller: temp dir: %w", err)
	}
	defer os.RemoveAll(outDir)
	binding := startBinding(reg.GetBinding(), start)
	// A quorum start re-shards the plan over the workers that came, so
	// this worker's share may be larger than the one checked at Register:
	// check it again before any load. Refusing now loses this slot (the
	// controller reports it, or a spare takes it) instead of failing
	// requests against the target for the generator's own limit.
	if start.GetBinding() != nil {
		if err := preflightShare(plan, binding, tune); err != nil {
			logging.Event(log, slog.LevelError, evWorkerPreflight, "refused at the start: this worker's re-sharded share does not fit its resources", slog.String("error", err.Error()))
			return fmt.Errorf("controller: re-sharded share: %w", err)
		}
	}
	shardID := binding.GetShardId()
	shardCount := binding.GetShardCount()
	if shardCount == 0 {
		shardCount = 1
	}
	scenarios := append([]uint32(nil), binding.GetScenarioIndices()...)
	hard := hardEndDuration(plan)
	// execCtx ends the load. When this worker may no longer generate load
	// its cause is a *leaseLostError: the session gave up, or the lease
	// ran out without a renewal (a network partition). The controller
	// fails the slot over soon after expiry, so a worker that kept going
	// would double the load on the target.
	execCtx, execCancel := context.WithCancelCause(ctx)
	watchDone := make(chan struct{})
	defer func() {
		execCancel(nil)
		<-watchDone
	}()
	go func() {
		defer close(watchDone)
		tick := time.NewTicker(leaseCheckEvery(interval))
		defer tick.Stop()
		for {
			select {
			case <-ctl.stopped:
				execCancel(nil)
				return
			case <-sess.done:
				reason := sess.err
				if reason == nil {
					reason = errors.New("session ended")
				}
				execCancel(&leaseLostError{reason: reason})
				return
			case <-execCtx.Done():
				return
			case now := <-tick.C:
				if sess.leaseExpired(now) && !sess.autonomous(now) {
					execCancel(&leaseLostError{reason: errors.New("lease expired without renewal")})
					return
				}
			}
		}
	}()
	// In strict mode, preparation and the barrier run under the lease
	// watcher. A silent controller cannot leave prepared adapters open
	// forever, even if the connection still renews its lease.
	var window run.StartWindow
	if strict {
		hard = time.Duration(reg.GetPreparationDurationNano())
		if hard <= 0 {
			return errors.New("controller: missing preparation duration")
		}
	} else {
		// The window is fixed now so the arrival budget and the deadline
		// are sized from it; the wait for the start happens after setup
		// (AwaitStart below), so data loading and adapter start-up use the
		// start lead rather than eat into the load window.
		sess.waitClock(ctx, 3*interval)
		if err := execCtx.Err(); err != nil {
			return context.Cause(execCtx)
		}
		window = sess.startWindow(start)
	}
	dataID, dataCount := dataShard(binding)
	rc := run.Config{
		Plan:           plan,
		ShardID:        shardID,
		ShardCount:     shardCount,
		VUShardID:      binding.GetVuShardId(),
		VUShardCount:   binding.GetVuShardCount(),
		DataShardID:    dataID,
		DataShardCount: dataCount,
		Scenarios:      scenarios,
		OutDir:         outDir,
		MaxArrivals:    maxArrivals,
		AllowHighLoad:  maxArrivals > 0,
		HardEnd:        hard,
		HardEndUnix:    window.HardEndUnixNano,
		// The hard end stops new arrivals; journeys in flight then get the
		// plan's graceful stop, which the controller waits out before it
		// expects uploads.
		GraceAfterHardEnd: true,
		// A worker that starts late (a replacement after failover) picks
		// the profile up where the fleet is now, instead of replaying it
		// from the first stage.
		StartUnixNano: window.StartUnixNano,
		Pause:         ctl.paused.Load,
		RunID:         runID,
	}
	// The run feeds the session's registry, so heartbeats report its
	// in-flight ops and /metrics carries this worker's id.
	rc.Observe.Registry = sess.live
	rc.Observe.WorkerID = reg.GetWorkerId()
	// Live load rides on the heartbeat for the controller's dashboard.
	rc.OnProgress = sess.noteProgress
	// Per-step live latency only when the controller asks for it.
	sess.stepLimit.Store(int32(min(reg.GetBinding().GetLiveStepLimit(), maxLiveStepLimit)))
	rc.LiveStepLatency = sess.stepLimit.Load() > 0
	if tune != nil {
		tune(&rc)
	}
	var activated bool
	if !strict {
		rc.AwaitStart = func(ctx context.Context) (run.StartWindow, error) {
			window, err := sess.waitWindow(ctx, start, false)
			if err == nil {
				sess.grantAutonomy(reg, window, run.PlanGracefulStop(plan))
			}
			return window, err
		}
	}
	if strict {
		// The clock for setup is independent of the measured load window.
		// An operator running without --auto gets the same upper bound.
		preparation := time.AfterFunc(defaultPreparationTimeout, func() {
			execCancel(errors.New("prepared start timed out"))
		})
		defer preparation.Stop()
		rc.AwaitStart = func(ctx context.Context) (run.StartWindow, error) {
			// Re-read input identity after setup, before announcing readiness.
			// The deployment still owns keeping input mounts immutable.
			got, err := data.Digest(plan, rc.BaseDir)
			if err != nil || !bytes.Equal(got, dataSum) {
				return run.StartWindow{}, errors.New("controller: input files changed during preparation or could not be rechecked")
			}
			sess.waitClock(ctx, 3*interval)
			if _, _, ok := sess.clock.best(); !ok {
				return run.StartWindow{}, errors.New("controller: cannot prepare a worker without a clock sample")
			}
			if err := ctx.Err(); err != nil {
				return run.StartWindow{}, err
			}
			sess.preparedFence.Store(reg.GetFencingToken())
			start, err := sess.awaitStart(ctx)
			if err != nil {
				return run.StartWindow{}, err
			}
			if start.GetMaxArrivals() != maxArrivals || time.Duration(start.GetHardEndUnixNano()-start.GetScheduledStartUnixNano()) != hard {
				return run.StartWindow{}, errors.New("controller: Start differs from the prepared budget or duration")
			}
			window, err := sess.waitWindow(ctx, start, true)
			if err == nil {
				preparation.Stop()
				activated = true
				sess.grantAutonomy(reg, window, run.PlanGracefulStop(plan))
			}
			return window, err
		}
	}
	execStart := time.Now()
	summary, err := exec(execCtx, rc)
	if lost, ok := errors.AsType[*leaseLostError](context.Cause(execCtx)); ok {
		logging.Event(log, slog.LevelError, evWorkerLeaseLost, "lease lost during the run; load stopped and evidence not uploaded",
			slog.String("reason", lost.reason.Error()))
		return fmt.Errorf("controller: lease lost during the run; load stopped and evidence not uploaded: %w", lost.reason)
	}
	if err != nil {
		return fmt.Errorf("controller: execute: %w", err)
	}
	if strict && !activated {
		return errors.New("controller: executor returned without a prepared start")
	}
	logging.Event(log, slog.LevelInfo, evWorkerShardDone, "shard finished",
		sinceMs("duration_ms", execStart),
		slog.Int("exit_code", summary.ExitCode),
	)
	bundleDir := summary.BundleDir
	if bundleDir == "" {
		bundleDir = outDir
	}
	zipped, err := zipDir(bundleDir)
	if err != nil {
		return fmt.Errorf("controller: zip bundle: %w", err)
	}
	limit := int(binding.GetMaxUploadBytes())
	if limit <= 0 {
		limit = DefaultMaxUploadBytes
	}
	if len(zipped) > limit {
		return fmt.Errorf("controller: evidence bundle is %d bytes, over the controller's %d byte upload limit", len(zipped), limit)
	}
	req := &workerv0.UploadEvidenceRequest{
		RunId:        binding.GetRunId(),
		WorkerId:     reg.GetWorkerId(),
		FencingToken: reg.GetFencingToken(),
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{
			BundleBytes: zipped,
		},
	}
	mode := "bytes"
	if uri, sum, ok := writeSharedBundle(log, cfg.SharedUploadDir, binding.GetSharedUploadDir(), runID, reg.GetWorkerId(), zipped); ok {
		req.Payload = &workerv0.UploadEvidenceRequest_BundleUri{BundleUri: uri}
		req.BundleSha256 = sum
		mode = "file"
	} else if binding.GetUploadStream() {
		mode = "stream"
	}
	upStart := time.Now()
	// A first SIGINT/SIGTERM cancels ctx, but the engine has still written
	// the shard's (interrupted) evidence: upload it anyway, bounded by the
	// upload policy and, inside uploadWithRetry, by the lease. A second
	// signal kills the process.
	upCtx, upCancel := context.WithTimeout(context.WithoutCancel(ctx), retries.upload.giveUpAfter)
	defer upCancel()
	up, err := uploadWithRetry(upCtx, client, sessHeader, retries.upload, req, mode == "stream", sess)
	if uri := req.GetBundleUri(); uri != "" {
		// The controller has read it (or never will); it keeps its own copy.
		if u, perr := url.Parse(uri); perr == nil {
			_ = os.Remove(u.Path)
		}
	}
	if err != nil {
		return fmt.Errorf("controller: upload: %w", err)
	}
	if up == nil || !up.GetAccepted() {
		reason := ""
		if up != nil {
			reason = up.GetRejectionReason()
		}
		logging.Event(log, slog.LevelError, evUploadRejected, "evidence upload rejected", slog.String("reason", reason))
		return fmt.Errorf("controller: evidence rejected: %s", reason)
	}
	logging.Event(log, slog.LevelInfo, evUploadSent, "evidence uploaded",
		slog.Int("bytes", len(zipped)),
		slog.String("mode", mode),
		sinceMs("duration_ms", upStart),
	)
	// /metrics keeps serving through --metrics-linger so a scraper gets
	// the shard's final values; the evidence is already uploaded.
	if summary.MetricsDone != nil {
		select {
		case <-summary.MetricsDone:
		case <-ctx.Done():
		}
	}
	return nil
}

// dataShard is the shard the worker's engine partitions the plan's data
// rows by: the binding's fleet-wide data shard, or shard_id and
// shard_count from a controller that does not send one.
// A prepared worker will give up if no matching Start arrives. A
// controller running --auto generally sends Abort before this bound.
const defaultPreparationTimeout = 5 * time.Minute

func (s *workerSession) awaitStart(ctx context.Context) (*workerv0.StartScenario, error) {
	select {
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	case <-s.done:
		if s.err != nil {
			return nil, fmt.Errorf("controller: session: %w", s.err)
		}
		return nil, errors.New("controller: session ended before start")
	case <-s.ctl.stopped:
		return nil, errors.New("controller: worker stopped before start")
	case <-s.ctl.started:
		return s.ctl.startCommand(), nil
	}
}

// startWindow is start's window in the local clock, at the current
// clock offset estimate.
func (s *workerSession) startWindow(start *workerv0.StartScenario) run.StartWindow {
	offset := s.clock.offset()
	return run.StartWindow{
		StartUnixNano:   toLocalClock(start.GetScheduledStartUnixNano(), offset),
		HardEndUnixNano: toLocalClock(start.GetHardEndUnixNano(), offset),
	}
}

func (s *workerSession) waitWindow(ctx context.Context, start *workerv0.StartScenario, prepared bool) (run.StartWindow, error) {
	if err := ctx.Err(); err != nil {
		return run.StartWindow{}, context.Cause(ctx)
	}
	offset := s.clock.offset()
	window := s.startWindow(start)
	if prepared && window.StartUnixNano <= time.Now().UnixNano() {
		return run.StartWindow{}, errors.New("controller: strict Start arrived after the scheduled barrier")
	}
	wait := startDelay(window.StartUnixNano, time.Now())
	logging.Event(s.logger(), slog.LevelInfo, evWorkerStart, "start received",
		logging.Millis("start_wait_ms", wait),
		slog.Time("scheduled_start", time.Unix(0, start.GetScheduledStartUnixNano())),
		slog.Time("hard_end", time.Unix(0, start.GetHardEndUnixNano())),
		slog.Uint64("max_arrivals", start.GetMaxArrivals()),
	)
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-s.ctl.stopped:
			return run.StartWindow{}, errors.New("controller: worker stopped before start")
		case <-ctx.Done():
			return run.StartWindow{}, context.Cause(ctx)
		}
	}
	logging.Event(s.logger(), slog.LevelInfo, evWorkerShardStart, "shard starting",
		logging.Millis("start_wait_ms", wait), logging.Millis("clock_offset_ms", offset))
	return window, nil
}

// startBinding is the binding the worker runs: the register binding, with
// its scenario filter and shards replaced by those StartScenario carries
// after a quorum start re-sharded the plan.
// preflightShare runs the engine's resource preflight (run.Preflight) on
// the share binding gives this worker, with the operator's tuning.
func preflightShare(plan *planv0.Plan, binding *workerv0.RunBinding, tune func(*run.Config)) error {
	rc := run.Config{
		Plan:         plan,
		ShardID:      binding.GetShardId(),
		ShardCount:   max(binding.GetShardCount(), 1),
		VUShardID:    binding.GetVuShardId(),
		VUShardCount: binding.GetVuShardCount(),
		Scenarios:    append([]uint32(nil), binding.GetScenarioIndices()...),
	}
	if tune != nil {
		tune(&rc)
	}
	// Warnings are Execute's to print, once.
	rc.Status = nil
	return run.Preflight(rc)
}

func startBinding(reg *workerv0.RunBinding, start *workerv0.StartScenario) *workerv0.RunBinding {
	sb := start.GetBinding()
	if sb == nil {
		return reg
	}
	out := &workerv0.RunBinding{}
	if reg != nil {
		out = proto.CloneOf(reg)
	}
	out.ScenarioIndex = sb.GetScenarioIndex()
	out.ShardId, out.ShardCount = sb.GetShardId(), sb.GetShardCount()
	out.ScenarioIndices = append([]uint32(nil), sb.GetScenarioIndices()...)
	out.VuShardId, out.VuShardCount = sb.GetVuShardId(), sb.GetVuShardCount()
	out.DataShardId, out.DataShardCount = sb.GetDataShardId(), sb.GetDataShardCount()
	return out
}

func dataShard(b *workerv0.RunBinding) (id, count uint32) {
	if b.GetDataShardCount() > 0 {
		return b.GetDataShardId(), b.GetDataShardCount()
	}
	return b.GetShardId(), b.GetShardCount()
}

// newWorkerClient builds the worker's ConnectRPC client. Session is a bidi
// stream, which needs HTTP/2: prior-knowledge h2c in plaintext, or HTTP/2
// negotiated over TLS. HTTP/2 pings find a dead connection so a broken
// stream errors out and the session reconnects.
func newWorkerClient(addr string, tlsCfg *tls.Config, dial DialFunc) (workerv0connect.WorkerControlClient, func()) {
	tr := &http.Transport{
		Proxy:               nil,
		ForceAttemptHTTP2:   true,
		TLSHandshakeTimeout: 10 * time.Second,
		HTTP2: &http.HTTP2Config{
			SendPingTimeout: 10 * time.Second,
			PingTimeout:     5 * time.Second,
		},
		Protocols: new(http.Protocols),
	}
	if tlsCfg != nil {
		tr.TLSClientConfig = tlsCfg.Clone()
		tr.Protocols.SetHTTP2(true)
	} else {
		tr.Protocols.SetUnencryptedHTTP2(true)
	}
	if dial != nil {
		tr.DialContext = func(ctx context.Context, _, addr string) (net.Conn, error) { return dial(ctx, addr) }
	} else {
		d := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
		tr.DialContext = d.DialContext
	}
	httpClient := &http.Client{Transport: tr}
	if tlsCfg != nil {
		// net/http sends an http:// request in plaintext whatever
		// Protocols says; with TLS configured that would leak the token.
		httpClient.Transport = httpsOnly{tr}
	}
	base := controllerURL(addr, tlsCfg != nil)
	client := workerv0connect.NewWorkerControlClient(connect.NewClient(connecthttp.NewTransport(httpClient, base)))
	return client, tr.CloseIdleConnections
}

// httpsOnly refuses any request that would not go over TLS.
type httpsOnly struct{ next http.RoundTripper }

func (t httpsOnly) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme != "https" {
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return nil, fmt.Errorf("controller: TLS is configured but the request is %s://, not https://", r.URL.Scheme)
	}
	return t.next.RoundTrip(r)
}

// checkControllerScheme refuses an explicit http:// controller URL when
// TLS is configured: the worker's token would cross the network in
// cleartext.
func checkControllerScheme(addr string, tlsOn bool) error {
	if tlsOn && strings.HasPrefix(controllerURL(addr, true), "http://") {
		return fmt.Errorf("controller: --controller %s is http:// but TLS is configured; use https:// (or drop the TLS flags for a plaintext controller)", redactURL(addr))
	}
	return nil
}

// controllerURL turns the --controller address into a base URL. Bare
// host:port gets http or https by whether TLS is on; gRPC-style
// passthrough:/// and dns:/// prefixes are accepted for old configs.
func controllerURL(addr string, tlsOn bool) string {
	for _, p := range []string{"passthrough:///", "dns:///", "dns:"} {
		addr = strings.TrimPrefix(addr, p)
	}
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return strings.TrimSuffix(addr, "/")
	}
	if tlsOn {
		return "https://" + addr
	}
	return "http://" + addr
}

// redactURL drops any user info from a controller URL before it is logged.
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.User == nil {
		return raw
	}
	u.User = nil
	return u.String()
}

func withHeader(ctx context.Context, h http.Header) context.Context {
	ctx, info := connect.NewClientContext(ctx)
	for k, vs := range h {
		for _, v := range vs {
			info.RequestHeader().Add(k, v)
		}
	}
	return ctx
}

// toLocalClock moves a controller wall-clock instant onto this host's
// clock, given offset = controller minus worker. Zero stays zero.
func toLocalClock(unixNano int64, offset time.Duration) int64 {
	if unixNano <= 0 {
		return unixNano
	}
	return unixNano - int64(offset)
}

// workerSession keeps a Session stream open for the life of the worker:
// it heartbeats, folds acknowledgements into the clock estimate, applies
// commands and acknowledged run state to ctl, and reopens the stream when
// it breaks.
// done closes when it gives up or ctx ends; err says why.
type workerSession struct {
	// log receives session events; nil logs nothing.
	log      *slog.Logger
	client   workerv0connect.WorkerControlClient
	header   http.Header
	interval time.Duration
	// retry is how the session reopens a broken stream.
	retry retryPolicy
	ctl   *runControl
	clock clockEstimator
	done  chan struct{}
	err   error
	// reconnects counts streams opened after the first.
	reconnects atomic.Int64
	// leaseUnix is the lease expiry on the controller's clock, from the
	// register response and then every acknowledgement.
	leaseUnix atomic.Int64
	// clockReady closes on the first clock sample.
	clockOnce  sync.Once
	clockReady chan struct{}
	// A nonzero fence means the engine finished prepared setup.
	preparedFence atomic.Uint64
	// live is the run's metric registry (in-flight ops for heartbeats);
	// cpu measures process CPU between heartbeats.
	live *export.Registry
	cpu  *export.CPUSampler
	// progress is the run's latest live progress, sent with heartbeats.
	progress atomic.Pointer[workerv0.ProgressUpdate]
	// pendingMu guards pending: the latency of the windows not yet sent,
	// merged, so each op reaches the controller's live percentiles once
	// even when two progress windows fall between heartbeats.
	pendingMu sync.Mutex
	pending   *hdr.Histogram
	// pendingSteps is the per-step latency not yet sent, by metric id, in
	// live buckets; stepLimit how many steps one heartbeat may carry
	// (RunBinding.live_step_limit).
	pendingSteps map[uint32]map[int]uint64
	stepLimit    atomic.Int32
	// autonomousUntil and persistUntil are local Unix nanoseconds, zero
	// unless the controller granted autonomy (RegisterResponse.
	// autonomous_until_hard_end) and the run started: until
	// autonomousUntil (the hard end) a lapsed lease or an unreachable
	// controller does not stop the load, and until persistUntil the
	// session keeps reconnecting and the upload keeps retrying, so a
	// restarted controller can resume the run.
	autonomousUntil atomic.Int64
	persistUntil    atomic.Int64
}

// autonomous reports whether a lapsed lease may not stop the load at now.
func (s *workerSession) autonomous(now time.Time) bool {
	u := s.autonomousUntil.Load()
	return u > 0 && now.UnixNano() < u
}

// persisting reports whether the session and the upload keep trying to
// reach the controller at now, whatever their own retry budgets say.
func (s *workerSession) persisting(now time.Time) bool {
	u := s.persistUntil.Load()
	return u > 0 && now.UnixNano() < u
}

// grantAutonomy arms autonomy for a run window when reg grants it.
func (s *workerSession) grantAutonomy(reg *workerv0.RegisterResponse, window run.StartWindow, grace time.Duration) {
	if !reg.GetAutonomousUntilHardEnd() || window.HardEndUnixNano <= 0 {
		return
	}
	upload := time.Duration(reg.GetAutonomousUploadWindowNano())
	if upload <= 0 {
		upload = defaultAutonomousUploadWindow
	}
	s.persistUntil.Store(window.HardEndUnixNano + int64(grace+upload))
	s.autonomousUntil.Store(window.HardEndUnixNano)
	logging.Event(s.logger(), slog.LevelInfo, evWorkerAutonomous, "autonomous until the hard end: a controller outage does not stop the load",
		slog.Time("hard_end", time.Unix(0, window.HardEndUnixNano)), logging.Millis("upload_window_ms", upload))
}

func (s *workerSession) logger() *slog.Logger { return logging.OrDiscard(s.log) }

// noteProgress keeps the run's latest progress for the next heartbeat.
func (s *workerSession) noteProgress(p run.Progress) {
	s.progress.Store(progressUpdate(p))
	if h := p.WindowLatency; h != nil && h.TotalCount() > 0 {
		s.pendingMu.Lock()
		if s.pending == nil {
			s.pending = h
		} else {
			s.pending.Merge(h)
		}
		s.pendingMu.Unlock()
	}
	if len(p.StepLatency) > 0 {
		s.pendingMu.Lock()
		if s.pendingSteps == nil {
			s.pendingSteps = p.StepLatency
		} else {
			for id, b := range p.StepLatency {
				dst := s.pendingSteps[id]
				if dst == nil {
					s.pendingSteps[id] = b
					continue
				}
				for k, v := range b {
					dst[k] += v
				}
			}
		}
		s.pendingMu.Unlock()
	}
}

// takeStepLatency returns the per-step latency not yet sent, at most
// stepLimit steps (those with the most ops), and how many steps were left
// out, and clears it. A step left out is dropped, not carried over: the
// next heartbeat says by step_latency_omitted that steps were missing.
func (s *workerSession) takeStepLatency() ([]*workerv0.StepLatency, uint32) {
	s.pendingMu.Lock()
	steps := s.pendingSteps
	s.pendingSteps = nil
	s.pendingMu.Unlock()
	limit := int(s.stepLimit.Load())
	if len(steps) == 0 || limit <= 0 {
		return nil, 0
	}
	type entry struct {
		id    uint32
		total uint64
	}
	all := make([]entry, 0, len(steps))
	for id, b := range steps {
		var n uint64
		for _, v := range b {
			n += v
		}
		if n > 0 {
			all = append(all, entry{id, n})
		}
	}
	slices.SortFunc(all, func(a, b entry) int {
		if a.total != b.total {
			return cmp.Compare(b.total, a.total)
		}
		return cmp.Compare(a.id, b.id)
	})
	omitted := 0
	if len(all) > limit {
		omitted = len(all) - limit
		all = all[:limit]
	}
	out := make([]*workerv0.StepLatency, 0, len(all))
	for _, e := range all {
		out = append(out, &workerv0.StepLatency{MetricId: e.id, Latency: encodeBuckets(steps[e.id])})
	}
	return out, uint32(omitted)
}

// takeLatency returns the latency not yet sent, encoded, and clears it.
func (s *workerSession) takeLatency() *workerv0.LatencyBuckets {
	s.pendingMu.Lock()
	h := s.pending
	s.pending = nil
	s.pendingMu.Unlock()
	return encodeLatency(h)
}

func (s *workerSession) setLease(controllerUnixNano int64) {
	if controllerUnixNano > 0 {
		s.leaseUnix.Store(controllerUnixNano)
	}
}

// leaseExpired reports whether the lease may have run out on this host's
// clock. The controller refuses renewal from the expiry on and fails the
// slot over soon after, so the worker must not keep generating load past
// it. The measured offset is only good to half its round trip, so the
// worker stops that much early rather than trust the estimate to the
// nanosecond.
func (s *workerSession) leaseExpired(now time.Time) bool {
	exp := s.leaseUnix.Load()
	if exp <= 0 {
		return false
	}
	off, rtt, _ := s.clock.best()
	return now.UnixNano() >= toLocalClock(exp, off)-int64(rtt/2)
}

// waitClock waits up to limit for the first clock sample.
func (s *workerSession) waitClock(ctx context.Context, limit time.Duration) {
	if _, _, ok := s.clock.best(); ok || s.clockReady == nil {
		return
	}
	t := time.NewTimer(limit)
	defer t.Stop()
	select {
	case <-s.clockReady:
	case <-s.done:
	case <-ctx.Done():
	case <-t.C:
	}
}

// leaseLostError is the cause RunWorker's load context is cancelled with
// when the worker may no longer generate load; reason says why.
type leaseLostError struct{ reason error }

func (e *leaseLostError) Error() string { return "lease lost: " + e.reason.Error() }
func (e *leaseLostError) Unwrap() error { return e.reason }

// leaseCheckEvery is how often the worker compares its lease with the
// clock: a quarter heartbeat, at least 50ms.
func leaseCheckEvery(interval time.Duration) time.Duration {
	return max(interval/4, 50*time.Millisecond)
}

// uploadWithRetry uploads req, retrying transient failures by policy for
// as long as sess's lease outlives the wait.
func uploadWithRetry(ctx context.Context, client workerv0connect.WorkerControlClient, header http.Header, policy retryPolicy, req *workerv0.UploadEvidenceRequest, stream bool, sess *workerSession) (*workerv0.UploadEvidenceResponse, error) {
	call := func(ctx context.Context) (*workerv0.UploadEvidenceResponse, error) {
		if stream {
			return uploadStream(withHeader(ctx, header), client, req)
		}
		return client.UploadEvidence(withHeader(ctx, header), req)
	}
	return retry(ctx, policy, call, func(err error, wait time.Duration) bool {
		switch connect.CodeOf(err) {
		case connect.CodeUnavailable, connect.CodeDeadlineExceeded, connect.CodeUnknown, connect.CodeInternal:
		default:
			return false
		}
		// The controller only takes an upload while the lease is live,
		// unless the worker is autonomous: then a restarted controller
		// renews it when the session reconnects.
		if sess != nil {
			at := time.Now().Add(wait)
			if sess.persistUntil.Load() > 0 {
				if !sess.persisting(at) {
					return false
				}
			} else if sess.leaseExpired(at) {
				return false
			}
		}
		logging.Event(logging.FromContext(ctx), slog.LevelWarn, evUploadRetry, "evidence upload failed; retrying",
			slog.String("code", connect.CodeOf(err).String()), slog.String("reason", err.Error()), logging.Millis("backoff_ms", wait))
		return true
	})
}

// uploadStream sends req's bundle with UploadEvidenceStream: chunks of
// uploadChunkBytes with their checksums, the whole bundle's on the last.
func uploadStream(ctx context.Context, client workerv0connect.WorkerControlClient, req *workerv0.UploadEvidenceRequest) (*workerv0.UploadEvidenceResponse, error) {
	body := req.GetBundleBytes()
	st, err := client.UploadEvidenceStream(ctx)
	if err != nil {
		return nil, err
	}
	whole := sha256.Sum256(body)
	for off := 0; ; {
		end := min(off+uploadChunkBytes, len(body))
		data := body[off:end]
		sum := sha256.Sum256(data)
		c := &workerv0.UploadEvidenceChunk{Offset: uint64(off), Data: data, DataSha256: sum[:]}
		if off == 0 {
			c.RunId, c.WorkerId, c.FencingToken, c.TotalSize = req.GetRunId(), req.GetWorkerId(), req.GetFencingToken(), uint64(len(body))
		}
		if end == len(body) {
			c.BundleSha256 = whole[:]
		}
		if err := st.Send(c); err != nil {
			// The server ended the stream; its answer says why.
			break
		}
		if end == len(body) {
			break
		}
		off = end
	}
	return st.CloseAndReceive()
}

// writeSharedBundle writes the bundle into the controller's shared upload
// directory when this worker mounts it (mine equals the advertised one)
// and returns its file:// URI and SHA-256. Any failure falls back to
// sending the bytes.
func writeSharedBundle(log *slog.Logger, mine, advertised, runID, workerID string, body []byte) (string, []byte, bool) {
	if mine == "" || advertised == "" || filepath.Clean(mine) != filepath.Clean(advertised) {
		return "", nil, false
	}
	f, err := os.CreateTemp(mine, ".bundle-"+workerID+"-*")
	if err != nil {
		logging.Event(log, slog.LevelWarn, evUploadRetry, "shared upload directory not writable; sending the bytes", slog.String("reason", err.Error()))
		return "", nil, false
	}
	tmp := f.Name()
	_, err = f.Write(body)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	final := filepath.Join(mine, fmt.Sprintf("%s-%s-%d.zip", runID, workerID, time.Now().UnixNano()))
	if err == nil {
		err = os.Rename(tmp, final)
	}
	if err != nil {
		_ = os.Remove(tmp)
		logging.Event(log, slog.LevelWarn, evUploadRetry, "could not write the bundle to the shared upload directory; sending the bytes", slog.String("reason", err.Error()))
		return "", nil, false
	}
	sum := sha256.Sum256(body)
	return (&url.URL{Scheme: "file", Path: final}).String(), sum[:], true
}

// retry calls call until it succeeds or a failure is not worth another
// try. After a failure it draws the jittered backoff to wait; when that
// wait would run past policy.giveUpAfter, counted from the first call, it
// gives up. Otherwise retryable decides, from the error and the wait,
// whether to try again, and logs the retry when it does. A ctx that ends
// during the wait ends retry with ctx's error. A failure retry gives up on
// is returned as it is.
func retry[T any](ctx context.Context, policy retryPolicy, call func(context.Context) (T, error), retryable func(err error, wait time.Duration) bool) (T, error) {
	deadline := time.Now().Add(policy.giveUpAfter)
	backoff := policy.first
	for {
		v, err := call(ctx)
		if err == nil {
			return v, nil
		}
		var zero T
		wait := jitter(backoff)
		if time.Now().Add(wait).After(deadline) || !retryable(err, wait) {
			return zero, err
		}
		if err := sleepCtx(ctx, wait); err != nil {
			return zero, err
		}
		backoff = policy.next(backoff)
	}
}

// sleepCtx waits d, or until ctx ends, and returns ctx's error if it ended.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// jitter spreads d over [d/2, d) so a fleet that lost the controller at the
// same moment does not retry in lockstep.
func jitter(d time.Duration) time.Duration {
	if d <= 1 {
		return d
	}
	half := d / 2
	return half + time.Duration(mrand.Int64N(int64(half)))
}

// run keeps reopening the stream by s.retry. It does not use retry: its
// outage clock starts afresh whenever a stream delivered, and it gives up
// once the outage alone has outlasted giveUpAfter, not when the next wait
// would.
func (s *workerSession) run(ctx context.Context) {
	defer close(s.done)
	backoff := s.retry.first
	var downSince time.Time
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			s.reconnects.Add(1)
		}
		delivered, err := s.once(ctx)
		if ctx.Err() != nil {
			s.err = ctx.Err()
			return
		}
		if permanentSessionError(err) {
			logging.Event(s.logger(), slog.LevelError, evWorkerSessionEnded, "session refused by the controller; giving up",
				slog.String("code", connect.CodeOf(err).String()), slog.String("reason", err.Error()))
			s.err = err
			return
		}
		if delivered {
			// The stream worked for a while; start the outage clock afresh.
			downSince = time.Time{}
			backoff = s.retry.first
		}
		if downSince.IsZero() {
			downSince = time.Now()
		}
		if time.Since(downSince) > s.retry.giveUpAfter && !s.persisting(time.Now()) {
			if err == nil {
				err = io.EOF
			}
			logging.Event(s.logger(), slog.LevelError, evWorkerSessionEnded, "controller unreachable; giving up the session",
				slog.String("reason", err.Error()), sinceMs("down_ms", downSince))
			s.err = err
			return
		}
		wait := jitter(backoff)
		reason := "stream closed"
		if err != nil {
			reason = err.Error()
		}
		logging.Event(s.logger(), slog.LevelWarn, evSessionReconnect, "session broke; reconnecting",
			slog.String("reason", reason), slog.Int("attempt", attempt+1), logging.Millis("backoff_ms", wait))
		if err := sleepCtx(ctx, wait); err != nil {
			s.err = err
			return
		}
		backoff = s.retry.next(backoff)
	}
}

// once runs one Session stream until it fails. delivered reports whether
// the controller answered at least once, which marks the stream as healthy.
func (s *workerSession) once(ctx context.Context) (delivered bool, err error) {
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := s.client.Session(withHeader(sctx, s.header))
	if err != nil {
		return false, err
	}
	// Cancelling the request context alone does not always wake a Receive
	// blocked on an open HTTP/2 stream; closing the stream does.
	// The deferred cancel always fires this, so it needs no stop.
	closed := make(chan struct{})
	context.AfterFunc(sctx, func() {
		defer close(closed)
		_ = stream.Close()
	})
	defer func() { cancel(); <-closed }()
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		ticker := time.NewTicker(s.interval)
		defer ticker.Stop()
		for {
			if serr := stream.Send(s.heartbeat()); serr != nil {
				// Receive sees the same broken stream and ends the session.
				cancel()
				return
			}
			select {
			case <-sctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	defer func() {
		cancel()
		<-hbDone
	}()
	for {
		frame, rerr := stream.Receive()
		if rerr != nil {
			return delivered, rerr
		}
		if !delivered && s.reconnects.Load() > 0 {
			logging.Event(s.logger(), slog.LevelInfo, evWorkerReconnected, "session reconnected", slog.Int64("reconnects", s.reconnects.Load()))
		}
		delivered = true
		if ack := frame.GetHeartbeatAck(); ack != nil {
			s.clock.observe(ack.GetMonoNano(), ack.GetControllerUnixNano(), time.Now().UnixNano())
			s.setLease(ack.GetLeaseExpiryUnixNano())
			if s.clockReady != nil {
				if off, rtt, ok := s.clock.best(); ok {
					s.clockOnce.Do(func() {
						logging.Event(s.logger(), slog.LevelInfo, evClockOffset, "clock offset from the controller measured",
							logging.Millis("offset_ms", off), logging.Millis("rtt_ms", rtt), logging.Millis("uncertainty_ms", rtt/2))
						close(s.clockReady)
					})
				}
			}
			if l := s.logger(); l.Enabled(ctx, slog.LevelDebug) {
				off, rtt, _ := s.clock.best()
				logging.Event(l, slog.LevelDebug, evHeartbeatAck, "heartbeat acknowledged",
					slog.Time("lease_expiry", time.Unix(0, ack.GetLeaseExpiryUnixNano())),
					logging.Millis("clock_offset_ms", off), logging.Millis("clock_rtt_ms", rtt),
					slog.Uint64("state_version", ack.GetStateVersion()))
			}
			s.ctl.applyAck(ack)
			continue
		}
		s.ctl.applyFrame(frame)
	}
}

func (s *workerSession) heartbeat() *workerv0.SessionFrame {
	hb := &workerv0.WorkerHeartbeat{MonoNano: time.Now().UnixNano()}
	if n := s.live.InFlight(); n > 0 {
		hb.InFlightOps = uint32(min(n, math.MaxUint32))
	}
	// Process CPU since the previous heartbeat, as a fraction of all
	// cores; 0 on platforms without getrusage.
	hb.CpuUtilization = s.cpu.Utilization()
	if off, rtt, ok := s.clock.best(); ok {
		hb.ClockOffsetNano = int64(off)
		hb.ClockRttNano = int64(rtt)
		hb.ClockMeasured = true
	}
	hb.Progress = s.progress.Load()
	lat := s.takeLatency()
	steps, omitted := s.takeStepLatency()
	if (lat != nil || len(steps) > 0 || omitted > 0) && hb.Progress != nil {
		// A copy: the stored progress is shared with later heartbeats,
		// and its latency goes out once.
		p := proto.CloneOf(hb.Progress)
		p.WindowLatency = lat
		p.StepLatency = steps
		p.StepLatencyOmitted = omitted
		hb.Progress = p
	}
	hb.PreparedFencingToken = s.preparedFence.Load()
	return &workerv0.SessionFrame{Frame: &workerv0.SessionFrame_Heartbeat{Heartbeat: hb}}
}

// permanentSessionError reports errors a reconnect cannot fix: bad or
// unauthorised credentials, a worker the controller does not know, or a
// lease the controller refused to renew.
func permanentSessionError(err error) bool {
	if err == nil || errors.Is(err, io.EOF) {
		return false
	}
	switch connect.CodeOf(err) {
	case connect.CodeUnauthenticated, connect.CodePermissionDenied,
		connect.CodeFailedPrecondition, connect.CodeAborted, connect.CodeInvalidArgument:
		return true
	}
	return false
}

// registerWithRetry registers req, retrying by policy while the controller
// is unreachable or has no free slot yet.
func registerWithRetry(ctx context.Context, client workerv0connect.WorkerControlClient, header http.Header, policy retryPolicy, req *workerv0.RegisterRequest) (*workerv0.RegisterResponse, error) {
	call := func(ctx context.Context) (*workerv0.RegisterResponse, error) {
		return client.Register(withHeader(ctx, header), req)
	}
	return retry(ctx, policy, call, func(err error, wait time.Duration) bool {
		code := connect.CodeOf(err)
		// AlreadyExists: a join registration whose id a live lease still
		// holds, such as a restarted container in the same pod. The old
		// lease lapses within its TTL and the id frees up.
		if code != connect.CodeUnavailable && code != connect.CodeResourceExhausted && code != connect.CodeAlreadyExists {
			return false
		}
		level := slog.LevelInfo
		if policy.quiet {
			level = slog.LevelDebug
		}
		logging.Event(logging.FromContext(ctx), level, evRegisterRetry, "registration not accepted yet; retrying",
			slog.String("code", code.String()), slog.String("reason", err.Error()), logging.Millis("backoff_ms", wait))
		return true
	})
}

// runEnded reports whether a Register error says the run is past its
// hard end (finalizing, completed or aborted), so no slot will free up.
func runEnded(err error) bool {
	ce, ok := errors.AsType[*connect.Error](err)
	return ok && ce.Code() == connect.CodeFailedPrecondition && strings.HasPrefix(ce.Message(), "run is ")
}

// startDelay is how long to wait for a scheduled start, capped at maxStartWait.
// Zero or past instants start at once.
func startDelay(scheduledUnixNano int64, now time.Time) time.Duration {
	if scheduledUnixNano <= 0 {
		return 0
	}
	d := time.Unix(0, scheduledUnixNano).Sub(now)
	if d <= 0 {
		return 0
	}
	if d > maxStartWait {
		return maxStartWait
	}
	return d
}

// zipDir zips dir and returns the archive. It writes the archive to a
// temporary file first and reads it back into one exactly sized slice:
// zipping into a growing buffer held up to twice the bundle while the
// buffer doubled, before the upload marshalled another copy.
func zipDir(dir string) ([]byte, error) {
	f, err := os.CreateTemp("", "typhon-bundle-*.zip")
	if err != nil {
		return nil, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	zw := zip.NewWriter(f)
	if dir != "" {
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				return nil
			}
			rel, err := filepath.Rel(dir, path)
			if err != nil {
				return err
			}
			w, err := zw.Create(filepath.ToSlash(rel))
			if err != nil {
				return err
			}
			src, err := os.Open(path)
			if err != nil {
				return err
			}
			defer src.Close()
			_, err = io.Copy(w, src)
			return err
		})
		if err != nil {
			_ = zw.Close()
			return nil, err
		}
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	size, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	if _, err := f.ReadAt(buf, 0); err != nil {
		return nil, err
	}
	return buf, nil
}

// runControl is the worker's view of the run state, fed by command frames
// and by the state every heartbeat ack repeats. A version orders the two:
// state older than what was already applied is ignored, so a stale ack
// cannot undo a newer Pause or Resume. started and stopped close once.
type runControl struct {
	// log receives pause, resume and stop events; nil logs nothing.
	log     *slog.Logger
	mu      sync.Mutex
	version uint64
	start   *workerv0.StartScenario
	paused  atomic.Bool
	started chan struct{}
	stopped chan struct{}
}

func newRunControl() *runControl {
	return &runControl{started: make(chan struct{}), stopped: make(chan struct{})}
}

// fresh records version v and reports whether state at v may be applied.
// Version 0 comes from controllers that send none and always applies.
func (c *runControl) freshLocked(v uint64) bool {
	if v == 0 {
		return true
	}
	if v < c.version {
		return false
	}
	c.version = v
	return true
}

func (c *runControl) applyFrame(f *workerv0.SessionFrame) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if st := f.GetStop(); st != nil {
		c.stopLocked("stop: " + st.GetReason())
		return
	}
	cmd := f.GetScenarioCommand()
	if cmd == nil || !c.freshLocked(cmd.GetStateVersion()) {
		return
	}
	switch {
	case cmd.GetStart() != nil:
		c.startLocked(cmd.GetStart())
	case cmd.GetPause() != nil:
		c.setPausedLocked(true)
	case cmd.GetResume() != nil:
		c.setPausedLocked(false)
	case cmd.GetAbort() != nil:
		c.stopLocked("abort: " + cmd.GetAbort().GetReason())
	}
}

// setPausedLocked applies a pause state and logs a change.
func (c *runControl) setPausedLocked(p bool) {
	if c.paused.Swap(p) == p {
		return
	}
	if p {
		logging.Event(logging.OrDiscard(c.log), slog.LevelInfo, evWorkerPaused, "paused by the controller")
	} else {
		logging.Event(logging.OrDiscard(c.log), slog.LevelInfo, evWorkerResumed, "resumed by the controller")
	}
}

func (c *runControl) applyAck(a *workerv0.HeartbeatAck) {
	if a.GetStateVersion() == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.freshLocked(a.GetStateVersion()) {
		return
	}
	if a.GetStop() {
		c.stopLocked("stop")
		return
	}
	if a.GetStart() != nil {
		c.startLocked(a.GetStart())
		c.setPausedLocked(a.GetPaused())
	}
}

func (c *runControl) startLocked(s *workerv0.StartScenario) {
	if c.start != nil {
		return
	}
	c.start = s
	close(c.started)
}

func (c *runControl) stopLocked(reason string) {
	select {
	case <-c.stopped:
	default:
		logging.Event(logging.OrDiscard(c.log), slog.LevelInfo, evWorkerStop, "stop received from the controller", slog.String("reason", reason))
		close(c.stopped)
	}
}

func (c *runControl) startCommand() *workerv0.StartScenario {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.start
}
