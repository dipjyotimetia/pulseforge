package controller

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"google.golang.org/protobuf/proto"
)

const (
	defaultHeartbeat = time.Second
	// defaultLeaseTTL is how long a worker's lease outlives its last
	// heartbeat: DefaultLeaseTTL(defaultHeartbeat).
	defaultLeaseTTL = 5 * time.Second
	// minLeaseTTL is the floor on any lease TTL. Under it a GC pause or a
	// short network blip would fail a healthy worker's slot over.
	minLeaseTTL = 2 * time.Second
	// minUploadConcurrency and maxUploadConcurrency bound the default
	// number of evidence uploads the controller reads and stores at once.
	minUploadConcurrency = 4
	maxUploadConcurrency = 16
	defaultHardEnd       = 30 * time.Second
	minHardEndNanos      = int64(time.Second)
	inboxDepth           = 32
	// defaultStartLead is how far ahead of Start a multi-worker run schedules
	// its common start instant, so every worker begins its arrival process
	// together instead of whenever its StartScenario frame happens to arrive.
	defaultStartLead = 2 * time.Second
	// singleStartLead is a one-worker run's default lead: the worker loads
	// its data and starts its adapters in it, so that setup does not
	// make it start late against the run's absolute hard end.
	singleStartLead = 500 * time.Millisecond
	// maxStartWait bounds how long a worker sleeps for a scheduled start, so a
	// skewed controller clock cannot park a worker indefinitely.
	maxStartWait = time.Minute
	// workerStopSlack is how long a worker that has seen its lease run out
	// may take to cancel its load. See fenceMargin.
	workerStopSlack = 250 * time.Millisecond
)

// Errors the run lifecycle methods return, for callers that tell them
// apart with errors.Is. Their text is part of the CLI's output.
var (
	// ErrRunNotOpen: no plan has been opened yet.
	ErrRunNotOpen = errors.New("controller: run is not open")
	// ErrUnknownRun: the run id names a run other than the open one.
	ErrUnknownRun = errors.New("controller: unknown run")
	// ErrIllegalTransition: the run's phase does not allow the call.
	ErrIllegalTransition = errors.New("controller: illegal transition")
)

// DefaultUploadConcurrency is how many evidence uploads a controller reads
// and stores at once by default: one per CPU, at least 4 and at most 16.
// Each upload in flight holds its bundle in memory; the rest wait their
// turn before their bodies are read, and their workers keep their place
// (they retry while their lease lives).
func DefaultUploadConcurrency() int {
	return min(max(runtime.GOMAXPROCS(0), minUploadConcurrency), maxUploadConcurrency)
}

// DefaultFinishGrace is how long `controller --auto` and `local` wait after
// the hard end for uploads when --finish-grace is not set: base, plus a
// quarter second per worker, since a large fleet's uploads queue at the
// controller (DefaultUploadConcurrency at a time) after the hard end.
func DefaultFinishGrace(base time.Duration, workers int) time.Duration {
	return base + time.Duration(max(workers, 0))*250*time.Millisecond
}

// DefaultLeaseTTL is the lease TTL for a heartbeat interval: three missed
// heartbeats, and never under 5s, so one late heartbeat does not cost a
// healthy worker its slot while a dead worker's slot fails over in seconds.
func DefaultLeaseTTL(heartbeat time.Duration) time.Duration {
	if heartbeat <= 0 {
		heartbeat = defaultHeartbeat
	}
	return max(3*heartbeat, 5*time.Second)
}

// FleetLeaseTTL is the default lease TTL for a fleet of workers:
// DefaultLeaseTTL up to 100 workers, then one more second per 100 workers,
// at most 15s. A large fleet's heartbeats and uploads share the
// controller's CPU and disk at the hard end, so a renewal can run late
// without the worker being gone; failing its slot over for that would
// make the run invalid. A dead worker's slot still fails over in seconds.
func FleetLeaseTTL(heartbeat time.Duration, workers int) time.Duration {
	ttl := DefaultLeaseTTL(heartbeat)
	if workers > 100 {
		ttl = min(ttl+time.Duration((workers-1)/100)*time.Second, max(ttl, 15*time.Second))
	}
	return ttl
}

// CheckLeaseTTL rejects a lease TTL a worker could not keep renewed: it
// must be at least the floor (2s) and at least two heartbeat intervals.
func CheckLeaseTTL(ttl, heartbeat time.Duration) error {
	if heartbeat <= 0 {
		heartbeat = defaultHeartbeat
	}
	if ttl < minLeaseTTL || ttl < 2*heartbeat {
		return fmt.Errorf("controller: lease TTL %s is too short; it must be at least %s and two heartbeat intervals (%s)", ttl, minLeaseTTL, 2*heartbeat)
	}
	return nil
}

// Phase is the run lifecycle state.
type Phase string

const (
	PhaseCreated    Phase = "created"
	PhaseValidated  Phase = "validated"
	PhaseRunning    Phase = "running"
	PhasePaused     Phase = "paused"
	PhaseFinalizing Phase = "finalizing"
	PhaseCompleted  Phase = "completed"
	PhaseAborted    Phase = "aborted"
	PhaseFailed     Phase = "failed"
)

// Options configures one in-memory manager.
type Options struct {
	Dir             string
	Secret          string
	Limits          Limits
	ExpectedWorkers int
	// LeaseTTL is how long a worker's lease lasts without a heartbeat.
	// Zero uses DefaultLeaseTTL; a value under CheckLeaseTTL's bound is
	// raised to it.
	LeaseTTL time.Duration
	// JoinNonce, when set, is the per-run nonce every join token must
	// carry (see IssueJoinToken). Empty accepts any unexpired join token
	// for this run.
	JoinNonce string
	// AllowPausedLoad lets a run that was paused pass. By default arrivals
	// skipped while paused make the fleet verdict invalid
	// (paused_arrival_rate), since the target saw less load than planned.
	AllowPausedLoad bool
	// MaxConcurrentUploads bounds evidence uploads read and stored at
	// once. Zero uses DefaultUploadConcurrency.
	MaxConcurrentUploads int
	// Gates replaces the default validity gates of the fleet verdict
	// (controller/local --gate). Nil uses verdict.DefaultGates.
	Gates map[string]verdict.Gate
	// StartLead delays the scheduled start sent with StartScenario; workers
	// set up (data, adapters) during it. Zero uses 2s when more than one
	// worker is expected and 500ms otherwise. A
	// negative value disables the delay outside strict mode. Strict runs
	// always keep at least the default lead for the prepared barrier.
	StartLead time.Duration
	// MaxArrivals is the per-scenario arrival budget for the fleet, sent to
	// every worker with StartScenario. Zero lets each worker schedule what the profile needs.
	MaxArrivals uint64
	// TLS serves WorkerControl over TLS. Nil serves plaintext.
	TLS *tls.Config
	// MaxUploadBytes bounds one evidence upload. Zero uses
	// DefaultMaxUploadBytes.
	MaxUploadBytes int
	// MaxBundleBytes bounds the decompressed bytes read from one upload,
	// and MaxBundleSeries its run-total histogram series. Zero uses
	// DefaultMaxBundleBytes and DefaultMaxBundleSeries.
	MaxBundleBytes  uint64
	MaxBundleSeries int
	// MaxClockSkew makes the fleet verdict invalid when any worker's clock
	// offset from the controller cannot be pinned down tighter than this
	// (half its best heartbeat round trip), or was never measured. Workers
	// already shift the scheduled start by the measured offset; this bound
	// is on what remains. Zero only records the measurements.
	MaxClockSkew time.Duration
	// MaxLostShare tolerates lost workers: a worker slot that failed over
	// or never uploaded no longer makes the fleet invalid by itself;
	// instead the share of the plan's load those slots owned over the
	// windows with no evidence (lost_load_share) must not exceed it. A
	// strict run keeps running when a worker is lost. Zero (the default)
	// keeps the fail-closed behaviour: any loss is invalid.
	MaxLostShare float64
	// SharedUploadDir is an absolute directory, on a volume the workers
	// mount at the same path, that workers may write their bundles to and
	// upload as file:// URIs (see CheckSharedUploadDir). Empty refuses URI
	// uploads.
	SharedUploadDir string
	// Resume makes a strict execution survive a controller restart: Open
	// with the same ExecutionID and Dir resumes an execution admitted
	// there before (roster, fences, start, committed uploads) instead of
	// refusing it, workers are granted autonomy until the hard end, and
	// the controller journals its liveness. Strict only.
	Resume bool
	// MinWorkers enables a quorum start: when fewer than ExpectedWorkers
	// hold a live slot at Start but at least MinWorkers do, Start re-shards
	// the plan over the workers that registered and sends each its new
	// binding with StartScenario. Zero (or ExpectedWorkers) needs every
	// slot. Workers that cannot apply a start binding are refused at
	// Register while a quorum start is possible. Not with ExecutionID.
	MinWorkers int
	// LiveSteps is how many steps the live view (Watch, /api/status,
	// /metrics, dashboard) shows fleet percentiles for: those with the
	// most operations since the start. Zero uses DefaultLiveSteps; a
	// negative value shows none and asks workers for no per-step
	// histograms. At most 100.
	LiveSteps int
	// EngineVersion names this build in the merged run.json
	// (typhon_version). Empty leaves it out.
	EngineVersion string
	// Now is the controller's clock for leases, the scheduled start and
	// the merged window. Nil uses time.Now.
	Now func() time.Time
	// ExecutionID, when set, selects the strict profile (see strict.go):
	// the run id on the wire and the evidence directory are this id, not
	// the plan name. Open claims <Dir>/<ExecutionID> once and for all,
	// Start publishes a start intent before any worker can see it, each
	// slot's first accepted bundle is committed with a receipt, and Finish
	// publishes final.json last. It needs Dir and an expected worker count.
	ExecutionID string
	// Image is the container image the execution runs, recorded in its
	// admission record. Strict only.
	Image string
	// DataDigest is the digest of the submitted data files (data.Digest).
	// A strict execution refuses a worker whose data digest differs,
	// including one that reports none when the run has data.
	DataDigest []byte
	// Owner names the controller in the admission record. Empty uses the
	// host name and process id.
	Owner string
	// RunID, when set, names a legacy (non-strict) run on the wire and in
	// its tokens instead of the plan name. A multi-run controller (Host)
	// sets it so that two runs of one plan can be in progress at once;
	// workers then take the run id from their run-scoped join token.
	// Strict executions use ExecutionID and ignore it.
	RunID string
	// EvidenceID names the run's evidence directory and merged run_id.
	// Empty generates one (NewEvidenceID). Strict executions use
	// ExecutionID and ignore it.
	EvidenceID string
	// Logger receives the run's lifecycle events (worker registered, run
	// started, verdict and so on; see docs/logging.md). Records carry
	// component=controller and, once a plan is open, run_id. Nil logs
	// nothing.
	Logger *slog.Logger
}

// Manager owns one run, its worker leases, and the WorkerControl server.
type Manager struct {
	workerv0.UnimplementedWorkerControlServer

	mu sync.Mutex
	// commitMu orders strict evidence commits with Finish (see
	// uploadStrict). Lock order: lifeMu, commitMu, mu.
	commitMu sync.Mutex
	// lifeMu serializes the calls that move the run's phase. Finish holds
	// it, and not mu, while it merges and writes the evidence, so phase
	// changes wait for it as they did when the write held mu, while
	// heartbeats, uploads and status do not.
	lifeMu sync.Mutex
	// statusMu serializes building the shared status snapshot, held in
	// statusCache (see sharedStatus). Never taken under mu.
	statusMu    sync.Mutex
	statusCache atomic.Pointer[statusSnap]
	// finishing is set while Finish works without mu: Register then
	// treats the run as finalizing.
	finishing bool

	now           func() time.Time
	engineVersion string
	dir           string
	secret        string
	limits        Limits
	expected      int
	leaseTTL      time.Duration
	hbEvery       time.Duration
	lead          time.Duration
	budget        uint64
	tlsCfg        *tls.Config
	maxUp         int
	bundleLimits  bundleLimits
	// fleetVersion and fleetData are the engine build and data digest the
	// first registered worker reported; later workers must match.
	fleetVersion string
	fleetData    []byte
	maxSkew      time.Duration
	// fenceMargin is how long after a lease's expiry its slot stays with
	// the old holder (see leaseFencedLocked).
	fenceMargin time.Duration
	joinNonce   string
	// Strict profile (Options.ExecutionID); execID is empty otherwise.
	execID        string
	runIDOpt      string
	evidenceIDOpt string
	image         string
	dataDigest    []byte
	owner         string
	// receipts are the strict slots' committed uploads, by slot.
	receipts   map[int]*uploadReceipt
	allowPause bool
	// maxLost is Options.MaxLostShare.
	maxLost float64
	// minWorkers is Options.MinWorkers; planned the expected worker count
	// before a quorum start, and rebound is set once Start re-sharded the
	// plan over fewer workers (start frames then carry each binding).
	minWorkers int
	planned    int
	rebound    bool
	// resume is Options.Resume; outages are the controller outages this
	// execution survived, and lastAlive when liveness was last journaled.
	resume  bool
	outages []resumeRecord
	// sharedUploadDir is Options.SharedUploadDir, cleaned.
	sharedUploadDir string
	lastAlive       time.Time
	// wasPaused records that the run was paused at least once. The
	// verdict judges it even when no worker counted a paused arrival: a
	// closed-loop (vus) shard skips iterations, not arrivals.
	wasPaused bool
	gates     map[string]verdict.Gate
	// interrupted is set by Interrupt: the fleet verdict is then invalid.
	interrupted bool
	// workerLost is set when a strict run stopped because a worker that
	// was sending load lost its lease: the fleet verdict is then invalid
	// (worker_lost).
	workerLost bool
	// uploads is a semaphore on concurrent evidence uploads.
	uploads chan struct{}
	// stateVersion counts phase changes. Command frames and heartbeat acks
	// carry it so a worker can tell new state from old.
	stateVersion uint64

	runID string
	// evidenceID names the run's evidence directory under dir and the
	// merged run.json's run_id: the run id plus a UTC timestamp and a short
	// random suffix, so a second run of the same plan never overwrites the
	// first's evidence and history ids never repeat. The run id itself,
	// the plan name on the wire and in join tokens, is unchanged. Strict
	// executions use their execution id for both.
	evidenceID string
	phase      Phase
	plan       *planv0.Plan
	digest     []byte
	openedAt   time.Time
	// startAt is the scheduled start instant sent to workers. The hard end
	// deadline counts from it, not from Open.
	startAt time.Time
	hardEnd time.Duration
	// grace is the plan's graceful stop: workers stop new arrivals at the
	// hard end, then journeys in flight may run this much longer.
	grace time.Duration
	// servers are the HTTP servers Serve runs. stopped is set, and stopping
	// closed, by Shutdown or Stop: every Session and Watch then ends.
	servers  map[*http.Server]struct{}
	stopped  bool
	stopping chan struct{}

	workers   map[string]*workerState
	bySubject map[string]string
	leases    map[string]*lease
	fence     map[shardKey]uint64
	// bindings has what each slot runs when more than one worker is
	// expected; nil otherwise.
	bindings []slotBinding
	// slots has one entry per expected worker. A slot whose holder died
	// before uploading is handed to the next worker that registers.
	slots       []slotState
	failovers   int
	bundles     map[string]storedEvidence
	merged      map[string]uint64
	mergedHists map[string]*hdr.Histogram
	// mergedJourneys and mergedSpan are the fleet's journey outcomes and
	// the length of its collection window, from the last Finish.
	mergedJourneys *evidencev0.JourneyOutcomes
	mergedSpan     time.Duration
	// mergedSend is the fleet's send window (see fleetSendWindow).
	mergedSend time.Duration
	report     *verdict.Report

	// liveLat is the fleet's rolling live latency from the heartbeats.
	liveLat liveLatency
	// liveSteps is the per-step rolling latency, and liveStepsN how many
	// steps the live view shows (0: none).
	liveSteps  liveSteps
	liveStepsN int

	// baseLog is Options.Logger with component=controller; log adds the
	// run id once a plan is open.
	baseLog *slog.Logger
	log     atomic.Pointer[slog.Logger]
	// pending holds the events queued under mu (eventLocked) until unlock
	// logs them.
	pending []pendingEvent
}

// slotState is one expected worker position and its current holder.
type slotState struct {
	holder   string
	uploaded bool
	// lost marks a strict run's slot whose holder's lease ran out after
	// Start, before it uploaded. Its evidence will not come.
	lost bool
	// committing is set while the slot's upload is being written to disk,
	// with the lock released. The lease may run out meanwhile; the
	// evidence is arriving, so that is not a loss.
	committing bool
	// takeoverAt is when the slot last failed over to a replacement after
	// the start; zero when it never did. The slot's evidence covers only
	// what its final holder ran from then on.
	takeoverAt time.Time
}

type workerState struct {
	// slot is the index into Manager.slots, or -1 when no worker count is expected.
	slot int
	// evicted is set when the slot was handed to a replacement. An evicted
	// worker that registers again competes for a free slot like a new one.
	evicted bool
	id      string
	subject string
	// scenarios is the scenario filter sent in the binding; nil runs the
	// whole plan.
	scenarios []uint32
	scenario  uint32
	shard     uint32
	count     uint32
	// vuShard and vuCount are the worker's share of the closed-loop
	// scenarios' users; vuCount is zero when it runs none.
	vuShard uint32
	vuCount uint32
	// dataShard and dataCount are the worker's share of the data rows;
	// dataCount is zero for a worker that runs the plan unsharded.
	dataShard uint32
	dataCount uint32
	bound     bool
	token     uint64
	expiry    time.Time
	inbox     *frameQueue
	// One Session stream serves a worker at a time. A newer stream cancels
	// the older one through sessCancel; sessGen tells them apart.
	sessGen    uint64
	sessCancel context.CancelFunc
	// Last heartbeat and what it reported, for Status.
	lastHeartbeat time.Time
	inFlight      uint32
	cpu           float64
	// progress is the live load from the latest heartbeat that had one.
	progress *workerv0.ProgressUpdate
	// The worker's latest clock measurement: controller minus worker.
	clockOffset   time.Duration
	clockRTT      time.Duration
	clockMeasured bool
	// preparedFence belongs to one grant, never inherited by a replacement.
	preparedFence uint64
}

type delivery struct {
	inbox *frameQueue
	id    string
	frame *workerv0.SessionFrame
	mode  deliveryMode
}

// deliveryMode says how pushAll queues a frame.
type deliveryMode int

const (
	// deliverStrict queues every strict frame or none, and fails on a
	// full inbox.
	deliverStrict deliveryMode = iota
	// deliverState is a Pause or Resume: it replaces any Pause or Resume
	// still queued (only the latest state matters, and every heartbeat
	// ack repeats it), and a worker whose inbox is still full is skipped
	// rather than failing the command for the fleet.
	deliverState
	// deliverUrgent is Abort and its StopWorker: queued scenario commands
	// are dropped and the frame goes in whatever the inbox depth, so an
	// abort can never fail because one worker stopped reading.
	deliverUrgent
)

// New returns a manager in the created phase.
func New(opts Options) *Manager {
	ttl := opts.LeaseTTL
	if ttl <= 0 {
		ttl = FleetLeaseTTL(defaultHeartbeat, opts.ExpectedWorkers)
	}
	if CheckLeaseTTL(ttl, defaultHeartbeat) != nil {
		ttl = max(minLeaseTTL, 2*defaultHeartbeat)
	}
	upN := opts.MaxConcurrentUploads
	if upN <= 0 {
		upN = DefaultUploadConcurrency()
	}
	lead := opts.StartLead
	switch {
	case lead < 0:
		lead = 0
	case lead == 0 && opts.ExpectedWorkers > 1:
		lead = defaultStartLead
	case lead == 0:
		lead = singleStartLead
	}
	if opts.ExecutionID != "" {
		// The prepared fleet needs a future barrier even with one slot.
		lead = max(lead, defaultStartLead)
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	base := logging.OrDiscard(opts.Logger).With(logging.KeyComponent, logging.ComponentController)
	m := &Manager{
		now:           now,
		baseLog:       base,
		engineVersion: opts.EngineVersion,
		dir:           opts.Dir,
		secret:        opts.Secret,
		limits:        opts.Limits,
		expected:      opts.ExpectedWorkers,
		leaseTTL:      ttl,
		hbEvery:       defaultHeartbeat,
		lead:          lead,
		budget:        opts.MaxArrivals,
		tlsCfg:        opts.TLS,
		maxUp:         opts.MaxUploadBytes,
		bundleLimits:  bundleLimits{totalBytes: opts.MaxBundleBytes, series: opts.MaxBundleSeries},
		maxSkew:       opts.MaxClockSkew,
		joinNonce:     opts.JoinNonce,
		execID:        opts.ExecutionID,
		runIDOpt:      opts.RunID,
		evidenceIDOpt: opts.EvidenceID,
		image:         opts.Image,
		dataDigest:    bytes.Clone(opts.DataDigest),
		owner:         opts.Owner,
		allowPause:    opts.AllowPausedLoad,
		maxLost:       max(opts.MaxLostShare, 0),
		minWorkers:    max(opts.MinWorkers, 0),
		resume:        opts.Resume && opts.ExecutionID != "",
		sharedUploadDir: func() string {
			if opts.SharedUploadDir == "" {
				return ""
			}
			return filepath.Clean(opts.SharedUploadDir)
		}(),
		planned: opts.ExpectedWorkers,
		liveStepsN: func() int {
			switch {
			case opts.LiveSteps < 0:
				return 0
			case opts.LiveSteps == 0:
				return DefaultLiveSteps
			}
			return min(opts.LiveSteps, maxLiveSteps)
		}(),
		gates:     opts.Gates,
		uploads:   make(chan struct{}, upN),
		phase:     PhaseCreated,
		workers:   make(map[string]*workerState),
		bySubject: make(map[string]string),
		leases:    make(map[string]*lease),
		fence:     make(map[shardKey]uint64),
		bundles:   make(map[string]storedEvidence),
		stopping:  make(chan struct{}),
	}
	// A worker compares its lease with the clock every leaseCheckEvery of
	// its heartbeat, its clock may be off from ours by up to the skew bound
	// the operator set, and it then needs a moment to cancel its load. Its
	// slot is handed on only once all three have passed, so the old and the
	// new holder never send the same share of the load at once.
	if m.execID != "" && m.owner == "" {
		host, _ := os.Hostname()
		m.owner = fmt.Sprintf("%s/%d", host, os.Getpid())
	}
	m.fenceMargin = leaseCheckEvery(m.hbEvery) + max(m.maxSkew, 0) + workerStopSlack
	m.log.Store(base)
	return m
}

// Open stores the plan and moves created to validated.
// An empty header digest is stamped with canonical.Digest. A mismatch returns
// an error and leaves the phase unchanged. Limits are checked before validation.
func (m *Manager) Open(id Identity, plan *planv0.Plan) error {
	if err := Authorize(id, ActionOpen); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.unlock()
	if !canTransition(m.phase, PhaseValidated) {
		return transitionError(m.phase, PhaseValidated)
	}
	if plan == nil {
		return fmt.Errorf("controller: nil plan")
	}
	if run.PlanHasAbsoluteHardEnd(plan) {
		// Distributed sharding and the sealed admission record bind a
		// duration. Do not reinterpret a Unix timestamp as that duration.
		return errors.New("controller: distributed plans need a relative hard-end duration; use standalone run for an absolute deadline")
	}
	if err := CheckSecret(m.secret); err != nil {
		return fmt.Errorf("controller: %w", err)
	}
	if m.execID != "" && m.minWorkers > 0 && m.minWorkers < m.expected {
		// A strict execution binds its roster and shards at admission.
		return errors.New("controller: a strict execution starts with every slot; --min-workers is not supported with --execution-id")
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		return fmt.Errorf("controller: plan digest: %w", err)
	}
	got := plan.GetHeader().GetContentDigest()
	if len(got) > 0 && !bytes.Equal(got, sum[:]) {
		return fmt.Errorf("controller: content digest mismatch")
	}
	var vu uint64
	for _, sc := range plan.GetScenarios() {
		if v, ok, _ := scheduler.ParseVUs(sc.GetWorkloadModel()); ok {
			vu += uint64(v.Users)
			continue
		}
		vu += uint64(sc.GetInFlightCeiling())
	}
	hard := hardEndDuration(plan)
	if err := CheckLimits(m.limits, 0, vu, hard); err != nil {
		return err
	}
	var bindings []slotBinding
	if m.expected > 1 {
		// Open-loop scenarios go to workers by expected load, so a
		// 1000/s scenario next to a 1/s one is not left with half the
		// fleet; closed-loop users spread over every worker.
		bindings, err = planSlots(m.expected, plan, hard)
		if err != nil {
			return err
		}
	}
	runID := planRunID(plan)
	if m.runIDOpt != "" {
		runID = m.runIDOpt
	}
	var resumed *journal
	if m.execID != "" {
		// Strict: the execution id names the run, and the claim replaces
		// the legacy clearing of an earlier run's evidence.
		runID = m.execID
		if m.resumable() {
			// Resume: the execution was admitted here by a controller
			// that is gone; pick it up from its journal.
			if resumed, err = m.loadJournal(sum, hard); err != nil {
				return err
			}
		} else if err := m.admit(plan, sum, hard); err != nil {
			return err
		}
	}
	evidenceID := runID
	if m.execID == "" {
		if err := checkRunID(runID); err != nil {
			return err
		}
		evidenceID = m.evidenceIDOpt
		if evidenceID != "" {
			if err := checkRunID(evidenceID); err != nil {
				return err
			}
		}
		if m.dir != "" {
			// The run's directory is claimed now with Mkdir, which fails
			// if it exists, so two controllers sharing the evidence root
			// can never pick the same one; a generated id that collides
			// is drawn again.
			id, err := claimEvidenceDir(m.dir, evidenceID, func() string { return NewEvidenceID(runID, m.now()) })
			if err != nil {
				return err
			}
			evidenceID = id
		} else if evidenceID == "" {
			evidenceID = NewEvidenceID(runID, m.now())
		}
	}
	if plan.Header == nil {
		plan.Header = &planv0.Header{}
	}
	if len(plan.Header.ContentDigest) == 0 {
		plan.Header.ContentDigest = append([]byte(nil), sum[:]...)
	}
	cloned, ok := proto.Clone(plan).(*planv0.Plan)
	if !ok || cloned == nil {
		return fmt.Errorf("controller: clone plan")
	}
	m.plan = cloned
	m.digest = append([]byte(nil), sum[:]...)
	m.runID = runID
	m.evidenceID = evidenceID
	m.openedAt = m.now()
	m.startAt = time.Time{}
	m.hardEnd = hard
	m.grace = run.PlanGracefulStop(cloned)
	m.bindings = bindings
	m.slots = nil
	if m.expected >= 1 {
		m.slots = make([]slotState, m.expected)
	}
	m.failovers = 0
	m.report = nil
	m.phase = PhaseValidated
	m.stateVersion++
	m.log.Store(m.baseLog.With(logging.KeyRunID, m.runID))
	if resumed != nil {
		return m.rehydrateLocked(resumed)
	}
	m.eventLocked(slog.LevelInfo, evRunOpened, "run opened",
		slog.Int("expected_workers", m.expected),
		logging.Millis("hard_end_ms", hard),
		logging.Millis("lease_ttl_ms", m.leaseTTL),
		slog.Int("scenarios", len(plan.GetScenarios())),
	)
	return nil
}

// Start moves a validated run to running and queues StartScenario.
// Every worker gets the same scheduled start instant, now plus the start lead,
// and the hard end deadline counts from that instant. Workers that register
// after Start get the same StartScenario on registration.
// Queueing, the start instant and the phase change happen under one lock,
// so a worker that registers meanwhile gets the frame exactly once. A full
// inbox returns an error, queues nothing and leaves the phase validated.
//
// Strict executions require all fixed slots to hold a live lease at the
// intent check and again at commit. The intent is durable before any Start
// can become visible. Each live holder must also have acknowledged setup
// for the fence of its current slot grant.
func (m *Manager) Start(id Identity, runID string) error {
	if err := Authorize(id, ActionStart); err != nil {
		return err
	}
	m.lifeMu.Lock()
	defer m.lifeMu.Unlock()
	var check func() error
	var intentAt time.Time
	if m.execID != "" {
		roster, at, err := m.writeStartIntent(runID)
		if err != nil {
			return err
		}
		intentAt = at
		check = func() error {
			current, err := m.preparedRosterLocked(m.now())
			if err != nil {
				return err
			}
			if !slices.Equal(current, roster) {
				return errors.New("controller: prepared roster changed after start intent; collect this execution without restarting it")
			}
			return nil
		}
	}
	if m.execID == "" {
		if err := m.quorumRebind(runID); err != nil {
			return err
		}
	}
	var at time.Time
	var workers int
	err := m.mutateLife(runID, PhaseValidated, PhaseRunning, func() []delivery {
		at = m.now().Add(m.lead)
		if !intentAt.IsZero() {
			// The journaled start instant, so a resumed controller
			// knows it.
			at = intentAt
		}
		var ds []delivery
		if m.execID != "" {
			// mutateLife just checked each holder under mu. Use the checked
			// roster directly instead of sampling lease time a second time.
			ds = make([]delivery, 0, len(m.slots))
			for _, slot := range m.slots {
				w := m.workers[slot.holder]
				ds = append(ds, delivery{inbox: w.inbox, id: w.id, frame: m.startFrameLocked(w, at)})
			}
		} else {
			ds = m.collectLocked(func(w *workerState) *workerv0.SessionFrame {
				return m.startFrameLocked(w, at)
			})
		}
		workers = len(ds)
		return ds
	}, func() { m.startAt = at }, check)
	if err == nil {
		m.event(slog.LevelInfo, evRunStarted, "run started",
			slog.Int("workers", workers),
			slog.Time("scheduled_start", at),
			slog.Time("hard_end", at.Add(m.hardEnd)),
			logging.Millis("start_lead_ms", m.lead),
		)
	}
	return err
}

// Pause moves running to paused and queues PauseScenario.
func (m *Manager) Pause(id Identity, runID string) error {
	err := m.mutate(id, ActionPause, runID, PhaseRunning, PhasePaused, func() []delivery {
		return withMode(m.collectLocked(func(w *workerState) *workerv0.SessionFrame {
			return pauseFrame()
		}), deliverState)
	}, func() { m.wasPaused = true })
	if err == nil {
		m.event(slog.LevelInfo, evRunPaused, "run paused", slog.Bool("allow_pause", m.allowPause))
	}
	return err
}

// Resume moves paused to running and queues ResumeScenario.
func (m *Manager) Resume(id Identity, runID string) error {
	err := m.mutate(id, ActionResume, runID, PhasePaused, PhaseRunning, func() []delivery {
		return withMode(m.collectLocked(func(w *workerState) *workerv0.SessionFrame {
			return scenarioFrame(&workerv0.ScenarioCommand{
				Command: &workerv0.ScenarioCommand_Resume{
					Resume: &workerv0.ResumeScenario{},
				},
			})
		}), deliverState)
	}, nil)
	if err == nil {
		m.event(slog.LevelInfo, evRunResumed, "run resumed")
	}
	return err
}

// Abort moves the run to aborted and queues AbortScenario plus StopWorker.
// It never fails on a full inbox: queued commands are dropped for it, and
// every heartbeat ack after it carries Stop as well.
func (m *Manager) Abort(id Identity, runID string) error {
	err := m.mutate(id, ActionAbort, runID, "", PhaseAborted, func() []delivery {
		var out []delivery
		for _, w := range m.workers {
			if w.evicted {
				continue
			}
			out = append(out, delivery{inbox: w.inbox, id: w.id, mode: deliverUrgent, frame: scenarioFrame(&workerv0.ScenarioCommand{
				Command: &workerv0.ScenarioCommand_Abort{
					Abort: &workerv0.AbortScenario{Reason: "abort"},
				},
			})})
			out = append(out, delivery{inbox: w.inbox, id: w.id, mode: deliverUrgent, frame: stopFrame("abort")})
		}
		return out
	}, nil)
	if err == nil {
		m.event(slog.LevelWarn, evRunAborted, "run aborted")
	}
	return err
}

// Interrupt cuts a running or paused run short (the operator's SIGINT or
// SIGTERM): every worker gets AbortScenario, which stops its load and
// makes it upload what it has, and the run moves to finalizing so that
// FinishPartial can merge those uploads. The fleet verdict is then invalid
// (run_interrupted), whatever the evidence shows.
func (m *Manager) Interrupt(id Identity, runID string) error {
	if err := Authorize(id, ActionAbort); err != nil {
		return err
	}
	m.lifeMu.Lock()
	defer m.lifeMu.Unlock()
	m.mu.Lock()
	defer m.unlock()
	if err := m.gateLocked(runID); err != nil {
		return err
	}
	if m.phase != PhaseRunning && m.phase != PhasePaused && m.phase != PhaseFinalizing {
		return transitionError(m.phase, PhaseFinalizing)
	}
	m.interrupted = true
	n, err := m.stopLoadLocked("interrupted")
	if err != nil {
		return err
	}
	m.eventLocked(slog.LevelWarn, evRunInterrupted, "run interrupted; stopping load and collecting evidence", slog.Int("workers", n))
	return nil
}

// stopLoadLocked moves a running or paused run to finalizing and sends
// every worker that is not evicted an urgent AbortScenario: each stops its
// load and uploads what it has. It returns how many workers were told.
func (m *Manager) stopLoadLocked(reason string) (int, error) {
	if m.phase != PhaseFinalizing {
		if err := m.transitionLocked(PhaseFinalizing); err != nil {
			return 0, err
		}
	}
	var frames []delivery
	for _, w := range m.workers {
		if w.evicted {
			continue
		}
		f := scenarioFrame(&workerv0.ScenarioCommand{
			StateVersion: m.stateVersion,
			Command: &workerv0.ScenarioCommand_Abort{
				Abort: &workerv0.AbortScenario{Reason: reason},
			},
		})
		frames = append(frames, delivery{inbox: w.inbox, id: w.id, mode: deliverUrgent, frame: f})
	}
	if err := pushAll(frames); err != nil {
		return 0, err
	}
	return len(frames), nil
}

// stopOnWorkerLossLocked is the strict profile's worker-loss policy: once
// the run has started, a slot whose holder's lease runs out before it
// uploaded is lost for good (strict runs never hand a started slot to a
// replacement), so the fleet can no longer deliver the planned load. The
// run stops at once: every other worker is aborted and uploads, and the
// verdict is invalid (worker_lost). The legacy profile keeps failing a lost
// slot over to a replacement.
func (m *Manager) stopOnWorkerLossLocked(now time.Time) {
	if m.execID == "" || m.startAt.IsZero() {
		return
	}
	if m.phase != PhaseRunning && m.phase != PhasePaused {
		// After the hard end a missing upload follows the finish-grace
		// rule, and an uploaded worker shutting down is not a loss.
		return
	}
	if now.After(m.startAt.Add(m.hardEnd)) {
		// The hard end has passed but Tick has not moved the run to
		// finalizing yet: a lease that runs out in the graceful stop is a
		// missing upload, not a loss that aborts the rest of the fleet.
		return
	}
	var lost []int
	for i := range m.slots {
		sl := &m.slots[i]
		if sl.holder == "" || sl.uploaded || sl.committing || sl.lost || !m.leaseDeadLocked(sl.holder, now) {
			continue
		}
		sl.lost = true
		lost = append(lost, i)
	}
	if len(lost) == 0 {
		return
	}
	if m.maxLost > 0 {
		m.tolerateLossLocked(lost)
		return
	}
	m.workerLost = true
	n, err := m.stopLoadLocked("worker_lost")
	attrs := []slog.Attr{slog.Any("lost_slots", lost), slog.Int("workers", n)}
	if err != nil {
		attrs = append(attrs, slog.String("error", err.Error()))
	}
	m.eventLocked(slog.LevelError, evRunWorkerLost, "strict run: a worker was lost after start; stopping the load, the verdict is invalid", attrs...)
}

func withMode(ds []delivery, mode deliveryMode) []delivery {
	for i := range ds {
		ds[i].mode = mode
	}
	return ds
}

// Finish merges uploaded worker evidence, moves running, paused, or finalizing
// (Tick moves a run there at its hard end) to completed, and sends StopWorker.
// Missing uploads or conflicting plan bytes leave the phase unchanged.
func (m *Manager) Finish(id Identity, runID string) error {
	return m.finish(id, runID, false)
}

// FinishPartial is Finish for a run where some worker slots never uploaded,
// for example because a worker died and no replacement took its slot. It
// merges what arrived and marks the fleet verdict invalid with a
// missing_worker_evidence record, so a partial run can never pass.
func (m *Manager) FinishPartial(id Identity, runID string) error {
	return m.finish(id, runID, true)
}

// finish copies what it merges under mu, merges and writes the evidence
// without it, then publishes the result and completes the run under mu
// again. lifeMu keeps every other phase change out meanwhile; Tick may
// still move the run to finalizing, which finish does anyway.
func (m *Manager) finish(id Identity, runID string, partial bool) error {
	if err := Authorize(id, ActionFinish); err != nil {
		return err
	}
	m.lifeMu.Lock()
	defer m.lifeMu.Unlock()
	in, err := m.beginFinish(runID, partial)
	if err != nil {
		return err
	}
	began := time.Now()
	run, err := mergeFleet(in)
	if err == nil {
		err = writeMerged(in, run)
	}
	if err == nil && in.strict != nil {
		err = commitFinal(in, run, m.now())
	}
	m.mu.Lock()
	m.finishing = false
	if err != nil {
		m.unlock()
		return err
	}
	frames, err := m.completeLocked(in, run)
	m.unlock()
	if err != nil {
		return err
	}
	level := slog.LevelInfo
	if in.missing > 0 {
		level = slog.LevelWarn
	}
	m.event(level, evRunFinished, "run finished; evidence merged",
		slog.Bool("partial", partial),
		slog.Int("uploads", len(in.ids)),
		slog.Int("slots", in.slots),
		slog.Int("missing", in.missing),
		slog.Int("failovers", in.failovers),
		logging.Millis("span_ms", in.span),
		sinceMs("merge_ms", began),
		slog.String("merged_dir", in.dir),
	)
	m.logVerdict(run.report)
	return pushAll(frames)
}

// beginFinish checks that the run can finish and copies what it merges.
func (m *Manager) beginFinish(runID string, partial bool) (*finishInput, error) {
	// A strict commit under way lands before the uploads are copied.
	m.commitMu.Lock()
	defer m.commitMu.Unlock()
	m.mu.Lock()
	defer m.unlock()
	if err := m.gateLocked(runID); err != nil {
		return nil, err
	}
	if m.phase != PhaseRunning && m.phase != PhasePaused && m.phase != PhaseFinalizing {
		return nil, transitionError(m.phase, PhaseFinalizing)
	}
	in, err := m.finishInputLocked(partial, m.now())
	if err != nil {
		return nil, err
	}
	m.finishing = true
	return in, nil
}

// completeLocked publishes a merged run that is on disk, moves the run to
// completed and returns the StopWorker frames for every worker.
func (m *Manager) completeLocked(in *finishInput, run *mergedRun) ([]delivery, error) {
	frames := withMode(m.collectLocked(func(w *workerState) *workerv0.SessionFrame {
		return stopFrame("finish")
	}), deliverUrgent)
	if m.phase != PhaseFinalizing {
		if err := m.transitionLocked(PhaseFinalizing); err != nil {
			return nil, err
		}
	}
	if err := m.transitionLocked(PhaseCompleted); err != nil {
		return nil, err
	}
	m.mergedSpan = in.span
	if in.window[0] > 0 {
		send, _ := fleetSendWindow(in)
		m.mergedSend = time.Duration(send)
	}
	m.merged = run.counters
	m.mergedHists = run.hists
	m.mergedJourneys = run.journeys
	report := run.report
	m.report = &report
	return frames, nil
}

// Fail moves the run to failed when that transition is legal.
func (m *Manager) Fail(id Identity, runID string) error {
	err := m.mutate(id, ActionFail, runID, "", PhaseFailed, nil, nil)
	if err == nil {
		m.event(slog.LevelError, evRunFailed, "run failed")
	}
	return err
}

// MergedDir is where Finish writes the merged evidence, or "" when the
// manager has no evidence directory or the run is not open.
func (m *Manager) MergedDir() string {
	m.mu.Lock()
	defer m.unlock()
	if m.dir == "" || m.evidenceID == "" {
		return ""
	}
	return filepath.Join(m.dir, m.evidenceID, "merged")
}

// MergedCounters is the counter map written by the last successful Finish.
func (m *Manager) MergedCounters() map[string]uint64 {
	m.mu.Lock()
	defer m.unlock()
	out := make(map[string]uint64, len(m.merged))
	maps.Copy(out, m.merged)
	return out
}

// MergedHistograms returns copies of the fleet's merged latency
// histograms from the last successful Finish.
func (m *Manager) MergedHistograms() map[string]*hdr.Histogram {
	m.mu.Lock()
	defer m.unlock()
	out := make(map[string]*hdr.Histogram, len(m.mergedHists))
	for k, h := range m.mergedHists {
		out[k] = hdr.Import(h.Export())
	}
	return out
}

// MergedJourneys returns the fleet's journey outcomes and the length of
// the run's collection window from the last successful Finish.
func (m *Manager) MergedJourneys() (started, completed, failed, interrupted uint64, span time.Duration) {
	m.mu.Lock()
	defer m.unlock()
	j := m.mergedJourneys
	return j.GetJourneysStarted(), j.GetJourneysCompleted(), j.GetJourneysFailed(), j.GetJourneysInterrupted(), m.mergedSpan
}

// MergedSendWindow is the fleet's send window from the last Finish: the
// shared start to the hard end, or to the last worker's natural send end.
// Rates are read over it. Zero before then.
func (m *Manager) MergedSendWindow() time.Duration {
	m.mu.Lock()
	defer m.unlock()
	return m.mergedSend
}

// Report is the fleet verdict computed by the last successful Finish.
// ok is false before then.
func (m *Manager) Report() (verdict.Report, bool) {
	m.mu.Lock()
	defer m.unlock()
	if m.report == nil {
		return verdict.Report{}, false
	}
	return *m.report, true
}

// Progress is a snapshot for drivers that run the lifecycle unattended.
type Progress struct {
	Phase Phase
	// Slots is the expected worker count; zero means no count was set.
	Slots int
	// Registered counts slots that have a live holder or an upload.
	Registered int
	// Prepared counts live strict slots that acknowledged engine setup.
	Prepared        int
	RequiresPrepare bool
	// Uploaded counts slots whose holder has uploaded evidence. With no
	// expected count it is the number of uploads.
	Uploaded  int
	Failovers int
	// Lost counts a strict run's slots whose worker was lost after Start:
	// their uploads will not come, so waiting for them is pointless.
	Lost int
	// Deadline is the hard end plus the plan's graceful stop, the last
	// moment a worker may still run journeys; zero before Start.
	Deadline time.Time
}

// Progress reports the run phase and how many worker slots are filled.
func (m *Manager) Progress(now time.Time) Progress {
	m.mu.Lock()
	defer m.unlock()
	p := Progress{Phase: m.phase, Slots: len(m.slots), Failovers: m.failovers, RequiresPrepare: m.execID != ""}
	if !m.startAt.IsZero() {
		p.Deadline = m.startAt.Add(m.hardEnd + m.grace)
	}
	if len(m.slots) == 0 {
		p.Uploaded = len(m.bundles)
		return p
	}
	for _, sl := range m.slots {
		switch {
		case sl.uploaded:
			p.Uploaded++
			p.Registered++
		case sl.lost:
			p.Lost++
		case sl.holder != "" && !m.leaseDeadLocked(sl.holder, now):
			p.Registered++
			if readyForStart(m.workers[sl.holder]) {
				p.Prepared++
			}
		}
	}
	return p
}

// Tick expires due leases, then moves running or paused to finalizing once now
// is past the hard end, counted from the scheduled start.
func (m *Manager) Tick(now time.Time) error {
	m.journalAlive(now)
	m.mu.Lock()
	defer m.unlock()
	m.expireDueLocked(now)
	m.stopOnWorkerLossLocked(now)
	if m.phase != PhaseRunning && m.phase != PhasePaused {
		return nil
	}
	if m.startAt.IsZero() {
		return nil
	}
	deadline := m.startAt.Add(m.hardEnd)
	if !now.After(deadline) {
		return nil
	}
	if err := m.transitionLocked(PhaseFinalizing); err != nil {
		return err
	}
	m.eventLocked(slog.LevelInfo, evRunFinalizing, "hard end reached; waiting for uploads", slog.Time("hard_end", deadline))
	return nil
}

// Phase reports the run phase. The caller must be allowed to read.
func (m *Manager) Phase(runID string, id Identity) (Phase, error) {
	if err := Authorize(id, ActionRead); err != nil {
		return "", err
	}
	m.mu.Lock()
	defer m.unlock()
	if m.runID != "" && runID != m.runID {
		return "", ErrUnknownRun
	}
	return m.phase, nil
}

// WorkerAssignment returns the scenario shard stored for workerID.
func (m *Manager) WorkerAssignment(workerID string) (scenario, shard, count uint32, ok bool) {
	m.mu.Lock()
	defer m.unlock()
	w := m.workers[workerID]
	if w == nil || !w.bound {
		return 0, 0, 0, false
	}
	return w.scenario, w.shard, w.count, true
}

// mutate moves the run from one phase to another and queues the frames
// collect builds, all under the manager lock: either every frame is queued
// and the phase changes (then commit runs), or nothing changes.
func (m *Manager) mutate(id Identity, action, runID string, from, to Phase, collect func() []delivery, commit func()) error {
	if err := Authorize(id, action); err != nil {
		return err
	}
	m.lifeMu.Lock()
	defer m.lifeMu.Unlock()
	return m.mutateLife(runID, from, to, collect, commit, nil)
}

// mutateLife is mutate for a caller that holds lifeMu and has authorized.
func (m *Manager) mutateLife(runID string, from, to Phase, collect func() []delivery, commit func(), check func() error) error {
	m.mu.Lock()
	defer m.unlock()
	if err := m.gateLocked(runID); err != nil {
		return err
	}
	if from != "" && m.phase != from {
		return transitionError(m.phase, to)
	}
	if !canTransition(m.phase, to) {
		return transitionError(m.phase, to)
	}
	if check != nil {
		// The roster can change while the intent is synced. Never queue a
		// different fleet. The already-written intent remains conservative.
		if err := check(); err != nil {
			return err
		}
	}
	var frames []delivery
	if collect != nil {
		frames = collect()
	}
	next := m.stateVersion + 1
	for _, d := range frames {
		if cmd := d.frame.GetScenarioCommand(); cmd != nil {
			cmd.StateVersion = next
		}
	}
	if err := pushAll(frames); err != nil {
		return err
	}
	if err := m.transitionLocked(to); err != nil {
		return err
	}
	if commit != nil {
		commit()
	}
	return nil
}

// preparedRosterLocked snapshots the live prepared holders of all fixed slots.
// It never depends on the CLI's earlier Progress snapshot.
func (m *Manager) preparedRosterLocked(now time.Time) ([]startSlot, error) {
	roster := make([]startSlot, 0, len(m.slots))
	for i, slot := range m.slots {
		w := m.workers[slot.holder]
		if w == nil || w.evicted || !w.bound || w.slot != i || m.leaseDeadLocked(w.id, now) {
			return nil, fmt.Errorf("controller: strict start needs a live worker in slot %d", i)
		}
		if !readyForStart(w) {
			return nil, fmt.Errorf("controller: strict start needs a prepared worker in slot %d", i)
		}
		roster = append(roster, startSlot{Slot: i, WorkerID: w.id, Fence: w.token})
	}
	return roster, nil
}

func readyForStart(w *workerState) bool {
	return w != nil && w.token != 0 && w.preparedFence == w.token
}

// desiredStateLocked is the run state every heartbeat ack repeats for
// worker w, so a command frame lost with a broken stream still takes
// effect within one heartbeat.
func (m *Manager) desiredStateLocked(w *workerState, ack *workerv0.HeartbeatAck) {
	ack.StateVersion = m.stateVersion
	if m.interrupted || m.workerLost {
		// Interrupt (or a strict worker loss) sent AbortScenario; repeat
		// it as Stop so a worker that lost the frame stops its load too.
		ack.Stop = true
		return
	}
	switch m.phase {
	case PhaseRunning, PhasePaused, PhaseFinalizing:
		if !m.startAt.IsZero() && w.bound && !w.evicted {
			ack.Start = m.startFrameLocked(w, m.startAt).GetScenarioCommand().GetStart()
		}
		ack.Paused = m.phase == PhasePaused
	case PhaseAborted, PhaseFailed, PhaseCompleted:
		ack.Stop = true
	}
}

func (m *Manager) collectLocked(build func(*workerState) *workerv0.SessionFrame) []delivery {
	out := make([]delivery, 0, len(m.workers))
	now := m.now()
	for _, w := range m.workers {
		if w.evicted {
			// Its slot belongs to a replacement, and nothing drains its inbox.
			continue
		}
		if m.leaseDeadLocked(w.id, now) {
			// A worker whose lease lapsed reads nothing; a frame for it
			// would only fill its inbox. If it comes back it registers
			// again, and Register and every heartbeat ack give it the
			// current state.
			continue
		}
		out = append(out, delivery{inbox: w.inbox, id: w.id, frame: build(w)})
	}
	return out
}

// pushAll queues every strict frame or none: it checks each inbox has room
// for all of its strict frames before queueing any. State frames replace
// queued state frames and are skipped for an inbox that is still full;
// urgent frames always go in (see deliveryMode).
func pushAll(frames []delivery) error {
	need := map[*frameQueue]int{}
	for _, d := range frames {
		if d.inbox == nil || d.frame == nil {
			return fmt.Errorf("controller: worker %s has no inbox", d.id)
		}
		if d.mode == deliverStrict {
			need[d.inbox]++
		}
	}
	for _, d := range frames {
		if d.mode == deliverStrict && !d.inbox.room(need[d.inbox]) {
			return fmt.Errorf("controller: worker %s inbox full", d.id)
		}
	}
	urgent := map[*frameQueue]bool{}
	for _, d := range frames {
		switch d.mode {
		case deliverUrgent:
			if !urgent[d.inbox] {
				urgent[d.inbox] = true
				d.inbox.dropCommands()
			}
			d.inbox.pushForce(d.frame)
		case deliverState:
			d.inbox.pushState(d.frame)
		default:
			d.inbox.push(d.frame)
		}
	}
	return nil
}

func (m *Manager) gateLocked(runID string) error {
	if m.runID == "" {
		return ErrRunNotOpen
	}
	if runID != m.runID {
		return ErrUnknownRun
	}
	return nil
}

func (m *Manager) transitionLocked(to Phase) error {
	if !canTransition(m.phase, to) {
		return transitionError(m.phase, to)
	}
	m.phase = to
	m.stateVersion++
	return nil
}

func canTransition(from, to Phase) bool {
	switch from {
	case PhaseCreated:
		return to == PhaseValidated
	case PhaseValidated:
		return to == PhaseRunning || to == PhaseAborted || to == PhaseFailed
	case PhaseRunning:
		return to == PhasePaused || to == PhaseFinalizing || to == PhaseAborted || to == PhaseFailed
	case PhasePaused:
		return to == PhaseRunning || to == PhaseFinalizing || to == PhaseAborted || to == PhaseFailed
	case PhaseFinalizing:
		return to == PhaseCompleted || to == PhaseFailed
	default:
		return false
	}
}

func transitionError(from, to Phase) error {
	return fmt.Errorf("%w %s -> %s", ErrIllegalTransition, from, to)
}

// PlanRunID is the run id the controller and workers derive from plan: its
// header name, or "run". A join token's subject must equal it.
func PlanRunID(plan *planv0.Plan) string { return planRunID(plan) }

func planRunID(plan *planv0.Plan) string {
	if n := plan.GetHeader().GetName(); n != "" {
		return n
	}
	return "run"
}

// checkRunID refuses a run id that is not a safe single path element: the
// id names the run's directory under the evidence root (dir/runID/merged,
// dir/runID/workers), so "..", a separator or a control character could
// place evidence outside it.
func checkRunID(runID string) error {
	ok := runID != "" && runID != "." && runID != ".." && filepath.IsLocal(runID) &&
		!strings.ContainsAny(runID, `/\`)
	if ok {
		for _, r := range runID {
			if unicode.IsControl(r) {
				ok = false
				break
			}
		}
	}
	if !ok {
		return fmt.Errorf("controller: run id %q (the plan name) is not a safe directory name: it must be one path element, not \".\" or \"..\", without '/', '\\' or control characters", runID)
	}
	return nil
}

// NewEvidenceID is a run's evidence id: the run id, the UTC time and a
// random suffix, as in checkout-20261219T053800Z-3f9a0c41. It names the
// run's directory under the evidence root and the merged run.json's
// run_id, so every run of a plan keeps its own evidence and history id.
func NewEvidenceID(runID string, now time.Time) string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%s-%s", runID, now.UTC().Format("20060102T150405Z"), hex.EncodeToString(b[:]))
}

// claimEvidenceDir creates <dir>/<id> and returns id. A given id that
// exists is refused (evidence is never overwritten); with none given, ids
// from gen are tried until one is new.
func claimEvidenceDir(dir, id string, gen func() string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("controller: evidence dir: %w", err)
	}
	for range 16 {
		try := id
		if try == "" {
			try = gen()
		}
		err := os.Mkdir(filepath.Join(dir, try), 0o755)
		if err == nil {
			return try, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return "", fmt.Errorf("controller: evidence dir: %w", err)
		}
		if id != "" {
			return "", fmt.Errorf("controller: evidence for run %q already exists under %s; it is never overwritten", id, dir)
		}
	}
	return "", fmt.Errorf("controller: no free evidence id under %s", dir)
}

// EvidenceID is the open run's evidence id (see NewEvidenceID), or "".
func (m *Manager) EvidenceID() string {
	m.mu.Lock()
	defer m.unlock()
	return m.evidenceID
}

// hardEndDuration reads Header.HardEndUnixNano as a duration when it is at
// least one second. Smaller, zero, and negative values use 30s.
func hardEndDuration(plan *planv0.Plan) time.Duration {
	n := plan.GetHeader().GetHardEndUnixNano()
	if n >= minHardEndNanos {
		return time.Duration(n)
	}
	return defaultHardEnd
}

// startFrame carries the shared start instant and the absolute hard end, so a
// worker that joins late (a replacement, say) runs only the time that is left.
func startFrame(scenario uint32, when time.Time, hardEnd time.Duration, budget uint64) *workerv0.SessionFrame {
	return scenarioFrame(&workerv0.ScenarioCommand{
		Command: &workerv0.ScenarioCommand_Start{
			Start: &workerv0.StartScenario{
				ScenarioIndex:          scenario,
				ScheduledStartUnixNano: when.UnixNano(),
				HardEndUnixNano:        when.Add(hardEnd).UnixNano(),
				MaxArrivals:            budget,
			},
		},
	})
}

func pauseFrame() *workerv0.SessionFrame {
	return scenarioFrame(&workerv0.ScenarioCommand{
		Command: &workerv0.ScenarioCommand_Pause{
			Pause: &workerv0.PauseScenario{Reason: "pause"},
		},
	})
}

func scenarioFrame(cmd *workerv0.ScenarioCommand) *workerv0.SessionFrame {
	return &workerv0.SessionFrame{
		Frame: &workerv0.SessionFrame_ScenarioCommand{ScenarioCommand: cmd},
	}
}

func stopFrame(reason string) *workerv0.SessionFrame {
	return &workerv0.SessionFrame{
		Frame: &workerv0.SessionFrame_Stop{
			Stop: &workerv0.StopWorker{Reason: reason, GraceNano: int64(time.Second)},
		},
	}
}

func ackFrame(mono, expiry, controllerNow int64) *workerv0.SessionFrame {
	return &workerv0.SessionFrame{
		Frame: &workerv0.SessionFrame_HeartbeatAck{
			HeartbeatAck: &workerv0.HeartbeatAck{
				MonoNano:            mono,
				LeaseExpiryUnixNano: expiry,
				ControllerUnixNano:  controllerNow,
			},
		},
	}
}

// maxUploadLocked is the largest evidence upload this controller accepts.
func (m *Manager) maxUploadLocked() int {
	if m.maxUp <= 0 {
		return DefaultMaxUploadBytes
	}
	return m.maxUp
}
