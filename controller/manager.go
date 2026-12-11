package controller

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"github.com/dipjyotimetia/pulseforge/engine/scheduler"
	"net/http"
	"sync"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/engine/verdict"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"google.golang.org/protobuf/proto"
)

const (
	defaultLeaseTTL  = 15 * time.Second
	defaultHeartbeat = time.Second
	defaultHardEnd   = 30 * time.Second
	minHardEndNanos  = int64(time.Second)
	inboxDepth       = 32
	// defaultStartLead is how far ahead of Start a multi-worker run schedules
	// its common start instant, so every worker begins its arrival process
	// together instead of whenever its StartScenario frame happens to arrive.
	defaultStartLead = 2 * time.Second
	// maxStartWait bounds how long a worker sleeps for a scheduled start, so a
	// skewed controller clock cannot park a worker indefinitely.
	maxStartWait = time.Minute
)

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
	LeaseTTL        time.Duration
	// StartLead delays the scheduled start sent with StartScenario. Zero uses
	// 2s when more than one worker is expected and no delay otherwise. A
	// negative value disables the delay.
	StartLead time.Duration
	// MaxArrivals is the per-scenario arrival budget for the fleet, sent to
	// every worker with StartScenario. Zero keeps the workers' default cap.
	MaxArrivals uint64
	// TLS serves WorkerControl over TLS. Nil serves plaintext.
	TLS *tls.Config
	// MaxUploadBytes bounds one evidence upload. Zero uses
	// DefaultMaxUploadBytes.
	MaxUploadBytes int
	// MaxClockSkew makes the fleet verdict invalid when any worker's clock
	// offset from the controller cannot be pinned down tighter than this
	// (half its best heartbeat round trip), or was never measured. Workers
	// already shift the scheduled start by the measured offset; this bound
	// is on what remains. Zero only records the measurements.
	MaxClockSkew time.Duration
}

// Manager owns one run, its worker leases, and the WorkerControl server.
type Manager struct {
	workerv0.UnimplementedWorkerControlServer

	mu sync.Mutex

	dir      string
	secret   string
	limits   Limits
	expected int
	leaseTTL time.Duration
	hbEvery  time.Duration
	lead     time.Duration
	budget   uint64
	tlsCfg   *tls.Config
	maxUp    int
	// fleetVersion and fleetData are the engine build and data digest the
	// first registered worker reported; later workers must match.
	fleetVersion string
	fleetData    []byte
	maxSkew      time.Duration
	// stateVersion counts phase changes. Command frames and heartbeat acks
	// carry it so a worker can tell new state from old.
	stateVersion uint64

	runID    string
	phase    Phase
	plan     *planv0.Plan
	digest   []byte
	openedAt time.Time
	// startAt is the scheduled start instant sent to workers. The hard end
	// deadline counts from it, not from Open.
	startAt time.Time
	hardEnd time.Duration
	httpSrv *http.Server

	workers     map[string]*workerState
	bySubject   map[string]string
	leases      map[string]*lease
	fence       map[shardKey]uint64
	assignments []Assignment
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
	report         *verdict.Report
}

// slotState is one expected worker position and its current holder.
type slotState struct {
	holder   string
	uploaded bool
}

// boundShard is one scenario partition owned by a worker.
type boundShard struct {
	scenario uint32
	shard    uint32
	count    uint32
}

type workerState struct {
	// slot is the index into Manager.slots, or -1 when no worker count is expected.
	slot int
	// evicted is set when the slot was handed to a replacement. An evicted
	// worker that registers again competes for a free slot like a new one.
	evicted  bool
	id       string
	subject  string
	shards   []boundShard
	scenario uint32
	shard    uint32
	count    uint32
	bound    bool
	token    uint64
	expiry   time.Time
	inbox    *frameQueue
	// One Session stream serves a worker at a time. A newer stream cancels
	// the older one through sessCancel; sessGen tells them apart.
	sessGen    uint64
	sessCancel context.CancelFunc
	// Last heartbeat and what it reported, for Status.
	lastHeartbeat time.Time
	inFlight      uint32
	cpu           float64
	// The worker's latest clock measurement: controller minus worker.
	clockOffset   time.Duration
	clockRTT      time.Duration
	clockMeasured bool
}

type delivery struct {
	inbox *frameQueue
	id    string
	frame *workerv0.SessionFrame
}

// New returns a manager in the created phase.
func New(opts Options) *Manager {
	ttl := opts.LeaseTTL
	if ttl <= 0 {
		ttl = defaultLeaseTTL
	}
	lead := opts.StartLead
	switch {
	case lead < 0:
		lead = 0
	case lead == 0 && opts.ExpectedWorkers > 1:
		lead = defaultStartLead
	}
	return &Manager{
		dir:       opts.Dir,
		secret:    opts.Secret,
		limits:    opts.Limits,
		expected:  opts.ExpectedWorkers,
		leaseTTL:  ttl,
		hbEvery:   defaultHeartbeat,
		lead:      lead,
		budget:    opts.MaxArrivals,
		tlsCfg:    opts.TLS,
		maxUp:     opts.MaxUploadBytes,
		maxSkew:   opts.MaxClockSkew,
		phase:     PhaseCreated,
		workers:   make(map[string]*workerState),
		bySubject: make(map[string]string),
		leases:    make(map[string]*lease),
		fence:     make(map[shardKey]uint64),
		bundles:   make(map[string]storedEvidence),
	}
}

// Open stores the plan and moves created to validated.
// An empty header digest is stamped with canonical.Digest. A mismatch returns
// an error and leaves the phase unchanged. Limits are checked before validation.
func (m *Manager) Open(id Identity, plan *planv0.Plan) error {
	if err := Authorize(id, ActionOpen); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !canTransition(m.phase, PhaseValidated) {
		return transitionError(m.phase, PhaseValidated)
	}
	if plan == nil {
		return fmt.Errorf("controller: nil plan")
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
	nScen := len(plan.GetScenarios())
	if nScen < 1 {
		nScen = 1
	}
	var asg []Assignment
	if m.expected > 1 {
		asg, err = Assign(m.expected, nScen)
		if err != nil {
			return err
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
	m.runID = planRunID(plan)
	m.openedAt = time.Now()
	m.startAt = time.Time{}
	m.hardEnd = hard
	m.assignments = asg
	m.slots = nil
	if m.expected >= 1 {
		m.slots = make([]slotState, m.expected)
	}
	m.failovers = 0
	m.report = nil
	m.phase = PhaseValidated
	m.stateVersion++
	return nil
}

// Start moves a validated run to running and queues StartScenario.
// Every worker gets the same scheduled start instant, now plus the start lead,
// and the hard end deadline counts from that instant. Workers that register
// after Start get the same StartScenario on registration.
// Queueing, the start instant and the phase change happen under one lock,
// so a worker that registers meanwhile gets the frame exactly once. A full
// inbox returns an error, queues nothing and leaves the phase validated.
func (m *Manager) Start(id Identity, runID string) error {
	var at time.Time
	return m.mutate(id, ActionStart, runID, PhaseValidated, PhaseRunning, func() []delivery {
		at = time.Now().Add(m.lead)
		return m.collectLocked(func(w *workerState) *workerv0.SessionFrame {
			return startFrame(w.scenario, at, m.hardEnd, m.budget)
		})
	}, func() { m.startAt = at })
}

// Pause moves running to paused and queues PauseScenario.
func (m *Manager) Pause(id Identity, runID string) error {
	return m.mutate(id, ActionPause, runID, PhaseRunning, PhasePaused, func() []delivery {
		return m.collectLocked(func(w *workerState) *workerv0.SessionFrame {
			return pauseFrame()
		})
	}, nil)
}

// Resume moves paused to running and queues ResumeScenario.
func (m *Manager) Resume(id Identity, runID string) error {
	return m.mutate(id, ActionResume, runID, PhasePaused, PhaseRunning, func() []delivery {
		return m.collectLocked(func(w *workerState) *workerv0.SessionFrame {
			return scenarioFrame(&workerv0.ScenarioCommand{
				Command: &workerv0.ScenarioCommand_Resume{
					Resume: &workerv0.ResumeScenario{},
				},
			})
		})
	}, nil)
}

// Abort moves the run to aborted and queues AbortScenario plus StopWorker.
func (m *Manager) Abort(id Identity, runID string) error {
	return m.mutate(id, ActionAbort, runID, "", PhaseAborted, func() []delivery {
		var out []delivery
		for _, w := range m.workers {
			if w.evicted {
				continue
			}
			out = append(out, delivery{inbox: w.inbox, id: w.id, frame: scenarioFrame(&workerv0.ScenarioCommand{
				Command: &workerv0.ScenarioCommand_Abort{
					Abort: &workerv0.AbortScenario{Reason: "abort"},
				},
			})})
			out = append(out, delivery{inbox: w.inbox, id: w.id, frame: stopFrame("abort")})
		}
		return out
	}, nil)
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

func (m *Manager) finish(id Identity, runID string, partial bool) error {
	if err := Authorize(id, ActionFinish); err != nil {
		return err
	}
	m.mu.Lock()
	if err := m.gateLocked(runID); err != nil {
		m.mu.Unlock()
		return err
	}
	if m.phase != PhaseRunning && m.phase != PhasePaused && m.phase != PhaseFinalizing {
		err := transitionError(m.phase, PhaseFinalizing)
		m.mu.Unlock()
		return err
	}
	if err := m.mergeAndWriteLocked(partial); err != nil {
		m.mu.Unlock()
		return err
	}
	frames := m.collectLocked(func(w *workerState) *workerv0.SessionFrame {
		return stopFrame("finish")
	})
	if m.phase != PhaseFinalizing {
		if err := m.transitionLocked(PhaseFinalizing); err != nil {
			m.mu.Unlock()
			return err
		}
	}
	if err := m.transitionLocked(PhaseCompleted); err != nil {
		m.mu.Unlock()
		return err
	}
	m.mu.Unlock()
	return pushAll(frames)
}

// Fail moves the run to failed when that transition is legal.
func (m *Manager) Fail(id Identity, runID string) error {
	return m.mutate(id, ActionFail, runID, "", PhaseFailed, nil, nil)
}

// MergedCounters is the counter map written by the last successful Finish.
func (m *Manager) MergedCounters() map[string]uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]uint64, len(m.merged))
	for k, v := range m.merged {
		out[k] = v
	}
	return out
}

// MergedHistograms returns copies of the fleet's merged latency
// histograms from the last successful Finish.
func (m *Manager) MergedHistograms() map[string]*hdr.Histogram {
	m.mu.Lock()
	defer m.mu.Unlock()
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
	defer m.mu.Unlock()
	j := m.mergedJourneys
	return j.GetJourneysStarted(), j.GetJourneysCompleted(), j.GetJourneysFailed(), j.GetJourneysInterrupted(), m.mergedSpan
}

// Report is the fleet verdict computed by the last successful Finish.
// ok is false before then.
func (m *Manager) Report() (verdict.Report, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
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
	// Uploaded counts slots whose holder has uploaded evidence. With no
	// expected count it is the number of uploads.
	Uploaded  int
	Failovers int
	// Deadline is the hard end; zero before Start.
	Deadline time.Time
}

// Progress reports the run phase and how many worker slots are filled.
func (m *Manager) Progress(now time.Time) Progress {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := Progress{Phase: m.phase, Slots: len(m.slots), Failovers: m.failovers}
	if !m.startAt.IsZero() {
		p.Deadline = m.startAt.Add(m.hardEnd)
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
		case sl.holder != "" && !m.leaseDeadLocked(sl.holder, now):
			p.Registered++
		}
	}
	return p
}

// Tick expires due leases, then moves running or paused to finalizing once now
// is past the hard end, counted from the scheduled start.
func (m *Manager) Tick(now time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expireDueLocked(now)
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
	return m.transitionLocked(PhaseFinalizing)
}

// Phase reports the run phase. The caller must be allowed to read.
func (m *Manager) Phase(runID string, id Identity) (Phase, error) {
	if err := Authorize(id, ActionRead); err != nil {
		return "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.runID != "" && runID != m.runID {
		return "", fmt.Errorf("controller: unknown run")
	}
	return m.phase, nil
}

// WorkerAssignment returns the scenario shard stored for workerID.
func (m *Manager) WorkerAssignment(workerID string) (scenario, shard, count uint32, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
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
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.gateLocked(runID); err != nil {
		return err
	}
	if from != "" && m.phase != from {
		return transitionError(m.phase, to)
	}
	if !canTransition(m.phase, to) {
		return transitionError(m.phase, to)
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

// desiredStateLocked is the run state every heartbeat ack repeats for
// worker w, so a command frame lost with a broken stream still takes
// effect within one heartbeat.
func (m *Manager) desiredStateLocked(w *workerState, ack *workerv0.HeartbeatAck) {
	ack.StateVersion = m.stateVersion
	switch m.phase {
	case PhaseRunning, PhasePaused, PhaseFinalizing:
		if !m.startAt.IsZero() && w.bound && !w.evicted {
			ack.Start = startFrame(w.scenario, m.startAt, m.hardEnd, m.budget).GetScenarioCommand().GetStart()
		}
		ack.Paused = m.phase == PhasePaused
	case PhaseAborted, PhaseFailed:
		ack.Stop = true
	}
}

func (m *Manager) collectLocked(build func(*workerState) *workerv0.SessionFrame) []delivery {
	out := make([]delivery, 0, len(m.workers))
	for _, w := range m.workers {
		if w.evicted {
			// Its slot belongs to a replacement, and nothing drains its inbox.
			continue
		}
		out = append(out, delivery{inbox: w.inbox, id: w.id, frame: build(w)})
	}
	return out
}

// pushAll queues every frame or none: it checks each inbox has room for
// all of its frames before queueing any.
func pushAll(frames []delivery) error {
	need := map[*frameQueue]int{}
	for _, d := range frames {
		if d.inbox == nil || d.frame == nil {
			return fmt.Errorf("controller: worker %s has no inbox", d.id)
		}
		need[d.inbox]++
	}
	for _, d := range frames {
		if !d.inbox.room(need[d.inbox]) {
			return fmt.Errorf("controller: worker %s inbox full", d.id)
		}
	}
	for _, d := range frames {
		d.inbox.push(d.frame)
	}
	return nil
}

func (m *Manager) gateLocked(runID string) error {
	if m.runID == "" {
		return fmt.Errorf("controller: run is not open")
	}
	if runID != m.runID {
		return fmt.Errorf("controller: unknown run")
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
	return fmt.Errorf("controller: illegal transition %s -> %s", from, to)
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
