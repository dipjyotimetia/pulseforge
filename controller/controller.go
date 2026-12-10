// Package controller assigns scenario shards to workers with fenced leases.
// SPEC-22 and SPEC-23 are still stubs, so this follows the worker v0 proto
// and ADR-017.
package controller

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	// MetaWorkerID and MetaFence identify a session and an evidence upload.
	MetaWorkerID = "x-pulseforge-worker-id"
	MetaFence    = "x-pulseforge-fence"

	defaultLease = 2 * time.Second
)

// Run states follow the architecture diagram.
const (
	StateCreated    = "created"
	StateValidated  = "validated"
	StateRunning    = "running"
	StatePaused     = "paused"
	StateFinalizing = "finalizing"
	StateCompleted  = "completed"
	StateAborted    = "aborted"
	StateFailed     = "failed"
)

// RunSpec is one distributed run the controller will admit workers into.
type RunSpec struct {
	RunID       string
	Plan        *planv0.Plan
	ShardCount  uint32
	HardEndUnix int64
	OutDir      string
	LeaseTTL    time.Duration
}

type lease struct {
	workerID string
	token    uint64
	shard    uint32
	expiry   time.Time
	state    string // active, expired, released
	commands chan *workerv0.SessionFrame
	started  bool
}

type run struct {
	spec     RunSpec
	state    string
	digest   []byte
	nextTok  uint64
	shards   []*lease
	byWorker map[string]*lease
	uploads  map[string][]byte
	partial  bool
	paused   bool
	abort    bool
}

// Controller is an in-process WorkerControl server.
type Controller struct {
	workerv0.UnimplementedWorkerControlServer

	mu   sync.Mutex
	runs map[string]*run
	now  func() time.Time
}

// New returns a controller. now may be nil, in which case time.Now is used.
func New(now func() time.Time) *Controller {
	if now == nil {
		now = time.Now
	}
	return &Controller{runs: map[string]*run{}, now: now}
}

// Open validates the plan and moves the run to Validated.
func (c *Controller) Open(spec RunSpec) error {
	if spec.Plan == nil {
		return fmt.Errorf("controller: nil plan")
	}
	if spec.RunID == "" {
		return fmt.Errorf("controller: empty run id")
	}
	if spec.ShardCount == 0 {
		spec.ShardCount = 1
	}
	if spec.LeaseTTL <= 0 {
		spec.LeaseTTL = defaultLease
	}
	sum, err := canonical.Digest(spec.Plan)
	if err != nil {
		return err
	}
	if spec.HardEndUnix == 0 {
		raw := spec.Plan.GetHeader().GetHardEndUnixNano()
		if raw > 0 && raw < 1_000_000_000_000_000_000 {
			spec.HardEndUnix = time.Now().Add(time.Duration(raw)).UnixNano()
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.runs[spec.RunID]; ok {
		return fmt.Errorf("controller: run %s already open", spec.RunID)
	}
	c.runs[spec.RunID] = &run{
		spec:     spec,
		state:    StateValidated,
		digest:   sum[:],
		shards:   make([]*lease, spec.ShardCount),
		byWorker: map[string]*lease{},
		uploads:  map[string][]byte{},
	}
	return nil
}

// State returns the run state, or empty when the run is unknown.
func (c *Controller) State(runID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.runs[runID]
	if r == nil {
		return ""
	}
	return r.state
}

// Pause asks active workers to stop admitting arrivals.
func (c *Controller) Pause(runID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.runs[runID]
	if r == nil || r.state != StateRunning {
		return
	}
	r.paused = true
	r.state = StatePaused
	c.broadcast(r, &workerv0.SessionFrame{Frame: &workerv0.SessionFrame_ScenarioCommand{
		ScenarioCommand: &workerv0.ScenarioCommand{Command: &workerv0.ScenarioCommand_Pause{
			Pause: &workerv0.PauseScenario{Reason: "operator"},
		}},
	}})
}

// Resume continues a paused run.
func (c *Controller) Resume(runID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.runs[runID]
	if r == nil || r.state != StatePaused {
		return
	}
	r.paused = false
	r.state = StateRunning
	c.broadcast(r, &workerv0.SessionFrame{Frame: &workerv0.SessionFrame_ScenarioCommand{
		ScenarioCommand: &workerv0.ScenarioCommand{Command: &workerv0.ScenarioCommand_Resume{
			Resume: &workerv0.ResumeScenario{},
		}},
	}})
}

// Abort moves the run to Aborted and tells workers to stop.
func (c *Controller) Abort(runID, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.runs[runID]
	if r == nil || terminal(r.state) {
		return
	}
	r.abort = true
	r.state = StateAborted
	c.broadcast(r, stopFrame(reason))
}

func (c *Controller) broadcast(r *run, frame *workerv0.SessionFrame) {
	for _, lease := range r.shards {
		if lease == nil || lease.state != "active" || lease.commands == nil {
			continue
		}
		select {
		case lease.commands <- frame:
		default:
		}
	}
}

// ExpireDue frees shards whose lease expiry is at or before now.
func (c *Controller) ExpireDue(now time.Time) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, r := range c.runs {
		for i, lease := range r.shards {
			if lease == nil || lease.state != "active" {
				continue
			}
			if !lease.expiry.After(now) {
				lease.state = "expired"
				r.shards[i] = nil
				n++
			}
		}
	}
	return n
}

// Register grants one free shard. A digest mismatch or a full assignment is rejected.
func (c *Controller) Register(_ context.Context, req *workerv0.RegisterRequest) (*workerv0.RegisterResponse, error) {
	if req == nil || req.GetRunId() == "" {
		return nil, status.Error(codes.InvalidArgument, "run_id required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.runs[req.GetRunId()]
	if r == nil {
		return nil, status.Error(codes.NotFound, "unknown run")
	}
	if !bytesEqual(r.digest, req.GetPlanContentDigest()) {
		return nil, status.Error(codes.FailedPrecondition, "plan digest mismatch")
	}
	var shard int = -1
	for i, held := range r.shards {
		if held == nil {
			shard = i
			break
		}
	}
	if shard < 0 {
		return nil, status.Error(codes.ResourceExhausted, "no free shard")
	}
	r.nextTok++
	id := fmt.Sprintf("%s-%d", req.GetWorkerInstanceId(), r.nextTok)
	if req.GetWorkerInstanceId() == "" {
		id = fmt.Sprintf("worker-%d", r.nextTok)
	}
	lease := &lease{
		workerID: id,
		token:    r.nextTok,
		shard:    uint32(shard),
		expiry:   c.now().Add(r.spec.LeaseTTL),
		state:    "active",
		commands: make(chan *workerv0.SessionFrame, 4),
	}
	r.shards[shard] = lease
	r.byWorker[id] = lease
	if r.state == StateValidated {
		r.state = StateRunning
	}
	return &workerv0.RegisterResponse{
		WorkerId:            id,
		FencingToken:        lease.token,
		LeaseExpiryUnixNano: lease.expiry.UnixNano(),
		Binding: &workerv0.RunBinding{
			RunId:                 r.spec.RunID,
			PlanContentDigest:     append([]byte(nil), r.digest...),
			ScenarioIndex:         uint32(shard),
			HeartbeatIntervalNano: int64(r.spec.LeaseTTL / 2),
		},
	}, nil
}

// Session renews the lease and delivers start, pause, resume, and stop commands.
func (c *Controller) Session(stream grpc.BidiStreamingServer[workerv0.SessionFrame, workerv0.SessionFrame]) error {
	workerID, token, err := identity(stream.Context())
	if err != nil {
		return err
	}
	lease, r := c.sessionLease(workerID, token)
	if lease == nil {
		return status.Error(codes.PermissionDenied, "stale fence")
	}
	start := &workerv0.SessionFrame{Frame: &workerv0.SessionFrame_ScenarioCommand{
		ScenarioCommand: &workerv0.ScenarioCommand{Command: &workerv0.ScenarioCommand_Start{
			Start: &workerv0.StartScenario{
				ScenarioIndex:          lease.shard,
				ScheduledStartUnixNano: c.now().UnixNano(),
				HardEndUnixNano:        r.spec.HardEndUnix,
			},
		}},
	}}
	if err := stream.Send(start); err != nil {
		return err
	}
	incoming := make(chan *workerv0.SessionFrame, 4)
	errCh := make(chan error, 1)
	go func() {
		for {
			frame, err := stream.Recv()
			if err != nil {
				errCh <- err
				return
			}
			incoming <- frame
		}
	}()
	for {
		select {
		case frame := <-incoming:
			if hb := frame.GetHeartbeat(); hb != nil {
				exp, ok := c.renew(workerID, token)
				if !ok {
					_ = stream.Send(stopFrame("lease expired"))
					return nil
				}
				if err := stream.Send(&workerv0.SessionFrame{Frame: &workerv0.SessionFrame_HeartbeatAck{
					HeartbeatAck: &workerv0.HeartbeatAck{
						MonoNano:            hb.GetMonoNano(),
						LeaseExpiryUnixNano: exp,
					},
				}}); err != nil {
					return err
				}
			}
		case cmd := <-lease.commands:
			if err := stream.Send(cmd); err != nil {
				return err
			}
			if cmd.GetStop() != nil {
				return nil
			}
		case err := <-errCh:
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}

// UploadEvidence accepts a bundle from the current fencing token only.
func (c *Controller) UploadEvidence(ctx context.Context, req *workerv0.UploadEvidenceRequest) (*workerv0.UploadEvidenceResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty upload")
	}
	_, token, err := identity(ctx)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.runs[req.GetRunId()]
	if r == nil {
		return &workerv0.UploadEvidenceResponse{Accepted: false, RejectionReason: "unknown run"}, nil
	}
	lease := r.byWorker[req.GetWorkerId()]
	if lease == nil || lease.token != token || lease.state != "active" {
		return &workerv0.UploadEvidenceResponse{Accepted: false, RejectionReason: "stale fence"}, nil
	}
	payload := req.GetBundleBytes()
	if len(payload) == 0 {
		return &workerv0.UploadEvidenceResponse{Accepted: false, RejectionReason: "empty bundle"}, nil
	}
	sum := sha256.Sum256(payload)
	if md := req.GetManifestDigest(); len(md) > 0 && !bytesEqual(md, sum[:]) {
		return &workerv0.UploadEvidenceResponse{Accepted: false, RejectionReason: "manifest digest mismatch"}, nil
	}
	r.uploads[req.GetWorkerId()] = append([]byte(nil), payload...)
	return &workerv0.UploadEvidenceResponse{Accepted: true, StoredManifestDigest: sum[:]}, nil
}

// Finalize merges uploaded bundles and moves the run to a terminal state.
// A hard end always finalizes, including when some shards never uploaded.
func (c *Controller) Finalize(runID string) error {
	c.mu.Lock()
	r := c.runs[runID]
	if r == nil {
		c.mu.Unlock()
		return fmt.Errorf("controller: unknown run %s", runID)
	}
	if terminal(r.state) && r.state != StateFinalizing {
		c.mu.Unlock()
		return nil
	}
	if !r.abort {
		r.state = StateFinalizing
	}
	parts := make([][]byte, 0, len(r.uploads))
	for _, p := range r.uploads {
		parts = append(parts, p)
	}
	partial := len(parts) < int(r.spec.ShardCount)
	r.partial = partial
	spec := r.spec
	plan := r.spec.Plan
	aborted := r.abort
	c.mu.Unlock()

	if spec.OutDir != "" && len(parts) > 0 {
		if err := mergeBundles(spec.OutDir, plan, spec.RunID, parts, partial); err != nil {
			c.mu.Lock()
			if !aborted {
				r.state = StateFailed
			}
			c.mu.Unlock()
			return err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if aborted {
		r.state = StateAborted
		return nil
	}
	if len(parts) == 0 {
		r.state = StateFailed
		return nil
	}
	r.state = StateCompleted
	return nil
}

// Serve listens until the server stops.
func (c *Controller) Serve(lis net.Listener) (*grpc.Server, error) {
	srv := grpc.NewServer()
	workerv0.RegisterWorkerControlServer(srv, c)
	go func() { _ = srv.Serve(lis) }()
	return srv, nil
}

// Wait blocks until every shard has uploaded or the hard end has passed, then finalizes.
func (c *Controller) Wait(ctx context.Context, runID string) error {
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = c.Finalize(runID)
			return ctx.Err()
		case <-tick.C:
			c.mu.Lock()
			r := c.runs[runID]
			if r == nil {
				c.mu.Unlock()
				return fmt.Errorf("controller: unknown run %s", runID)
			}
			ready := len(r.uploads) >= int(r.spec.ShardCount) && r.spec.ShardCount > 0
			ended := r.spec.HardEndUnix > 0 && c.now().UnixNano() > r.spec.HardEndUnix
			c.mu.Unlock()
			if ready || ended {
				return c.Finalize(runID)
			}
		}
	}
}

func (c *Controller) sessionLease(workerID string, token uint64) (*lease, *run) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range c.runs {
		lease := r.byWorker[workerID]
		if lease == nil || lease.token != token || lease.state != "active" {
			continue
		}
		if !lease.expiry.After(c.now()) {
			lease.state = "expired"
			if int(lease.shard) < len(r.shards) && r.shards[lease.shard] == lease {
				r.shards[lease.shard] = nil
			}
			return nil, nil
		}
		return lease, r
	}
	return nil, nil
}

func (c *Controller) renew(workerID string, token uint64) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range c.runs {
		lease := r.byWorker[workerID]
		if lease == nil || lease.token != token || lease.state != "active" {
			continue
		}
		if !lease.expiry.After(c.now()) {
			lease.state = "expired"
			if int(lease.shard) < len(r.shards) && r.shards[lease.shard] == lease {
				r.shards[lease.shard] = nil
			}
			return 0, false
		}
		lease.expiry = c.now().Add(r.spec.LeaseTTL)
		return lease.expiry.UnixNano(), true
	}
	return 0, false
}

func identity(ctx context.Context) (string, uint64, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", 0, status.Error(codes.Unauthenticated, "missing metadata")
	}
	ids := md.Get(MetaWorkerID)
	fences := md.Get(MetaFence)
	if len(ids) == 0 || ids[0] == "" || len(fences) == 0 {
		return "", 0, status.Error(codes.Unauthenticated, "missing worker identity")
	}
	token, err := strconv.ParseUint(fences[0], 10, 64)
	if err != nil {
		return "", 0, status.Error(codes.InvalidArgument, "bad fencing token")
	}
	return ids[0], token, nil
}

func stopFrame(reason string) *workerv0.SessionFrame {
	return &workerv0.SessionFrame{Frame: &workerv0.SessionFrame_Stop{
		Stop: &workerv0.StopWorker{Reason: reason},
	}}
}

func terminal(state string) bool {
	switch state {
	case StateCompleted, StateAborted, StateFailed, StateFinalizing:
		return true
	default:
		return false
	}
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
