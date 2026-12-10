package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Compile-time check that UnimplementedWorkerControlServer is embedded by value.
var _ workerv0.WorkerControlServer = (*Manager)(nil)

// Serve registers WorkerControl on lis and blocks until the server stops.
func (m *Manager) Serve(lis net.Listener) error {
	s := grpc.NewServer()
	workerv0.RegisterWorkerControlServer(s, m)
	m.mu.Lock()
	m.grpcSrv = s
	m.mu.Unlock()
	return s.Serve(lis)
}

// Stop unblocks Serve.
func (m *Manager) Stop() {
	m.mu.Lock()
	s := m.grpcSrv
	m.mu.Unlock()
	if s != nil {
		s.Stop()
	}
}

// Register checks the worker token, plan digest, and worker limit, then grants a lease.
func (m *Manager) Register(ctx context.Context, req *workerv0.RegisterRequest) (*workerv0.RegisterResponse, error) {
	id, err := m.authorizeCtx(ctx, ActionRegister)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.digest) == 0 || m.runID == "" {
		return nil, status.Error(codes.FailedPrecondition, "run is not open")
	}
	if req.GetRunId() != m.runID {
		return nil, status.Error(codes.FailedPrecondition, "unknown run")
	}
	if !bytes.Equal(req.GetPlanContentDigest(), m.digest) {
		return nil, status.Error(codes.FailedPrecondition, "plan digest mismatch")
	}
	workerID := req.GetWorkerInstanceId()
	if workerID == "" {
		workerID = id.Subject
	}
	if workerID == "" {
		workerID = "worker"
	}
	now := time.Now()
	if err := CheckLimits(m.limits, m.activeCountLocked(now, workerID), 0, 0); err != nil {
		return nil, status.Error(codes.ResourceExhausted, "max workers exceeded")
	}
	w := m.workers[workerID]
	fresh := false
	if w == nil {
		w = &workerState{id: workerID, inbox: make(chan *workerv0.SessionFrame, inboxDepth)}
		m.workers[workerID] = w
		fresh = true
	}
	if !w.bound {
		got, aerr := m.assignLocked()
		if aerr != nil {
			if fresh {
				delete(m.workers, workerID)
			}
			return nil, status.Error(codes.ResourceExhausted, "worker slots are full")
		}
		w.bindings = got
		w.scenario = got[0].ScenarioIndex
		w.shard = got[0].ShardID
		w.count = got[0].ShardCount
		w.bound = true
	}
	w.subject = id.Subject
	if id.Subject != "" {
		m.bySubject[id.Subject] = workerID
	}
	token, exp := m.grantLocked(m.runID, workerID, w.scenario, w.shard, w.count, m.leaseTTL, now)
	w.token = token
	w.expiry = exp
	bindings := m.bindingProtosLocked(w.bindings)
	return &workerv0.RegisterResponse{
		WorkerId:            workerID,
		FencingToken:        token,
		LeaseExpiryUnixNano: exp.UnixNano(),
		Binding:             bindings[0],
		Bindings:            bindings,
	}, nil
}

// Session answers heartbeats and forwards queued scenario commands.
// The worker is the metadata worker-id, or the token subject when that matches
// a registered worker. The proto session frame has no worker id.
func (m *Manager) Session(stream workerv0.WorkerControl_SessionServer) error {
	ctx := stream.Context()
	id, err := m.authorizeCtx(ctx, ActionHeartbeat)
	if err != nil {
		return err
	}
	md, _ := metadata.FromIncomingContext(ctx)
	m.mu.Lock()
	w := m.lookupWorkerLocked(id, md)
	if w == nil {
		m.mu.Unlock()
		return status.Error(codes.FailedPrecondition, "unknown worker")
	}
	inbox := w.inbox
	workerID := w.id
	token := w.token
	m.mu.Unlock()

	hbCh := make(chan *workerv0.WorkerHeartbeat, 8)
	errCh := make(chan error, 1)
	go func() {
		for {
			frame, err := stream.Recv()
			if err != nil {
				errCh <- err
				return
			}
			hb := frame.GetHeartbeat()
			if hb == nil {
				continue
			}
			select {
			case hbCh <- hb:
			default:
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case err := <-errCh:
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		case hb := <-hbCh:
			exp, _ := m.Renew(workerID, token, time.Now())
			if err := stream.Send(ackFrame(hb.GetMonoNano(), exp.UnixNano())); err != nil {
				return err
			}
		case frame := <-inbox:
			if frame == nil {
				continue
			}
			if err := stream.Send(frame); err != nil {
				return err
			}
		}
	}
}

// UploadEvidence writes an active worker's bundle bytes and returns their SHA-256.
// Expired, released, and unknown workers are rejected without writing.
// Once every expected worker has uploaded, the bundles are merged.
func (m *Manager) UploadEvidence(ctx context.Context, req *workerv0.UploadEvidenceRequest) (*workerv0.UploadEvidenceResponse, error) {
	resp, ready, err := m.storeUpload(ctx, req)
	if err != nil || !ready {
		return resp, err
	}
	if err := m.mergeEvidence(); err != nil {
		return nil, status.Errorf(codes.Internal, "controller: merge evidence: %v", err)
	}
	return resp, nil
}

func (m *Manager) storeUpload(ctx context.Context, req *workerv0.UploadEvidenceRequest) (*workerv0.UploadEvidenceResponse, bool, error) {
	if _, err := m.authorizeCtx(ctx, ActionUpload); err != nil {
		return nil, false, err
	}
	if req == nil {
		return rejectedReady("missing request")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.runID != "" && req.GetRunId() != "" && req.GetRunId() != m.runID {
		return rejectedReady("unknown run")
	}
	if reason := m.leaseRejection(req.GetWorkerId(), req.GetRunId(), time.Now()); reason != "" {
		return rejectedReady(reason)
	}
	switch req.GetPayload().(type) {
	case *workerv0.UploadEvidenceRequest_BundleUri:
		return rejectedReady("uri payload rejected")
	case *workerv0.UploadEvidenceRequest_BundleBytes:
	default:
		return rejectedReady("missing bundle bytes")
	}
	body := append([]byte(nil), req.GetBundleBytes()...)
	path := m.bundlePath(req.GetRunId(), req.GetWorkerId())
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, false, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	if err := os.WriteFile(path, body, 0o644); err != nil {
		return nil, false, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	if m.uploaded == nil {
		m.uploaded = make(map[string]struct{})
	}
	m.uploaded[req.GetWorkerId()] = struct{}{}
	ready := m.uploadsCompleteLocked()
	sum := sha256.Sum256(body)
	digest := append([]byte(nil), sum[:]...)
	return &workerv0.UploadEvidenceResponse{
		Accepted:             true,
		StoredManifestDigest: digest,
	}, ready, nil
}

func (m *Manager) uploadsCompleteLocked() bool {
	need := m.expected
	if need < 1 {
		need = 1
	}
	return len(m.uploaded) >= need
}

func (m *Manager) bindingProtosLocked(asg []Assignment) []*workerv0.RunBinding {
	out := make([]*workerv0.RunBinding, len(asg))
	for i, a := range asg {
		out[i] = &workerv0.RunBinding{
			RunId:                 m.runID,
			PlanContentDigest:     append([]byte(nil), m.digest...),
			ScenarioIndex:         a.ScenarioIndex,
			HeartbeatIntervalNano: int64(m.hbEvery),
			ShardId:               a.ShardID,
			ShardCount:            a.ShardCount,
		}
	}
	return out
}

func (m *Manager) authorizeCtx(ctx context.Context, action string) (Identity, error) {
	tok, err := bearerToken(ctx)
	if err != nil {
		return Identity{}, status.Error(codes.Unauthenticated, errBadToken.Error())
	}
	id, err := ParseToken(m.secret, tok)
	if err != nil {
		return Identity{}, status.Error(codes.Unauthenticated, errBadToken.Error())
	}
	if err := Authorize(id, action); err != nil {
		return Identity{}, status.Error(codes.PermissionDenied, errUnauthorized.Error())
	}
	return id, nil
}

func bearerToken(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", errBadToken
	}
	vals := md.Get("authorization")
	if len(vals) == 0 {
		return "", errBadToken
	}
	const prefix = "Bearer "
	v := strings.TrimSpace(vals[0])
	if !strings.HasPrefix(v, prefix) {
		return "", errBadToken
	}
	tok := strings.TrimSpace(v[len(prefix):])
	if tok == "" {
		return "", errBadToken
	}
	return tok, nil
}

func (m *Manager) lookupWorkerLocked(id Identity, md metadata.MD) *workerState {
	if md != nil {
		vals := md.Get("worker-id")
		if len(vals) > 0 && vals[0] != "" {
			return m.workers[vals[0]]
		}
	}
	if id.Subject == "" {
		return nil
	}
	if wid := m.bySubject[id.Subject]; wid != "" {
		return m.workers[wid]
	}
	return m.workers[id.Subject]
}

func (m *Manager) assignLocked() ([]Assignment, error) {
	if m.expected <= 1 || len(m.assignments) == 0 {
		return []Assignment{{
			ScenarioIndex: 0,
			ShardID:       0,
			ShardCount:    1,
		}}, nil
	}
	if m.nextSlot >= m.expected {
		return nil, errors.New("controller: worker slots are full")
	}
	slot := uint32(m.nextSlot)
	m.nextSlot++
	out := make([]Assignment, 0, 1)
	for _, a := range m.assignments {
		if a.WorkerSlot == slot {
			out = append(out, a)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("controller: empty worker slot")
	}
	return out, nil
}

// activeCountLocked is the number of active workers after admitting workerID.
func (m *Manager) activeCountLocked(now time.Time, workerID string) int {
	n := 0
	already := false
	for id, l := range m.leases {
		if l.state == leaseActive && now.Before(l.expiry) {
			n++
			if id == workerID {
				already = true
			}
		}
	}
	if !already {
		n++
	}
	return n
}

func (m *Manager) bundlePath(runID, workerID string) string {
	return filepath.Join(m.dir, runID, "workers", workerID, "bundle.bin")
}

func rejectedReady(reason string) (*workerv0.UploadEvidenceResponse, bool, error) {
	return &workerv0.UploadEvidenceResponse{
		Accepted:        false,
		RejectionReason: reason,
	}, false, nil
}
