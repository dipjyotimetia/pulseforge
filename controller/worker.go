package controller

import (
	"archive/zip"
	"bytes"
	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/contracts/worker/v0/workerv0connect"
	"github.com/dipjyotimetia/pulseforge/engine/run"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
)

type dialCtxKey struct{}

// DialFunc opens a connection for RunWorker. Tests use it with a bufconn listener.
type DialFunc func(ctx context.Context, addr string) (net.Conn, error)

// WithDialer returns a context RunWorker uses instead of a plain TCP dial.
func WithDialer(ctx context.Context, dial DialFunc) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, dialCtxKey{}, dial)
}

type runOptsCtxKey struct{}

type instanceCtxKey struct{}

// WithInstanceID returns a context whose RunWorker registers as id instead of
// the token's subject. A join token names no worker, so it needs one; a pod
// name is a good choice because a replacement pod gets a new one.
func WithInstanceID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, instanceCtxKey{}, id)
}

// WithRunOptions returns a context whose RunWorker applies tune to the
// engine config after the controller's binding is filled in, for local
// settings such as the executor pool or a metrics listener.
func WithRunOptions(ctx context.Context, tune func(*run.Config)) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, runOptsCtxKey{}, tune)
}

// ExecFunc runs one worker shard. A nil exec in RunWorker calls run.Execute.
type ExecFunc func(context.Context, run.Config) (run.Summary, error)

// sessionRetryFor bounds how long a worker keeps reopening a broken Session
// stream. The lease lapses after its TTL without heartbeats, and the
// controller then fails the slot over, so retrying far past that only
// delays the error.
var sessionRetryFor = 2 * time.Minute

// RunWorker dials addr, registers, heartbeats until StartScenario, runs exec,
// and uploads a zip of the evidence directory.
// It speaks ConnectRPC over HTTP/2 (h2c in plaintext, HTTP/2 over TLS with
// WithClientTLS). addr is host:port or an http(s) URL.
// A Session stream that breaks is reopened with the same worker id, so a
// network blip does not cost the worker its Stop, Pause or Abort frames.
// Shard id, shard count, and the scenario filter come from the register binding.
// The shardID and shardCount arguments are ignored.
// exec nil selects run.Execute. HardEnd is the plan deadline with no extra cap.
func RunWorker(ctx context.Context, addr string, plan *planv0.Plan, token string, resources *workerv0.WorkerResources, _, _ uint32, exec ExecFunc) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if plan == nil {
		return fmt.Errorf("controller: nil plan")
	}
	if exec == nil {
		exec = run.Execute
	}
	client, closeIdle := newWorkerClient(ctx, addr)
	defer closeIdle()

	subject := "worker"
	if role, sub, _, ok := splitToken(token); ok && sub != "" && role != RoleJoin {
		subject = sub
	}
	if inst, _ := ctx.Value(instanceCtxKey{}).(string); inst != "" {
		subject = inst
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		return fmt.Errorf("controller: plan digest: %w", err)
	}
	auth := http.Header{}
	auth.Set("Authorization", "Bearer "+token)
	reg, err := registerWithRetry(ctx, client, auth, &workerv0.RegisterRequest{
		RunId:             planRunID(plan),
		WorkerInstanceId:  subject,
		PlanContentDigest: append([]byte(nil), sum[:]...),
		Resources:         resources,
	})
	if err != nil {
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
	ctl := newRunControl()
	sess := &workerSession{
		client:   client,
		header:   sessHeader,
		interval: interval,
		ctl:      ctl,
		done:     make(chan struct{}),
	}
	sessCtx, sessCancel := context.WithCancel(ctx)
	go sess.run(sessCtx)
	defer func() {
		sessCancel()
		<-sess.done
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-sess.done:
		return fmt.Errorf("controller: session: %w", sess.err)
	case <-ctl.stopped:
		return fmt.Errorf("controller: worker stopped before start")
	case <-ctl.started:
	}
	start := ctl.startCommand()

	outDir, err := os.MkdirTemp("", "pulseforge-worker-*")
	if err != nil {
		return fmt.Errorf("controller: temp dir: %w", err)
	}
	defer os.RemoveAll(outDir)
	binding := reg.GetBinding()
	shardID := binding.GetShardId()
	shardCount := binding.GetShardCount()
	if shardCount == 0 {
		shardCount = 1
	}
	scenarios := append([]uint32(nil), binding.GetScenarioIndices()...)
	hard := hardEndDuration(plan)
	execCtx, execCancel := context.WithCancel(ctx)
	defer execCancel()
	go func() {
		select {
		case <-ctl.stopped:
			execCancel()
		case <-execCtx.Done():
		}
	}()
	// The controller's instants are on its own clock. Shifting them by the
	// measured offset lines the shards up even when host clocks disagree.
	offset := sess.clock.offset()
	scheduled := toLocalClock(start.GetScheduledStartUnixNano(), offset)
	// Every worker of a run gets the same scheduled start. Waiting for it lines
	// up the shards' arrival processes, so the fleet-wide rate ramps together.
	if wait := startDelay(scheduled, time.Now()); wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctl.stopped:
			timer.Stop()
			return fmt.Errorf("controller: worker stopped before start")
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
	cfg := run.Config{
		Plan:          plan,
		ShardID:       shardID,
		ShardCount:    shardCount,
		Scenarios:     scenarios,
		OutDir:        outDir,
		MaxArrivals:   start.GetMaxArrivals(),
		AllowHighLoad: start.GetMaxArrivals() > 0,
		HardEnd:       hard,
		HardEndUnix:   toLocalClock(start.GetHardEndUnixNano(), offset),
		Pause:         ctl.paused.Load,
		RunID:         planRunID(plan),
	}
	if tune, _ := ctx.Value(runOptsCtxKey{}).(func(*run.Config)); tune != nil {
		tune(&cfg)
	}
	summary, err := exec(execCtx, cfg)
	if err != nil {
		return fmt.Errorf("controller: execute: %w", err)
	}
	bundleDir := summary.BundleDir
	if bundleDir == "" {
		bundleDir = outDir
	}
	zipped, err := zipDir(bundleDir)
	if err != nil {
		return fmt.Errorf("controller: zip bundle: %w", err)
	}
	if len(zipped) > DefaultMaxUploadBytes {
		return fmt.Errorf("controller: evidence bundle is %d bytes, over the %d byte upload limit", len(zipped), DefaultMaxUploadBytes)
	}
	up, err := client.UploadEvidence(withHeader(ctx, sessHeader), &workerv0.UploadEvidenceRequest{
		RunId:        reg.GetBinding().GetRunId(),
		WorkerId:     reg.GetWorkerId(),
		FencingToken: reg.GetFencingToken(),
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{
			BundleBytes: zipped,
		},
	})
	if err != nil {
		return fmt.Errorf("controller: upload: %w", err)
	}
	if up == nil || !up.GetAccepted() {
		reason := ""
		if up != nil {
			reason = up.GetRejectionReason()
		}
		return fmt.Errorf("controller: evidence rejected: %s", reason)
	}
	return nil
}

// newWorkerClient builds the worker's ConnectRPC client. Session is a bidi
// stream, which needs HTTP/2: prior-knowledge h2c in plaintext, or HTTP/2
// negotiated over TLS. HTTP/2 pings find a dead connection so a broken
// stream errors out and the session reconnects.
func newWorkerClient(ctx context.Context, addr string) (workerv0connect.WorkerControlClient, func()) {
	tlsCfg, _ := ctx.Value(tlsCtxKey{}).(*tls.Config)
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
	if dial, _ := ctx.Value(dialCtxKey{}).(DialFunc); dial != nil {
		tr.DialContext = func(ctx context.Context, _, addr string) (net.Conn, error) { return dial(ctx, addr) }
	} else {
		d := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
		tr.DialContext = d.DialContext
	}
	httpClient := &http.Client{Transport: tr}
	base := controllerURL(addr, tlsCfg != nil)
	client := workerv0connect.NewWorkerControlClient(connect.NewClient(connecthttp.NewTransport(httpClient, base)))
	return client, tr.CloseIdleConnections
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
	client   workerv0connect.WorkerControlClient
	header   http.Header
	interval time.Duration
	ctl      *runControl
	clock    clockEstimator
	done     chan struct{}
	err      error
	// reconnects counts streams opened after the first.
	reconnects atomic.Int64
}

func (s *workerSession) run(ctx context.Context) {
	defer close(s.done)
	backoff := 100 * time.Millisecond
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
			s.err = err
			return
		}
		if delivered {
			// The stream worked for a while; start the outage clock afresh.
			downSince = time.Time{}
			backoff = 100 * time.Millisecond
		}
		if downSince.IsZero() {
			downSince = time.Now()
		}
		if time.Since(downSince) > sessionRetryFor {
			if err == nil {
				err = io.EOF
			}
			s.err = err
			return
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			s.err = ctx.Err()
			return
		case <-timer.C:
		}
		if backoff < 2*time.Second {
			backoff *= 2
		}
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
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		<-sctx.Done()
		_ = stream.Close()
	}()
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
		delivered = true
		if ack := frame.GetHeartbeatAck(); ack != nil {
			s.clock.observe(ack.GetMonoNano(), ack.GetControllerUnixNano(), time.Now().UnixNano())
			s.ctl.applyAck(ack)
			continue
		}
		s.ctl.applyFrame(frame)
	}
}

func (s *workerSession) heartbeat() *workerv0.SessionFrame {
	hb := &workerv0.WorkerHeartbeat{MonoNano: time.Now().UnixNano()}
	if off, rtt, ok := s.clock.best(); ok {
		hb.ClockOffsetNano = int64(off)
		hb.ClockRttNano = int64(rtt)
		hb.ClockMeasured = true
	}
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

// registerRetryFor bounds how long a worker keeps retrying Register while the
// controller is not up yet (Unavailable) or every slot is held by a live
// worker (ResourceExhausted). A replacement worker waits here until the dead
// holder's lease lapses and its slot frees up.
var registerRetryFor = 2 * time.Minute

func registerWithRetry(ctx context.Context, client workerv0connect.WorkerControlClient, header http.Header, req *workerv0.RegisterRequest) (*workerv0.RegisterResponse, error) {
	deadline := time.Now().Add(registerRetryFor)
	backoff := 250 * time.Millisecond
	for {
		reg, err := client.Register(withHeader(ctx, header), req)
		if err == nil {
			return reg, nil
		}
		code := connect.CodeOf(err)
		if code != connect.CodeUnavailable && code != connect.CodeResourceExhausted {
			return nil, err
		}
		if time.Now().Add(backoff).After(deadline) {
			return nil, err
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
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

func zipDir(dir string) ([]byte, error) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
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
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			defer f.Close()
			_, err = io.Copy(w, f)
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
	return buf.Bytes(), nil
}

// runControl is the worker's view of the run state, fed by command frames
// and by the state every heartbeat ack repeats. A version orders the two:
// state older than what was already applied is ignored, so a stale ack
// cannot undo a newer Pause or Resume. started and stopped close once.
type runControl struct {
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
	if f.GetStop() != nil {
		c.stopLocked()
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
		c.paused.Store(true)
	case cmd.GetResume() != nil:
		c.paused.Store(false)
	case cmd.GetAbort() != nil:
		c.stopLocked()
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
		c.stopLocked()
		return
	}
	if a.GetStart() != nil {
		c.startLocked(a.GetStart())
		c.paused.Store(a.GetPaused())
	}
}

func (c *runControl) startLocked(s *workerv0.StartScenario) {
	if c.start != nil {
		return
	}
	c.start = s
	close(c.started)
}

func (c *runControl) stopLocked() {
	select {
	case <-c.stopped:
	default:
		close(c.stopped)
	}
}

func (c *runControl) startCommand() *workerv0.StartScenario {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.start
}
