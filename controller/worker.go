package controller

import (
	"archive/zip"
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/engine/run"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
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

// RunWorker dials addr, registers, heartbeats until StartScenario, runs exec,
// and uploads a zip of the evidence directory.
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
	creds, _ := ctx.Value(credsCtxKey{}).(credentials.TransportCredentials)
	if creds == nil {
		creds = insecure.NewCredentials()
	}
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(DefaultMaxUploadBytes)),
	}
	if dial, _ := ctx.Value(dialCtxKey{}).(DialFunc); dial != nil {
		opts = append(opts, grpc.WithContextDialer(dial))
	}
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return fmt.Errorf("controller: dial: %w", err)
	}
	defer conn.Close()

	subject := "worker"
	if _, sub, _, ok := splitToken(token); ok && sub != "" {
		subject = sub
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		return fmt.Errorf("controller: plan digest: %w", err)
	}
	callCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	client := workerv0.NewWorkerControlClient(conn)
	reg, err := registerWithRetry(callCtx, client, &workerv0.RegisterRequest{
		RunId:             planRunID(plan),
		WorkerInstanceId:  subject,
		PlanContentDigest: append([]byte(nil), sum[:]...),
		Resources:         resources,
	})
	if err != nil {
		return fmt.Errorf("controller: register: %w", err)
	}

	sessCtx := metadata.AppendToOutgoingContext(callCtx, "worker-id", reg.GetWorkerId())
	stream, err := client.Session(sessCtx)
	if err != nil {
		return fmt.Errorf("controller: session: %w", err)
	}
	interval := time.Duration(reg.GetBinding().GetHeartbeatIntervalNano())
	if interval <= 0 {
		interval = defaultHeartbeat
	}
	hbCtx, hbCancel := context.WithCancel(ctx)
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		send := func() {
			_ = stream.Send(&workerv0.SessionFrame{
				Frame: &workerv0.SessionFrame_Heartbeat{
					Heartbeat: &workerv0.WorkerHeartbeat{MonoNano: time.Now().UnixNano()},
				},
			})
		}
		send()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				send()
			}
		}
	}()
	defer func() {
		hbCancel()
		<-hbDone
	}()

	var start *workerv0.StartScenario
	for {
		frame, err := stream.Recv()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("controller: session: %w", err)
		}
		if cmd := frame.GetScenarioCommand(); cmd != nil && cmd.GetStart() != nil {
			start = cmd.GetStart()
			break
		}
		if frame.GetStop() != nil {
			return fmt.Errorf("controller: worker stopped before start")
		}
	}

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
	stopped := make(chan struct{})
	var paused atomic.Bool
	go func() {
		for {
			frame, rerr := stream.Recv()
			if rerr != nil {
				return
			}
			if cmd := frame.GetScenarioCommand(); cmd != nil {
				switch {
				case cmd.GetPause() != nil:
					paused.Store(true)
				case cmd.GetResume() != nil:
					paused.Store(false)
				}
			}
			if frame.GetStop() != nil {
				close(stopped)
				execCancel()
				return
			}
			if cmd := frame.GetScenarioCommand(); cmd != nil && cmd.GetAbort() != nil {
				close(stopped)
				execCancel()
				return
			}
		}
	}()
	// Every worker of a run gets the same scheduled start. Waiting for it lines
	// up the shards' arrival processes, so the fleet-wide rate ramps together.
	if wait := startDelay(start.GetScheduledStartUnixNano(), time.Now()); wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-stopped:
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
		HardEndUnix:   start.GetHardEndUnixNano(),
		Pause:         paused.Load,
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
	up, err := client.UploadEvidence(sessCtx, &workerv0.UploadEvidenceRequest{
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

// registerRetryFor bounds how long a worker keeps retrying Register while the
// controller is not up yet (Unavailable) or every slot is held by a live
// worker (ResourceExhausted). A replacement worker waits here until the dead
// holder's lease lapses and its slot frees up.
var registerRetryFor = 2 * time.Minute

func registerWithRetry(ctx context.Context, client workerv0.WorkerControlClient, req *workerv0.RegisterRequest) (*workerv0.RegisterResponse, error) {
	deadline := time.Now().Add(registerRetryFor)
	backoff := 250 * time.Millisecond
	for {
		reg, err := client.Register(ctx, req)
		if err == nil {
			return reg, nil
		}
		code := status.Code(err)
		if code != codes.Unavailable && code != codes.ResourceExhausted {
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
