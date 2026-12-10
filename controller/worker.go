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
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/engine/run"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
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

// ExecFunc runs one worker shard. A nil exec in RunWorker calls run.Execute.
type ExecFunc func(context.Context, run.Config) (run.Summary, error)

// RunWorker dials addr, registers, heartbeats until StartScenario, runs exec,
// and uploads a zip of the evidence directory.
// The controller binding chooses the scenario allowlist and shard. shardID and
// shardCount are ignored.
// exec nil selects run.Execute. The plan hard end is the run deadline.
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
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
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
	reg, err := client.Register(callCtx, &workerv0.RegisterRequest{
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

	for {
		frame, err := stream.Recv()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("controller: session: %w", err)
		}
		if cmd := frame.GetScenarioCommand(); cmd != nil && cmd.GetStart() != nil {
			break
		}
		if frame.GetStop() != nil {
			return fmt.Errorf("controller: worker stopped before start")
		}
	}

	bindings := reg.GetBindings()
	if len(bindings) == 0 && reg.GetBinding() != nil {
		bindings = []*workerv0.RunBinding{reg.GetBinding()}
	}
	if len(bindings) == 0 {
		return fmt.Errorf("controller: register returned no bindings")
	}
	shardID := bindings[0].GetShardId()
	shardCount := bindings[0].GetShardCount()
	if shardCount == 0 {
		shardCount = 1
	}
	scenarios := make([]uint32, 0, len(bindings))
	for _, b := range bindings {
		count := b.GetShardCount()
		if count == 0 {
			count = 1
		}
		if b.GetShardId() != shardID || count != shardCount {
			return fmt.Errorf("controller: worker bindings disagree on shard geometry")
		}
		scenarios = append(scenarios, b.GetScenarioIndex())
	}

	outDir, err := os.MkdirTemp("", "pulseforge-worker-*")
	if err != nil {
		return fmt.Errorf("controller: temp dir: %w", err)
	}
	defer os.RemoveAll(outDir)
	hard := hardEndDuration(plan)
	summary, err := exec(ctx, run.Config{
		Plan:          plan,
		ShardID:       shardID,
		ShardCount:    shardCount,
		Scenarios:     scenarios,
		OutDir:        outDir,
		AllowHighLoad: true,
		HardEnd:       hard,
		RunID:         planRunID(plan),
	})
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
	up, err := client.UploadEvidence(sessCtx, &workerv0.UploadEvidenceRequest{
		RunId:    reg.GetBinding().GetRunId(),
		WorkerId: reg.GetWorkerId(),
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
