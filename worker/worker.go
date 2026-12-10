// Package worker runs one leased shard against a controller.
package worker

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/controller"
	"github.com/dipjyotimetia/pulseforge/engine/run"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// Options configures one worker process.
type Options struct {
	Address     string
	RunID       string
	Plan        *planv0.Plan
	AllowHosts  []string
	MaxArrivals uint64
	Executors   int
	ShardCount  uint32
	Lab         bool
	InstanceID  string
}

// Run registers, heartbeats, executes the assigned shard, and uploads evidence.
func Run(ctx context.Context, opt Options) error {
	if opt.Plan == nil {
		return fmt.Errorf("worker: nil plan")
	}
	if opt.InstanceID == "" {
		opt.InstanceID = fmt.Sprintf("inst-%d", time.Now().UnixNano())
	}
	sum, err := canonical.Digest(opt.Plan)
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(opt.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := workerv0.NewWorkerControlClient(conn)
	reg, err := client.Register(ctx, &workerv0.RegisterRequest{
		RunId:             opt.RunID,
		WorkerInstanceId:  opt.InstanceID,
		PlanContentDigest: sum[:],
		EngineVersion:     "m1",
	})
	if err != nil {
		return err
	}
	md := metadata.Pairs(
		controller.MetaWorkerID, reg.GetWorkerId(),
		controller.MetaFence, strconv.FormatUint(reg.GetFencingToken(), 10),
	)
	sctx := metadata.NewOutgoingContext(ctx, md)
	stream, err := client.Session(sctx)
	if err != nil {
		return err
	}
	var paused atomic.Bool
	var sendMu sync.Mutex
	send := func(frame *workerv0.SessionFrame) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.Send(frame)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- drive(runCtx, cancel, client, stream, send, opt, reg, &paused)
	}()
	interval := time.Duration(reg.GetBinding().GetHeartbeatIntervalNano())
	if interval <= 0 {
		interval = time.Second
	}
	hb := time.NewTicker(interval)
	defer hb.Stop()
	for {
		select {
		case <-ctx.Done():
			cancel()
			return ctx.Err()
		case err := <-errCh:
			return err
		case <-hb.C:
			if err := send(&workerv0.SessionFrame{Frame: &workerv0.SessionFrame_Heartbeat{
				Heartbeat: &workerv0.WorkerHeartbeat{MonoNano: time.Now().UnixNano()},
			}}); err != nil {
				return err
			}
		}
	}
}

func drive(ctx context.Context, cancel context.CancelFunc, client workerv0.WorkerControlClient, stream workerv0.WorkerControl_SessionClient, send func(*workerv0.SessionFrame) error, opt Options, reg *workerv0.RegisterResponse, paused *atomic.Bool) error {
	var started bool
	for {
		frame, err := stream.Recv()
		if err != nil {
			return err
		}
		if stop := frame.GetStop(); stop != nil {
			cancel()
			return fmt.Errorf("worker: stopped: %s", stop.GetReason())
		}
		cmd := frame.GetScenarioCommand()
		if cmd == nil {
			continue
		}
		switch {
		case cmd.GetStart() != nil && !started:
			started = true
			out, err := os.MkdirTemp("", "pulseforge-shard-")
			if err != nil {
				return err
			}
			defer os.RemoveAll(out)
			summary, err := run.Execute(ctx, run.Config{
				Plan:        opt.Plan,
				AllowHosts:  opt.AllowHosts,
				Lab:         opt.Lab,
				Executors:   opt.Executors,
				MaxArrivals: opt.MaxArrivals,
				OutDir:      out,
				RunID:       opt.RunID,
				ShardID:     reg.GetBinding().GetScenarioIndex(),
				ShardCount:  opt.ShardCount,
				HardEndUnix: cmd.GetStart().GetHardEndUnixNano(),
				Pause:       paused.Load,
			})
			if err != nil && summary.ExitCode == 3 {
				return err
			}
			payload, err := tarDir(out)
			if err != nil {
				return err
			}
			digest := sha256.Sum256(payload)
			md := metadata.Pairs(
				controller.MetaWorkerID, reg.GetWorkerId(),
				controller.MetaFence, strconv.FormatUint(reg.GetFencingToken(), 10),
			)
			uctx := metadata.NewOutgoingContext(ctx, md)
			resp, err := client.UploadEvidence(uctx, &workerv0.UploadEvidenceRequest{
				RunId:          opt.RunID,
				WorkerId:       reg.GetWorkerId(),
				ManifestDigest: digest[:],
				Payload:        &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: payload},
			})
			if err != nil {
				return err
			}
			if resp == nil || !resp.GetAccepted() {
				reason := ""
				if resp != nil {
					reason = resp.GetRejectionReason()
				}
				return fmt.Errorf("worker: upload rejected: %s", reason)
			}
			_ = send(&workerv0.SessionFrame{Frame: &workerv0.SessionFrame_Stopped{
				Stopped: &workerv0.WorkerStopped{Reason: "uploaded"},
			}})
			return nil
		case cmd.GetPause() != nil:
			paused.Store(true)
		case cmd.GetResume() != nil:
			paused.Store(false)
		case cmd.GetAbort() != nil:
			cancel()
			return fmt.Errorf("worker: aborted: %s", cmd.GetAbort().GetReason())
		}
	}
}

func tarDir(root string) ([]byte, error) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		hdr := &tar.Header{Name: rel, Mode: 0o644, Size: info.Size(), ModTime: info.ModTime()}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		_, err = io.Copy(tw, f)
		return err
	})
	if err != nil {
		return nil, err
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
