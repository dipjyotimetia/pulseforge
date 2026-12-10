package provisioner

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
)

// Local runs one controller process and N worker processes on this machine.
type Local struct {
	ControllerBin string
	WorkerBin     string
	PlanPath      string
	RunID         string
	OutDir        string
	Listen        string
	ShardCount    int
	MaxArrivals   uint64
	Allow         string
	PlanDigest    string
	Lease         time.Duration
}

// Run starts the processes and waits until the controller finalizes.
func (l Local) Run(ctx context.Context) error {
	if l.ShardCount < 1 {
		return fmt.Errorf("provisioner: shard count required")
	}
	if l.Listen == "" {
		l.Listen = "127.0.0.1:0"
	}
	if l.Allow == "" {
		l.Allow = "127.0.0.1"
	}
	if l.Lease <= 0 {
		l.Lease = 2 * time.Second
	}
	ctl := exec.CommandContext(ctx, l.ControllerBin,
		"-listen", l.Listen,
		"-run", l.RunID,
		"-plan", l.PlanPath,
		"-out", l.OutDir,
		"-shard-count", fmt.Sprint(l.ShardCount),
		"-lease", l.Lease.String(),
	)
	ctl.Stderr = os.Stderr
	stdout, err := ctl.StdoutPipe()
	if err != nil {
		return err
	}
	if err := ctl.Start(); err != nil {
		return err
	}
	addr, err := readLine(stdout)
	if err != nil {
		_ = ctl.Wait()
		return fmt.Errorf("provisioner: controller did not print its address: %w", err)
	}
	var workers []*exec.Cmd
	for i := 0; i < l.ShardCount; i++ {
		w := exec.CommandContext(ctx, l.WorkerBin,
			"-controller", addr,
			"-run", l.RunID,
			"-plan", l.PlanPath,
			"-plan-digest", l.PlanDigest,
			"-allow", l.Allow,
			"-max-arrivals", fmt.Sprint(l.MaxArrivals),
			"-shard-count", fmt.Sprint(l.ShardCount),
		)
		w.Stdout = os.Stdout
		w.Stderr = os.Stderr
		if err := w.Start(); err != nil {
			return err
		}
		workers = append(workers, w)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- ctl.Wait() }()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errCh:
		for _, w := range workers {
			_ = w.Wait()
		}
		return err
	}
}

func readLine(r io.Reader) (string, error) {
	var b strings.Builder
	tmp := make([]byte, 1)
	for {
		n, err := r.Read(tmp)
		if n == 1 {
			if tmp[0] == '\n' {
				return strings.TrimSpace(b.String()), nil
			}
			b.WriteByte(tmp[0])
		}
		if err != nil {
			if err == io.EOF && b.Len() > 0 {
				return strings.TrimSpace(b.String()), nil
			}
			return "", err
		}
	}
}
