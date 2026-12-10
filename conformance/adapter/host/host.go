// Package host is a scripted Adapter host for echo adapter conformance.
package host

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dipjyotimetia/pulseforge/adapters/echo/go/echo"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// RunOptions configures a conformance run against an adapter.
type RunOptions struct {
	Conn *grpc.ClientConn
}

// Run executes Describe→Validate→Prepare→Execute checks→Shutdown.
func Run(ctx context.Context, opts RunOptions) error {
	if opts.Conn == nil {
		return errors.New("conn required")
	}
	cli := adapterv0.NewAdapterClient(opts.Conn)

	desc, err := cli.Describe(ctx, &adapterv0.DescribeRequest{})
	if err != nil {
		return fmt.Errorf("describe: %w", err)
	}
	if desc.GetContractVersion() == "" {
		return errors.New("empty contract_version")
	}
	var hasEcho bool
	for _, k := range desc.GetKinds() {
		if k.GetName() == "echo" && k.GetInteractionShape() == "Call" {
			hasEcho = true
		}
		if k.GetName() == "step" {
			return errors.New("adapter registered reserved kind step")
		}
	}
	if !hasEcho {
		return errors.New("missing echo Call kind")
	}

	val, err := cli.Validate(ctx, &adapterv0.ValidateRequest{Kinds: desc.GetKinds(), SamplePayload: []byte("ping")})
	if err != nil {
		return fmt.Errorf("validate: %w", err)
	}
	if !val.GetOk() {
		return fmt.Errorf("validate failed: %v", val.GetErrors())
	}

	prep, err := cli.Prepare(ctx, &adapterv0.PrepareRequest{Config: map[string]string{"mode": "conformance"}})
	if err != nil {
		return fmt.Errorf("prepare: %w", err)
	}
	if !prep.GetReady() {
		return fmt.Errorf("prepare not ready: %s", prep.GetErrorMessage())
	}

	if err := exerciseExecute(ctx, cli); err != nil {
		return err
	}

	if _, err := cli.Shutdown(ctx, &adapterv0.ShutdownRequest{Reason: "conformance"}); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}

func exerciseExecute(ctx context.Context, cli adapterv0.AdapterClient) error {
	stream, err := cli.Execute(ctx)
	if err != nil {
		return fmt.Errorf("execute: %w", err)
	}

	deadline := echo.MonoNano() + int64(30*time.Second)
	var mu sync.Mutex
	outcomes := make(map[uint64]*adapterv0.Outcome)
	var statsSeen atomic.Int32
	var creditAck atomic.Bool

	recvDone := make(chan error, 1)
	go func() {
		for {
			frame, err := stream.Recv()
			if err != nil {
				recvDone <- err
				return
			}
			switch f := frame.GetFrame().(type) {
			case *adapterv0.OutcomeFrame_Outcome:
				mu.Lock()
				outcomes[f.Outcome.GetOpId()] = f.Outcome
				mu.Unlock()
				if err := checkMono(f.Outcome); err != nil {
					recvDone <- err
					return
				}
			case *adapterv0.OutcomeFrame_Stats:
				statsSeen.Add(1)
			case *adapterv0.OutcomeFrame_Credit:
				creditAck.Store(true)
			}
		}
	}()

	const creditWindow = 4
	if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{Credit: &adapterv0.Credit{WindowOps: creditWindow}}}); err != nil {
		return err
	}

	for i := uint64(1); i <= creditWindow; i++ {
		if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
			OpId: i, Kind: "echo", Payload: []byte(fmt.Sprintf("op-%d", i)), DeadlineMonoNano: deadline,
		}}}); err != nil {
			return err
		}
	}
	_ = stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
		OpId: 99, Kind: "echo", Payload: []byte("blocked"), DeadlineMonoNano: deadline,
	}}})

	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	if _, ok := outcomes[99]; ok {
		mu.Unlock()
		return errors.New("op 99 completed without credit")
	}
	mu.Unlock()

	if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{Credit: &adapterv0.Credit{WindowOps: 2}}}); err != nil {
		return err
	}
	_ = stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
		OpId: 100, Kind: "echo", Payload: []byte("after-credit"), DeadlineMonoNano: deadline,
	}}})
	if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{Credit: &adapterv0.Credit{WindowOps: 2}}}); err != nil {
		return err
	}
	_ = stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
		OpId: 50, Kind: "echo", Payload: []byte("slow"), DeadlineMonoNano: deadline,
	}}})
	_ = stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
		OpId: 51, Kind: "echo", Payload: []byte("slow"), DeadlineMonoNano: deadline,
	}}})
	time.Sleep(15 * time.Millisecond)
	_ = stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Cancel{Cancel: &adapterv0.Cancel{CancelBound: 50}}})

	deadlineWait := time.After(5 * time.Second)
	for {
		mu.Lock()
		cancelled50 := outcomes[50] != nil && outcomes[50].GetStatus() == adapterv0.Status_CANCELLED
		ok51 := outcomes[51] != nil && outcomes[51].GetStatus() == adapterv0.Status_OK
		n := len(outcomes)
		mu.Unlock()
		if cancelled50 && ok51 && n >= 6 {
			break
		}
		select {
		case err := <-recvDone:
			if err != nil {
				return err
			}
		case <-deadlineWait:
			mu.Lock()
			defer mu.Unlock()
			return fmt.Errorf("timeout outcomes=%d op50=%v op51=%v", n, outcomes[50], outcomes[51])
		case <-time.After(25 * time.Millisecond):
		}
	}

	deadlineStats := time.After(2 * time.Second)
	for statsSeen.Load() == 0 {
		select {
		case err := <-recvDone:
			if err != nil {
				return err
			}
		case <-deadlineStats:
			return errors.New("expected at least one AdapterStats frame")
		case <-time.After(50 * time.Millisecond):
		}
	}
	if !creditAck.Load() {
		return errors.New("expected credit ack")
	}

	_ = stream.CloseSend()
	return nil
}

func checkMono(o *adapterv0.Outcome) error {
	d, f, c := o.GetDispatchedMonoNano(), o.GetFirstByteMonoNano(), o.GetCompletedMonoNano()
	if d > f || f > c {
		return fmt.Errorf("op %d non-monotonic phases %d %d %d", o.GetOpId(), d, f, c)
	}
	if len(o.GetCapturesJson()) == 0 && o.GetStatus() == adapterv0.Status_OK {
		return fmt.Errorf("op %d missing captures", o.GetOpId())
	}
	return nil
}

// DialUnix dials an adapter listening on a unix socket path.
func DialUnix(ctx context.Context, socket string) (*grpc.ClientConn, error) {
	return grpc.DialContext(ctx, "unix://"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
}
