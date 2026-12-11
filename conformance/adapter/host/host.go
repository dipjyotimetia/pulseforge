// Package host is a scripted Adapter host for adapter conformance. It
// certifies the echo adapter by default, and any third-party adapter when
// RunOptions names the kinds under test.
package host

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/examples/echo-adapter/go/echo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// RunOptions configures a conformance run against an adapter.
type RunOptions struct {
	Conn *grpc.ClientConn
	// Kinds are the operation kinds under test. Empty tests the echo
	// adapter's "echo" kind. The first kind drives the credit-window and
	// cancel checks; every kind must complete one op OK.
	Kinds []KindCase
	// PrepareConfig and PrepareSecrets are sent to Prepare; a nil config
	// sends {"mode": "conformance"}.
	PrepareConfig  map[string]string
	PrepareSecrets map[string]string
}

// KindCase is one operation kind under test.
type KindCase struct {
	// Name is the kind; Describe must list it.
	Name string
	// Shape is the interaction shape Describe must give it (Call when
	// empty).
	Shape string
	// Payload is an op payload the adapter completes OK.
	Payload []byte
	// SlowPayload, when set, is a payload that takes long enough (100ms or
	// more) for a Cancel frame to reach it; without it the cancel check is
	// skipped.
	SlowPayload []byte
	// RequireCaptures fails an OK outcome without captures_json.
	RequireCaptures bool
}

// EchoKinds is the default: the echo adapter's echo kind.
var EchoKinds = []KindCase{{Name: "echo", Shape: "Call", Payload: []byte("op"), SlowPayload: []byte("slow"), RequireCaptures: true}}

// Run executes Describe→Validate→Prepare→Execute checks→Shutdown.
func Run(ctx context.Context, opts RunOptions) error {
	if opts.Conn == nil {
		return errors.New("conn required")
	}
	kinds := opts.Kinds
	if len(kinds) == 0 {
		kinds = EchoKinds
	}
	cli := adapterv0.NewAdapterClient(opts.Conn)

	desc, err := cli.Describe(ctx, &adapterv0.DescribeRequest{})
	if err != nil {
		return fmt.Errorf("describe: %w", err)
	}
	if desc.GetContractVersion() == "" {
		return errors.New("empty contract_version")
	}
	declared := map[string]string{}
	for _, k := range desc.GetKinds() {
		if k.GetName() == "step" {
			return errors.New("adapter registered reserved kind step")
		}
		declared[k.GetName()] = k.GetInteractionShape()
	}
	for _, kc := range kinds {
		want := kc.Shape
		if want == "" {
			want = "Call"
		}
		shape, ok := declared[kc.Name]
		if !ok {
			return fmt.Errorf("missing %s kind", kc.Name)
		}
		if shape != want {
			return fmt.Errorf("kind %s has shape %s, want %s", kc.Name, shape, want)
		}
	}

	val, err := cli.Validate(ctx, &adapterv0.ValidateRequest{Kinds: desc.GetKinds(), SamplePayload: kinds[0].Payload})
	if err != nil {
		return fmt.Errorf("validate: %w", err)
	}
	if !val.GetOk() {
		return fmt.Errorf("validate failed: %v", val.GetErrors())
	}

	config := opts.PrepareConfig
	if config == nil {
		config = map[string]string{"mode": "conformance"}
	}
	prep, err := cli.Prepare(ctx, &adapterv0.PrepareRequest{Config: config, Secrets: opts.PrepareSecrets})
	if err != nil {
		return fmt.Errorf("prepare: %w", err)
	}
	if !prep.GetReady() {
		return fmt.Errorf("prepare not ready: %s", prep.GetErrorMessage())
	}

	if err := exerciseExecute(ctx, cli, kinds); err != nil {
		return err
	}

	if _, err := cli.Shutdown(ctx, &adapterv0.ShutdownRequest{Reason: "conformance"}); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}

func exerciseExecute(ctx context.Context, cli adapterv0.AdapterClient, kinds []KindCase) error {
	// Cancelling on return ends the stream, and with it the reader below,
	// on every early exit.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := cli.Execute(ctx)
	if err != nil {
		return fmt.Errorf("execute: %w", err)
	}
	main := kinds[0]
	isEcho := len(kinds) == 1 && main.Name == "echo" && string(main.SlowPayload) == "slow"
	payload := func(i uint64) []byte {
		if isEcho {
			return []byte(fmt.Sprintf("op-%d", i))
		}
		return main.Payload
	}

	// The echo adapter compares deadlines with its own clock; any other
	// adapter gets a wall-clock (Unix nanosecond) deadline, as the engine
	// sends.
	deadline := time.Now().Add(30 * time.Second).UnixNano()
	if isEcho {
		deadline = echo.MonoNano() + int64(30*time.Second)
	}
	var mu sync.Mutex
	outcomes := make(map[uint64]*adapterv0.Outcome)
	var statsSeen atomic.Int32
	var creditAck atomic.Bool
	// requireCaptures is set before each op is sent and read only after
	// its outcome arrives.
	requireCaptures := map[uint64]bool{}
	for i := uint64(1); i <= 200; i++ {
		requireCaptures[i] = main.RequireCaptures
	}
	for i, kc := range kinds[1:] {
		requireCaptures[uint64(1000+i)] = kc.RequireCaptures
	}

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
				if err := checkMono(f.Outcome, requireCaptures[f.Outcome.GetOpId()]); err != nil {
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
			OpId: i, Kind: main.Name, Payload: payload(i), DeadlineMonoNano: deadline,
		}}}); err != nil {
			return err
		}
	}
	// Wait for the window's ops, so "blocked" below is the only op that
	// lacks a credit, however fast or slow the adapter is.
	firstWait := time.After(10 * time.Second)
	for {
		mu.Lock()
		n := len(outcomes)
		mu.Unlock()
		if n >= creditWindow {
			break
		}
		select {
		case err := <-recvDone:
			return err
		case <-firstWait:
			return fmt.Errorf("only %d of %d ops completed", n, creditWindow)
		case <-time.After(10 * time.Millisecond):
		}
	}
	mu.Lock()
	for i := uint64(1); i <= creditWindow; i++ {
		if st := outcomes[i].GetStatus(); st != adapterv0.Status_OK {
			mu.Unlock()
			return fmt.Errorf("op %d (%s) status %s: %s", i, main.Name, st, outcomes[i].GetErrorMessage())
		}
	}
	mu.Unlock()
	blocked := []byte("blocked")
	if !isEcho {
		blocked = main.Payload
	}
	_ = stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
		OpId: 99, Kind: main.Name, Payload: blocked, DeadlineMonoNano: deadline,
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
	after := []byte("after-credit")
	if !isEcho {
		after = main.Payload
	}
	_ = stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
		OpId: 100, Kind: main.Name, Payload: after, DeadlineMonoNano: deadline,
	}}})
	if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{Credit: &adapterv0.Credit{WindowOps: uint32(2 + len(kinds) - 1)}}}); err != nil {
		return err
	}
	cancelCheck := main.SlowPayload != nil
	if cancelCheck {
		_ = stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
			OpId: 50, Kind: main.Name, Payload: main.SlowPayload, DeadlineMonoNano: deadline,
		}}})
		_ = stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
			OpId: 51, Kind: main.Name, Payload: main.SlowPayload, DeadlineMonoNano: deadline,
		}}})
		time.Sleep(15 * time.Millisecond)
		_ = stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Cancel{Cancel: &adapterv0.Cancel{CancelBound: 50}}})
	}
	// Every other kind under test completes one op.
	for i, kc := range kinds[1:] {
		_ = stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
			OpId: uint64(1000 + i), Kind: kc.Name, Payload: kc.Payload, DeadlineMonoNano: deadline,
		}}})
	}
	// The window's ops, 99 and 100, and one op per other kind; 50 and 51
	// are checked by status above.
	wantN := creditWindow + 2 + len(kinds) - 1

	deadlineWait := time.After(5 * time.Second)
	for {
		mu.Lock()
		cancelled50 := !cancelCheck || (outcomes[50] != nil && outcomes[50].GetStatus() == adapterv0.Status_CANCELLED)
		ok51 := !cancelCheck || (outcomes[51] != nil && outcomes[51].GetStatus() == adapterv0.Status_OK)
		n := len(outcomes)
		othersOK := true
		for i := range kinds[1:] {
			o := outcomes[uint64(1000+i)]
			if o == nil {
				othersOK = false
			} else if o.GetStatus() != adapterv0.Status_OK {
				mu.Unlock()
				return fmt.Errorf("kind %s status %s: %s", kinds[i+1].Name, o.GetStatus(), o.GetErrorMessage())
			}
		}
		mu.Unlock()
		if cancelled50 && ok51 && othersOK && n >= wantN {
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

func checkMono(o *adapterv0.Outcome, requireCaptures bool) error {
	d, f, c := o.GetDispatchedMonoNano(), o.GetFirstByteMonoNano(), o.GetCompletedMonoNano()
	if d > f || f > c {
		return fmt.Errorf("op %d non-monotonic phases %d %d %d", o.GetOpId(), d, f, c)
	}
	if requireCaptures && len(o.GetCapturesJson()) == 0 && o.GetStatus() == adapterv0.Status_OK {
		return fmt.Errorf("op %d missing captures", o.GetOpId())
	}
	return nil
}

// DialUnix dials an adapter listening on a unix socket path. It does not
// wait for the connection to be ready: it starts connecting in the
// background and the first RPC reports a connection failure. It fails only
// when ctx is already done.
func DialUnix(ctx context.Context, socket string) (*grpc.ClientConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient("unix://"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("host: dial %s: %w", socket, err)
	}
	conn.Connect()
	return conn, nil
}
