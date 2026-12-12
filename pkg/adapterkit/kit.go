// Package adapterkit runs adapter contract v0 conformance against any server.
package adapterkit

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/dipjyotimetia/pulseforge/contracts"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"google.golang.org/grpc"
)

// Far-future monotonic deadline. Adapter clocks start at process boot, so a
// host-local time.Since value can already be in the past for a long-lived sidecar.
const farDeadlineMono int64 = 1 << 62

// Case is one Execute operation. Check, when set, judges the outcome.
// A nil Check requires Status_OK.
type Case struct {
	Kind    string
	Payload []byte
	Check   func(*adapterv0.Outcome) error
}

// Run exercises Describe, Validate, Prepare, Execute, and Shutdown twice.
//
// Validate sends a single kind named "step" and requires ok == false.
// Prepare sends config ready=1 and requires ready. Execute grants a credit
// window large enough for every case, then waits until each operation has
// an outcome. Both Shutdown calls run while the execute stream is still
// open; the stream is closed after they return.
func Run(ctx context.Context, conn *grpc.ClientConn, cases []Case) error {
	if conn == nil {
		return errors.New("conn required")
	}
	cli := adapterv0.NewAdapterClient(conn)

	desc, err := cli.Describe(ctx, &adapterv0.DescribeRequest{})
	if err != nil {
		return fmt.Errorf("describe: %w", err)
	}
	if desc.GetContractVersion() != contracts.Version {
		return fmt.Errorf("contract_version %q, want %s", desc.GetContractVersion(), contracts.Version)
	}
	if len(desc.GetKinds()) == 0 {
		return errors.New("describe returned no kinds")
	}

	val, err := cli.Validate(ctx, &adapterv0.ValidateRequest{
		Kinds: []*adapterv0.OperationKind{{Name: "step"}},
	})
	if err != nil {
		return fmt.Errorf("validate: %w", err)
	}
	if val.GetOk() {
		return errors.New("validate accepted reserved kind step")
	}

	prep, err := cli.Prepare(ctx, &adapterv0.PrepareRequest{
		Config: map[string]string{"ready": "1"},
	})
	if err != nil {
		return fmt.Errorf("prepare: %w", err)
	}
	if !prep.GetReady() {
		return fmt.Errorf("prepare not ready: %s", prep.GetErrorMessage())
	}

	closeStream, err := executeCases(ctx, cli, cases)
	if err != nil {
		if closeStream != nil {
			_ = closeStream()
		}
		return err
	}

	if _, err := cli.Shutdown(ctx, &adapterv0.ShutdownRequest{Reason: "conformance"}); err != nil {
		_ = closeStream()
		return fmt.Errorf("shutdown: %w", err)
	}
	if _, err := cli.Shutdown(ctx, &adapterv0.ShutdownRequest{Reason: "conformance"}); err != nil {
		_ = closeStream()
		return fmt.Errorf("shutdown again: %w", err)
	}
	if err := closeStream(); err != nil {
		return err
	}
	return nil
}

// executeCases sends one credit window and one operation per case, then waits
// for every outcome. The returned function half-closes the stream and reads
// until EOF.
func executeCases(ctx context.Context, cli adapterv0.AdapterClient, cases []Case) (func() error, error) {
	stream, err := cli.Execute(ctx)
	if err != nil {
		return nil, fmt.Errorf("execute: %w", err)
	}

	type recvd struct {
		frame *adapterv0.OutcomeFrame
		err   error
	}
	recv := make(chan recvd, 64)
	go func() {
		defer close(recv)
		for {
			frame, err := stream.Recv()
			select {
			case recv <- recvd{frame, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	closeStream := func() error {
		if err := stream.CloseSend(); err != nil {
			return fmt.Errorf("close execute: %w", err)
		}
		for {
			select {
			case <-ctx.Done():
				return fmt.Errorf("execute close: %w", ctx.Err())
			case r, ok := <-recv:
				if !ok {
					return nil
				}
				if r.err == nil {
					continue
				}
				if errors.Is(r.err, io.EOF) {
					return nil
				}
				return fmt.Errorf("execute close: %w", r.err)
			}
		}
	}

	window := uint32(len(cases))
	if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{
		Credit: &adapterv0.Credit{WindowOps: window},
	}}); err != nil {
		return closeStream, fmt.Errorf("credit: %w", err)
	}

	for i, c := range cases {
		op := &adapterv0.Operation{
			OpId:             uint64(i + 1),
			Kind:             c.Kind,
			Payload:          c.Payload,
			DeadlineMonoNano: farDeadlineMono,
		}
		if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: op}}); err != nil {
			return closeStream, fmt.Errorf("op %d: %w", i+1, err)
		}
	}

	got := make(map[uint64]*adapterv0.Outcome, len(cases))
	for len(got) < len(cases) {
		select {
		case <-ctx.Done():
			return closeStream, fmt.Errorf("execute: %w", ctx.Err())
		case r, ok := <-recv:
			if !ok {
				return closeStream, errors.New("execute stream closed before outcomes")
			}
			if r.err != nil {
				return closeStream, fmt.Errorf("execute recv: %w", r.err)
			}
			switch f := r.frame.GetFrame().(type) {
			case *adapterv0.OutcomeFrame_Outcome:
				id := f.Outcome.GetOpId()
				if _, exists := got[id]; !exists {
					got[id] = f.Outcome
				}
			}
		}
	}

	for i, c := range cases {
		id := uint64(i + 1)
		o := got[id]
		if o == nil {
			return closeStream, fmt.Errorf("missing outcome for op %d", id)
		}
		if c.Check != nil {
			if err := c.Check(o); err != nil {
				return closeStream, fmt.Errorf("op %d: %w", id, err)
			}
			continue
		}
		if o.GetStatus() != adapterv0.Status_OK {
			return closeStream, fmt.Errorf("op %d status %s, want OK", id, o.GetStatus())
		}
	}
	return closeStream, nil
}
