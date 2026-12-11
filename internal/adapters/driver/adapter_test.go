package driver

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	grpcadapter "github.com/dipjyotimetia/pulseforge/internal/adapters/grpc"
	httpadapter "github.com/dipjyotimetia/pulseforge/internal/adapters/http"
)

func TestStepEchoesNameAndInput(t *testing.T) {
	ctx := context.Background()
	a := New(func(ctx context.Context, name, input string) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return name + ":" + input, nil
	})
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(map[string]string{"name": "pay", "input": "42"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(ctx, "s", &adapterv0.Operation{OpId: 1, Kind: "step", Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
	if got := decodeOutput(t, out); got != "pay:42" {
		t.Fatalf("output %q", got)
	}
	if err := a.Shutdown(ctx); err != nil || a.Shutdown(ctx) != nil {
		t.Fatal("shutdown")
	}
}

func TestMissingNameRejected(t *testing.T) {
	ctx := context.Background()
	a := New(func(context.Context, string, string) (string, error) { return "", nil })
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`{"input":"x"}`, `{"name":"  ","input":"x"}`, `{`} {
		out, err := a.Execute(ctx, "s", &adapterv0.Operation{Kind: "step", Payload: []byte(raw)})
		if err != nil {
			t.Fatal(err)
		}
		if out.GetStatus() != adapterv0.Status_REJECTED {
			t.Fatalf("payload %s status %s", raw, out.GetStatus())
		}
	}
	out, err := a.Execute(ctx, "s", &adapterv0.Operation{Kind: "unary", Payload: []byte(`{"name":"pay"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("unknown %s", out.GetStatus())
	}
}

func TestHandlerError(t *testing.T) {
	ctx := context.Background()
	a := New(func(context.Context, string, string) (string, error) {
		return "", errors.New("step failed")
	})
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(ctx, "s", &adapterv0.Operation{Kind: "step", Payload: []byte(`{"name":"pay","input":"1"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_ERROR {
		t.Fatalf("status %s", out.GetStatus())
	}
	if out.GetErrorMessage() != "step failed" {
		t.Fatalf("message %q", out.GetErrorMessage())
	}
}

func TestNilHandlerPrepare(t *testing.T) {
	a := New(nil)
	if err := a.Prepare(context.Background(), nil, nil); err == nil {
		t.Fatal("expected error")
	}
}

func TestCancellationVisibleToHandler(t *testing.T) {
	started := make(chan struct{})
	a := New(func(ctx context.Context, name, input string) (string, error) {
		close(started)
		<-ctx.Done()
		return "", ctx.Err()
	})
	ctx, cancel := context.WithCancel(context.Background())
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	done := make(chan *adapterv0.Outcome, 1)
	go func() {
		out, err := a.Execute(ctx, "s", &adapterv0.Operation{Kind: "step", Payload: []byte(`{"name":"wait","input":""}`)})
		if err != nil {
			t.Errorf("execute err %v", err)
		}
		done <- out
	}()
	<-started
	cancel()
	out := <-done
	if out.GetStatus() != adapterv0.Status_CANCELLED {
		t.Fatalf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
}

func TestNetworkAdaptersDoNotAdvertiseStep(t *testing.T) {
	check := func(name string, d *adapterv0.AdapterDescriptor) {
		t.Helper()
		if d == nil {
			t.Fatalf("%s descriptor is nil", name)
		}
		for _, k := range d.GetKinds() {
			if k.GetName() == "step" {
				t.Fatalf("%s descriptor lists kind step", name)
			}
		}
	}
	check("http", httpadapter.New().Descriptor())
	check("grpc", grpcadapter.New().Descriptor())
}

func TestDescriptor(t *testing.T) {
	d := New(nil).Descriptor()
	if d.GetName() != "driver" || d.GetContractVersion() != "0.1.0" {
		t.Fatalf("descriptor %+v", d)
	}
	kinds := d.GetKinds()
	if len(kinds) != 1 || kinds[0].GetName() != "step" || kinds[0].GetInteractionShape() != "Call" {
		t.Fatalf("kinds %+v", kinds)
	}
}

func decodeOutput(t *testing.T, out *adapterv0.Outcome) string {
	t.Helper()
	raw := out.GetCapturesJson()
	if len(raw) == 0 || raw[0] != '{' {
		t.Fatalf("captures %s", raw)
	}
	var cap captured
	if err := json.Unmarshal(raw, &cap); err != nil {
		t.Fatal(err)
	}
	return cap.Output
}
