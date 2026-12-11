package host_test

import (
	"context"
	"net"
	"os"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/host"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
	sdk "github.com/dipjyotimetia/pulseforge/pkg/adaptersdk"
)

// sdkPhaseHandler is an adapter-sdk handler that reports phases and bytes
// on its outcomes.
type sdkPhaseHandler struct{}

func (sdkPhaseHandler) Describe(context.Context) (*adapterv0.AdapterDescriptor, error) {
	return &adapterv0.AdapterDescriptor{
		Name: "phasey", ContractVersion: "0.1.0",
		Kinds: []*adapterv0.OperationKind{{Name: "echo", InteractionShape: "Call"}},
	}, nil
}
func (sdkPhaseHandler) Validate(context.Context, *adapterv0.ValidateRequest) (*adapterv0.ValidateResponse, error) {
	return &adapterv0.ValidateResponse{}, nil
}
func (sdkPhaseHandler) Prepare(context.Context, *adapterv0.PrepareRequest) (*adapterv0.PrepareResponse, error) {
	return &adapterv0.PrepareResponse{Ready: true}, nil
}
func (sdkPhaseHandler) Shutdown(context.Context, *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	return &adapterv0.ShutdownResponse{}, nil
}
func (sdkPhaseHandler) Execute(_ context.Context, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	return &adapterv0.Outcome{
		OpId: op.GetOpId(), Status: adapterv0.Status_OK,
		PhasesNano: map[string]int64{"dns": 700, "waiting": 9000},
		BytesSent:  123, BytesReceived: 4567,
	}, nil
}

// An out-of-process adapter's phases and byte counts reach the engine
// through the host's sidecar port unchanged.
func TestSidecarPassesPhasesAndBytes(t *testing.T) {
	sock := shortSock("phases")
	defer os.Remove(sock)
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	sctx, stop := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = sdk.Serve(sctx, lis, sdkPhaseHandler{})
	}()
	t.Cleanup(func() { stop(); <-served })

	h := host.New(host.Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := h.Dial(ctx, "phasey", sock); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Shutdown(context.Background()) })
	p, err := h.Port("phasey")
	if err != nil {
		t.Fatal(err)
	}
	out, err := p.Execute(ctx, port.ExecuteRequest{OpID: 1, Kind: "echo", Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
	if ph := out.GetPhasesNano(); ph["dns"] != 700 || ph["waiting"] != 9000 {
		t.Fatalf("phases %v", ph)
	}
	if out.GetBytesSent() != 123 || out.GetBytesReceived() != 4567 {
		t.Fatalf("bytes %d/%d", out.GetBytesSent(), out.GetBytesReceived())
	}
}
