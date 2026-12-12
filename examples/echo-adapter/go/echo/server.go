// Package echo implements the pulseforge adapter.v0 echo sidecar on the
// adapter SDK: the SDK runs the Execute stream (credits, cancels,
// deadlines, stats and sessions) and Server runs one operation at a time.
package echo

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"maps"
	"strconv"
	"sync"
	"time"

	"github.com/dipjyotimetia/pulseforge/contracts"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/pkg/adaptersdk"
	"google.golang.org/grpc"
)

// slowDelay is how long the "slow" payload takes, long enough for a Cancel
// frame to reach it.
const slowDelay = 200 * time.Millisecond

// Server implements adaptersdk.Handler for the echo kind.
type Server struct {
	mu       sync.Mutex
	prepared bool
	config   map[string]string
}

var _ adaptersdk.Handler = (*Server)(nil)

// NewServer returns an echo adapter server.
func NewServer() *Server {
	return &Server{}
}

// Register registers the server on a gRPC registrar, behind the SDK's
// Execute loop. A standalone sidecar uses adaptersdk.Serve instead.
func (s *Server) Register(r grpc.ServiceRegistrar) {
	adapterv0.RegisterAdapterServer(r, adaptersdk.NewServer(s))
}

func (s *Server) Describe(context.Context) (*adapterv0.AdapterDescriptor, error) {
	return &adapterv0.AdapterDescriptor{
		Name:            "pulseforge-echo",
		ContractVersion: contracts.Version,
		SessionModel:    "none",
		Kinds: []*adapterv0.OperationKind{
			{Name: "echo", InteractionShape: "Call", JsonSchema: `{"type":"object","properties":{"payload":{"type":"string"}}}`},
		},
		Limits: map[string]string{
			"credit_window":       "256",
			"stats_interval_nano": "1000000000",
			"deadline_grace_nano": strconv.FormatInt(adaptersdk.DeadlineGrace.Nanoseconds(), 10),
		},
	}, nil
}

func (s *Server) Validate(_ context.Context, req *adapterv0.ValidateRequest) (*adapterv0.ValidateResponse, error) {
	for _, k := range req.GetKinds() {
		if k.GetName() == "step" {
			return &adapterv0.ValidateResponse{Ok: false, Errors: []string{"reserved kind step"}}, nil
		}
	}
	return &adapterv0.ValidateResponse{Ok: true}, nil
}

func (s *Server) Prepare(_ context.Context, req *adapterv0.PrepareRequest) (*adapterv0.PrepareResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.GetConfig() == nil {
		return &adapterv0.PrepareResponse{Ready: false, ErrorMessage: "config required"}, nil
	}
	s.config = make(map[string]string, len(req.GetConfig()))
	maps.Copy(s.config, req.GetConfig())
	s.prepared = true
	return &adapterv0.PrepareResponse{Ready: true}, nil
}

// Execute echoes the payload back, base64-encoded in captures. The payload
// "slow" takes slowDelay first. The SDK stamps dispatch, answers an op
// whose deadline passed before it ran TIMEOUT, and turns a cancelled or
// expired context into CANCELLED or TIMEOUT.
func (s *Server) Execute(ctx context.Context, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	if op.GetKind() != "echo" {
		return &adapterv0.Outcome{OpId: op.GetOpId(), Status: adapterv0.Status_REJECTED, ErrorMessage: "unknown kind"}, nil
	}
	firstByte := adaptersdk.MonoNano()
	captures, err := json.Marshal(map[string]string{
		"echo": base64.StdEncoding.EncodeToString(op.GetPayload()),
	})
	if err != nil {
		return nil, err
	}

	if string(op.GetPayload()) == "slow" {
		t := time.NewTimer(slowDelay)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-t.C:
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	completed := adaptersdk.MonoNano()
	if adaptersdk.PastDeadline(op.GetDeadlineMonoNano()) {
		return &adapterv0.Outcome{
			OpId: op.GetOpId(), Status: adapterv0.Status_TIMEOUT,
			FirstByteMonoNano: firstByte, CompletedMonoNano: completed,
		}, nil
	}

	// The payload goes out and comes back unchanged. An out-of-process
	// adapter reports bytes on the outcome; echo has no phases.
	n := int64(len(op.GetPayload()))
	return &adapterv0.Outcome{
		OpId: op.GetOpId(), Status: adapterv0.Status_OK,
		CapturesJson:      captures,
		FirstByteMonoNano: firstByte, CompletedMonoNano: completed,
		BytesSent: n, BytesReceived: n,
	}, nil
}

func (s *Server) Shutdown(context.Context, *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	return &adapterv0.ShutdownResponse{}, nil
}
