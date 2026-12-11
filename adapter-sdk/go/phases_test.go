package sdk_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/conformance/adapterkit"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

// phaseHandler reports phases and bytes the way an out-of-process adapter
// does: on the Outcome, since it cannot reach the engine's opmeta hook.
type phaseHandler struct{ echoHandler }

func (phaseHandler) Execute(_ context.Context, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	return &adapterv0.Outcome{
		OpId:          op.GetOpId(),
		Status:        adapterv0.Status_OK,
		PhasesNano:    map[string]int64{"connect": 1200, "waiting": 3400, "handshake": 50},
		BytesSent:     11,
		BytesReceived: 22,
	}, nil
}

// Serve passes a handler's phases and byte counts through to the engine.
func TestServePassesPhasesAndBytes(t *testing.T) {
	conn := serveBuf(t, phaseHandler{})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err := adapterkit.Run(ctx, conn, []adapterkit.Case{{
		Kind:    "echo",
		Payload: []byte("hi"),
		Check: func(o *adapterv0.Outcome) error {
			p := o.GetPhasesNano()
			if p["connect"] != 1200 || p["waiting"] != 3400 || p["handshake"] != 50 {
				return fmt.Errorf("phases %v", p)
			}
			if o.GetBytesSent() != 11 || o.GetBytesReceived() != 22 {
				return fmt.Errorf("bytes %d/%d", o.GetBytesSent(), o.GetBytesReceived())
			}
			return nil
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
}
