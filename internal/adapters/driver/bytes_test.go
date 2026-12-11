package driver

import (
	"context"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
)

func TestBytes(t *testing.T) {
	run := func(h Handler) (*adapterv0.Outcome, int64, int64) {
		t.Helper()
		op := &opmeta.Op{}
		out, err := New(h).Execute(opmeta.With(context.Background(), op), "", &adapterv0.Operation{
			Kind: "step", Payload: []byte(`{"name":"n","input":"abc"}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		s, r := op.Bytes()
		return out, s, r
	}
	// Input sent, output received; no phases for an opaque handler.
	out, sent, recv := run(func(context.Context, string, string) (string, error) { return "hello", nil })
	if out.GetStatus() != adapterv0.Status_OK || sent != 3 || recv != 5 || len(out.GetPhasesNano()) != 0 {
		t.Fatalf("status %s sent=%d recv=%d phases %v", out.GetStatus(), sent, recv, out.GetPhasesNano())
	}
	// A handler that reports its own bytes is not counted twice.
	_, sent, recv = run(func(ctx context.Context, _, _ string) (string, error) {
		opmeta.AddBytes(ctx, 100, 200)
		return "hello", nil
	})
	if sent != 100 || recv != 200 {
		t.Fatalf("handler bytes sent=%d recv=%d", sent, recv)
	}
}
