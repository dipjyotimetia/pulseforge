package adaptersdk

import (
	"context"
	"errors"
	"fmt"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

func TestMatchCancel(t *testing.T) {
	tests := []struct {
		name string
		id   uint64
		c    *adapterv0.Cancel
		want bool
	}{
		{name: "empty", id: 1, c: &adapterv0.Cancel{}},
		{name: "op id match", id: 4, c: &adapterv0.Cancel{OpId: 4}, want: true},
		{name: "op id other", id: 5, c: &adapterv0.Cancel{OpId: 4}},
		{name: "op id wins over bound", id: 1, c: &adapterv0.Cancel{OpId: 4, CancelBound: 9}},
		{name: "at bound", id: 9, c: &adapterv0.Cancel{CancelBound: 9}, want: true},
		{name: "past bound", id: 10, c: &adapterv0.Cancel{CancelBound: 9}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := matchCancel(tt.id, tt.c); got != tt.want {
				t.Fatalf("matchCancel = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestMaterialize(t *testing.T) {
	op := &adapterv0.Operation{OpId: 3}
	tests := []struct {
		name                string
		out                 *adapterv0.Outcome
		err                 error
		wantSt              adapterv0.Status
		wantMsg             string
		wantD, wantF, wantC int64
	}{
		{name: "nil nil", wantSt: adapterv0.Status_ERROR, wantMsg: "nil outcome", wantD: 10, wantF: 10, wantC: 20},
		{name: "nil err", err: errors.New("boom"), wantSt: adapterv0.Status_ERROR, wantMsg: "boom", wantD: 10, wantF: 10, wantC: 20},
		{name: "nil cancelled", err: context.Canceled, wantSt: adapterv0.Status_CANCELLED, wantMsg: "context canceled", wantD: 10, wantF: 10, wantC: 20},
		{name: "outcome kept", out: &adapterv0.Outcome{Status: adapterv0.Status_OK, DispatchedMonoNano: 12, FirstByteMonoNano: 14, CompletedMonoNano: 18}, wantSt: adapterv0.Status_OK, wantD: 12, wantF: 14, wantC: 18},
		{name: "nil deadline", err: context.DeadlineExceeded, wantSt: adapterv0.Status_TIMEOUT, wantMsg: "context deadline exceeded", wantD: 10, wantF: 10, wantC: 20},
		{name: "outcome deadline", out: &adapterv0.Outcome{Status: adapterv0.Status_ERROR}, err: fmt.Errorf("call: %w", context.DeadlineExceeded), wantSt: adapterv0.Status_TIMEOUT, wantMsg: "call: context deadline exceeded", wantD: 10, wantF: 10, wantC: 20},
		{name: "outcome cancelled", out: &adapterv0.Outcome{Status: adapterv0.Status_OK}, err: context.Canceled, wantSt: adapterv0.Status_CANCELLED, wantMsg: "context canceled", wantD: 10, wantF: 10, wantC: 20},
		{name: "message kept", out: &adapterv0.Outcome{Status: adapterv0.Status_ERROR, ErrorMessage: "own"}, err: errors.New("other"), wantSt: adapterv0.Status_ERROR, wantMsg: "own", wantD: 10, wantF: 10, wantC: 20},
		{name: "first clamps to completed", out: &adapterv0.Outcome{Status: adapterv0.Status_OK, DispatchedMonoNano: 30, CompletedMonoNano: 25}, wantSt: adapterv0.Status_OK, wantD: 30, wantF: 25, wantC: 25},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := materialize(op, 10, 20, tt.out, tt.err)
			if got.GetOpId() != 3 || got.GetStatus() != tt.wantSt || got.GetErrorMessage() != tt.wantMsg {
				t.Fatalf("got id=%d %s %q", got.GetOpId(), got.GetStatus(), got.GetErrorMessage())
			}
			if got.GetDispatchedMonoNano() != tt.wantD || got.GetFirstByteMonoNano() != tt.wantF || got.GetCompletedMonoNano() != tt.wantC {
				t.Fatalf("stamps d=%d f=%d c=%d", got.GetDispatchedMonoNano(), got.GetFirstByteMonoNano(), got.GetCompletedMonoNano())
			}
		})
	}
}
