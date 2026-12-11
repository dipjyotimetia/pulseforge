package driver

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

func TestExecuteTable(t *testing.T) {
	echo := func(_ context.Context, name, input string) (string, error) { return name + ":" + input, nil }
	fail := func(err error) Handler {
		return func(context.Context, string, string) (string, error) { return "", err }
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, cancelExp := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancelExp()
	step := func(payload string) *adapterv0.Operation {
		return &adapterv0.Operation{OpId: 5, Kind: "step", Payload: []byte(payload)}
	}
	tests := []struct {
		name      string
		h         Handler
		ctx       context.Context
		op        *adapterv0.Operation
		shut      bool
		wantSt    adapterv0.Status
		wantClass string
		wantMsg   string
		wantCap   string
	}{
		{name: "ok", h: echo, op: step(`{"name":" a ","input":"x"}`), wantSt: adapterv0.Status_OK, wantCap: `{"output":"a:x"}`},
		{name: "nil op", h: echo, wantSt: adapterv0.Status_REJECTED, wantClass: "rejected", wantMsg: "unknown kind "},
		{name: "shut down", h: echo, shut: true, op: step(`{"name":"a"}`), wantSt: adapterv0.Status_ERROR, wantClass: "error", wantMsg: "adapter shut down"},
		{name: "nil handler", op: step(`{"name":"a"}`), wantSt: adapterv0.Status_ERROR, wantClass: "error", wantMsg: "nil handler"},
		{name: "empty payload", h: echo, op: step(``), wantSt: adapterv0.Status_REJECTED, wantClass: "rejected", wantMsg: "invalid payload"},
		{name: "bad json", h: echo, op: step(`[`), wantSt: adapterv0.Status_REJECTED, wantClass: "rejected", wantMsg: "invalid payload"},
		{name: "blank name", h: echo, op: step(`{"name":" "}`), wantSt: adapterv0.Status_REJECTED, wantClass: "rejected", wantMsg: "name is required"},
		{name: "cancelled before", h: echo, ctx: cancelled, op: step(`{"name":"a"}`), wantSt: adapterv0.Status_CANCELLED, wantClass: "cancelled", wantMsg: "context canceled"},
		{name: "expired before", h: echo, ctx: expired, op: step(`{"name":"a"}`), wantSt: adapterv0.Status_TIMEOUT, wantClass: "timeout"},
		{name: "handler error", h: fail(errors.New("nope")), op: step(`{"name":"a"}`), wantSt: adapterv0.Status_ERROR, wantClass: "error", wantMsg: "nope"},
		{name: "handler timeout", h: fail(fmt.Errorf("call: %w", context.DeadlineExceeded)), op: step(`{"name":"a"}`), wantSt: adapterv0.Status_TIMEOUT, wantClass: "timeout"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := New(tt.h)
			if tt.shut {
				_ = a.Shutdown(t.Context())
			}
			ctx := tt.ctx
			if ctx == nil {
				ctx = t.Context()
			}
			out, err := a.Execute(ctx, "s", tt.op)
			if err != nil {
				t.Fatal(err)
			}
			if out.GetStatus() != tt.wantSt || out.GetErrorClass() != tt.wantClass {
				t.Fatalf("got %s/%q (%s), want %s/%q", out.GetStatus(), out.GetErrorClass(), out.GetErrorMessage(), tt.wantSt, tt.wantClass)
			}
			if tt.wantMsg != "" && out.GetErrorMessage() != tt.wantMsg {
				t.Fatalf("message %q, want %q", out.GetErrorMessage(), tt.wantMsg)
			}
			wantCap := tt.wantCap
			if wantCap == "" {
				wantCap = `{}`
			}
			if string(out.GetCapturesJson()) != wantCap {
				t.Fatalf("captures %s, want %s", out.GetCapturesJson(), wantCap)
			}
		})
	}
}

func TestSessions(t *testing.T) {
	a := &Adapter{}
	if err := a.OpenSession(t.Context(), "k", nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := a.sessions["k"]; !ok {
		t.Fatal("session not recorded")
	}
	for _, key := range []string{"k", "unknown"} {
		if err := a.CloseSession(t.Context(), key); err != nil {
			t.Fatalf("CloseSession(%q) = %v", key, err)
		}
	}
	if len(a.sessions) != 0 {
		t.Fatalf("sessions left: %v", a.sessions)
	}
}

func TestMustJSONNonObject(t *testing.T) {
	for _, v := range []any{"str", func() {}} {
		if got := string(mustJSON(v)); got != `{}` {
			t.Fatalf("mustJSON(%T) = %s", v, got)
		}
	}
}
