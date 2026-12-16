package sidecar_test

import (
	"context"
	"strings"
	"testing"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"github.com/dipjyotimetia/typhon/extensions/sidecar"
	"github.com/dipjyotimetia/typhon/extensions/temporal"
)

func TestCheckHostAndNeedBackend(t *testing.T) {
	cfg := map[string]string{"allow_hosts": "127.0.0.1,Mocks"}
	if err := sidecar.CheckHost(cfg, "x", "mocks"); err != nil {
		t.Fatal(err)
	}
	if err := sidecar.CheckHost(cfg, "x", "evil.example"); err == nil || !strings.Contains(err.Error(), "not allowlisted") {
		t.Fatalf("unlisted host: %v", err)
	}
	if err := sidecar.NeedBackend(cfg, "x", "project"); err == nil {
		t.Fatal("no backend outside lab accepted")
	}
	if err := sidecar.NeedBackend(map[string]string{"lab": "true"}, "x", "project"); err != nil {
		t.Fatal(err)
	}
}

// The handler runs the adapter's ops once Prepare configured it, and a
// refused configuration answers not ready.
func TestHandlerPrepareAndExecute(t *testing.T) {
	ctx := context.Background()
	h := temporal.NewHandler()
	res, err := h.Prepare(ctx, &adapterv0.PrepareRequest{Config: map[string]string{}})
	if err != nil || res.GetReady() {
		t.Fatalf("prepared without a backend outside lab: %v %v", res, err)
	}
	res, err = h.Prepare(ctx, &adapterv0.PrepareRequest{Config: map[string]string{"lab": "true"}})
	if err != nil || !res.GetReady() {
		t.Fatalf("lab prepare: %v %v", res, err)
	}
	v, _ := h.Validate(ctx, &adapterv0.ValidateRequest{Kinds: []*adapterv0.OperationKind{{Name: "scan"}}})
	if v.GetOk() {
		t.Fatal("unknown kind validated")
	}
	out, err := h.Execute(ctx, &adapterv0.Operation{OpId: 1, Kind: "start_workflow", Payload: []byte(`{"workflow":"W","id":"w1"}`)})
	if err != nil || out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("execute: %v %v", out, err)
	}
	if _, err := h.Shutdown(ctx, &adapterv0.ShutdownRequest{}); err != nil {
		t.Fatal(err)
	}
}
