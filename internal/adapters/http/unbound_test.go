package httpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
)

// In a plan with bind steps every response is captured, except for an op
// the run marks Unbound (no bind can read it); an op with its own capture
// rules is captured even if marked.
func TestUnboundOpSkipsCapture(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Token", "t1")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	a := New()
	prep(t, a, map[string]string{"allow_hosts": hostOf(t, srv.URL)})
	raw, _ := json.Marshal(map[string]any{"url": srv.URL})
	exec := func(unbound bool, rules []*adapterv0.CaptureRule) *adapterv0.Outcome {
		t.Helper()
		ctx := opmeta.With(context.Background(), &opmeta.Op{Unbound: unbound})
		out, err := a.Execute(ctx, "", &adapterv0.Operation{OpId: 1, Kind: "get", Payload: raw, Captures: rules})
		if err != nil || out.GetStatus() != adapterv0.Status_OK {
			t.Fatalf("execute: %v %v", out, err)
		}
		return out
	}
	if out := exec(false, nil); len(out.GetCapturesJson()) == 0 {
		t.Fatal("bound op: no capture")
	}
	out := exec(true, nil)
	if len(out.GetCapturesJson()) != 0 {
		t.Fatalf("unbound op captured %q", out.GetCapturesJson())
	}
	if out.GetNativeCode() != 200 {
		t.Fatalf("unbound op lost its status: %d", out.GetNativeCode())
	}
	rules := []*adapterv0.CaptureRule{{RuleType: "header", Rule: "X-Token"}}
	if out := exec(true, rules); len(out.GetCapturesJson()) == 0 {
		t.Fatal("op with capture rules not captured")
	}
}
