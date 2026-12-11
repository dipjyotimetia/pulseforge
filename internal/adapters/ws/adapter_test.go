package ws

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/coder/websocket"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

func TestEchoAndReject(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer c.CloseNow()
		_, msg, err := c.Read(context.Background())
		if err != nil {
			return
		}
		_ = c.Write(context.Background(), websocket.MessageText, msg)
		_ = c.Close(websocket.StatusNormalClosure, "")
	}))
	defer srv.Close()

	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := a.OpenSession(ctx, "s", nil); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(map[string]string{"url": srv.URL, "message": "ping-body"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(ctx, "s", &adapterv0.Operation{OpId: 5, Kind: "websocket", Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
	if got := decodeBody(t, out); got != "ping-body" {
		t.Fatalf("body %q", got)
	}
	if err := a.CloseSession(ctx, "s"); err != nil {
		t.Fatal(err)
	}
	if err := a.Shutdown(ctx); err != nil || a.Shutdown(ctx) != nil {
		t.Fatal("shutdown")
	}
}

func TestNonLoopbackRejected(t *testing.T) {
	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	cases := []string{
		"ws://192.0.2.1/socket",
		"http://example.com/chat",
		"ws://169.254.1.1/meta",
		"ws://[fe80::1]/local",
	}
	for _, rawURL := range cases {
		payload, err := json.Marshal(map[string]string{"url": rawURL, "message": "x"})
		if err != nil {
			t.Fatal(err)
		}
		out, err := a.Execute(ctx, "s", &adapterv0.Operation{Kind: "websocket", Payload: payload})
		if err != nil {
			t.Fatal(err)
		}
		if out.GetStatus() != adapterv0.Status_REJECTED {
			t.Fatalf("%s status %s (%s)", rawURL, out.GetStatus(), out.GetErrorMessage())
		}
	}

	allowed := New()
	if err := allowed.Prepare(ctx, nil, map[string]string{"allow_hosts": "169.254.1.1,fe80::1"}); err != nil {
		t.Fatal(err)
	}
	for _, rawURL := range []string{"ws://169.254.1.1/meta", "ws://[fe80::1]/local"} {
		payload, _ := json.Marshal(map[string]string{"url": rawURL, "message": "x"})
		out, err := allowed.Execute(ctx, "s", &adapterv0.Operation{Kind: "websocket", Payload: payload})
		if err != nil {
			t.Fatal(err)
		}
		if out.GetStatus() != adapterv0.Status_REJECTED {
			t.Fatalf("allowlisted link-local %s status %s", rawURL, out.GetStatus())
		}
	}
}

func TestUnknownKindRejected(t *testing.T) {
	a := New()
	if err := a.Prepare(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(context.Background(), "s", &adapterv0.Operation{Kind: "step", Payload: []byte(`{"url":"ws://127.0.0.1/x"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("status %s", out.GetStatus())
	}
}

func TestDescriptorOmitsStep(t *testing.T) {
	d := New().Descriptor()
	if d.GetName() != "websocket" || d.GetContractVersion() != "0.1.0" {
		t.Fatalf("descriptor %+v", d)
	}
	kinds := d.GetKinds()
	if len(kinds) != 5 || kinds[0].GetName() != "websocket" || kinds[0].GetInteractionShape() != "Call" {
		t.Fatalf("kinds %+v", kinds)
	}
	for _, k := range kinds {
		if k.GetName() == "step" {
			t.Fatal("descriptor lists kind step")
		}
	}
}

func decodeBody(t *testing.T, out *adapterv0.Outcome) string {
	t.Helper()
	raw := out.GetCapturesJson()
	if len(raw) == 0 || raw[0] != '{' {
		t.Fatalf("captures %s", raw)
	}
	var cap captured
	if err := json.Unmarshal(raw, &cap); err != nil {
		t.Fatal(err)
	}
	return cap.Body
}
