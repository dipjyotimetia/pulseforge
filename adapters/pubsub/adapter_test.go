package pubsub

import (
	"context"
	"encoding/json"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

func TestPublishPullIndependentGroups(t *testing.T) {
	b := NewBroker()
	b.Publish("orders", "hello")
	got, ok := b.Pull("orders", "g1")
	if !ok || got != "hello" {
		t.Fatalf("g1 %q ok=%v", got, ok)
	}
	got, ok = b.Pull("orders", "g2")
	if !ok || got != "hello" {
		t.Fatalf("g2 %q ok=%v", got, ok)
	}
	if _, ok = b.Pull("orders", "g1"); ok {
		t.Fatal("g1 cursor did not advance")
	}

	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	a.SetBroker(b)
	out, err := a.Execute(ctx, "s", op("pull", map[string]string{"topic": "orders", "group": "g3"}))
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s %s", out.GetStatus(), out.GetErrorMessage())
	}
	if body := decodeBody(t, out); body != "hello" {
		t.Fatalf("g3 body %q", body)
	}

	fresh := New()
	if err := fresh.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	pub, err := fresh.Execute(ctx, "s", op("publish", map[string]string{"topic": "ticks", "body": "one"}))
	if err != nil {
		t.Fatal(err)
	}
	if pub.GetStatus() != adapterv0.Status_OK || decodeBody(t, pub) != "one" {
		t.Fatalf("publish %+v %s", pub.GetStatus(), pub.GetCapturesJson())
	}
	p1, err := fresh.Execute(ctx, "s", op("pull", map[string]string{"topic": "ticks", "group": "a"}))
	if err != nil {
		t.Fatal(err)
	}
	p2, err := fresh.Execute(ctx, "s", op("pull", map[string]string{"topic": "ticks", "group": "b"}))
	if err != nil {
		t.Fatal(err)
	}
	if decodeBody(t, p1) != "one" || decodeBody(t, p2) != "one" {
		t.Fatalf("bodies %s %s", p1.GetCapturesJson(), p2.GetCapturesJson())
	}
	if err := fresh.Shutdown(ctx); err != nil || fresh.Shutdown(ctx) != nil {
		t.Fatal("shutdown")
	}
}

func TestEmptyTopicRejected(t *testing.T) {
	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"publish", "pull"} {
		out, err := a.Execute(ctx, "s", op(kind, map[string]string{"topic": "  ", "body": "x"}))
		if err != nil {
			t.Fatal(err)
		}
		if out.GetStatus() != adapterv0.Status_REJECTED {
			t.Fatalf("%s status %s", kind, out.GetStatus())
		}
	}
	out, err := a.Execute(ctx, "s", &adapterv0.Operation{Kind: "step", Payload: []byte(`{"topic":"t"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("unknown %s", out.GetStatus())
	}
}

func TestDescriptorOmitsStep(t *testing.T) {
	d := New().Descriptor()
	if d.GetName() != "pubsub" || d.GetContractVersion() != "0.1.0" {
		t.Fatalf("descriptor %+v", d)
	}
	got := map[string]string{}
	for _, k := range d.GetKinds() {
		if k.GetName() == "step" {
			t.Fatal("descriptor lists kind step")
		}
		got[k.GetName()] = k.GetInteractionShape()
	}
	if got["publish"] != "Call" || got["pull"] != "Call" || len(got) != 2 {
		t.Fatalf("kinds %+v", got)
	}
}

func op(kind string, body map[string]string) *adapterv0.Operation {
	raw, err := json.Marshal(body)
	if err != nil {
		panic(err)
	}
	return &adapterv0.Operation{Kind: kind, Payload: raw}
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
