package pubsub

import (
	"context"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
)

var httpPhases = []string{"blocked", "dns", "connect", "tls", "sending", "waiting", "receiving"}

func execMeasured(t *testing.T, a *Adapter, kind, payload string) (*adapterv0.Outcome, int64, int64) {
	t.Helper()
	op := &opmeta.Op{}
	out, err := a.Execute(opmeta.With(context.Background(), op), "s", &adapterv0.Operation{Kind: kind, Payload: []byte(payload)})
	if err != nil {
		t.Fatal(err)
	}
	s, r := op.Bytes()
	return out, s, r
}

func checkPhases(t *testing.T, out *adapterv0.Outcome, names []string) map[string]int64 {
	t.Helper()
	ph := out.GetPhasesNano()
	if len(ph) != len(names) {
		t.Fatalf("phases %v, want %v", ph, names)
	}
	var sum int64
	for _, k := range names {
		v, ok := ph[k]
		if !ok || v < 0 {
			t.Fatalf("phase %s = %d (present %v)", k, v, ok)
		}
		sum += v
	}
	if total := out.GetCompletedMonoNano() - out.GetDispatchedMonoNano(); sum > total {
		t.Fatalf("phases sum %d > op duration %d: %v", sum, total, ph)
	}
	return ph
}

func TestMemoryPhasesAndBytes(t *testing.T) {
	a := New()
	out, sent, recv := execMeasured(t, a, "publish", `{"topic":"t","body":"hello"}`)
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatal(out.GetErrorMessage())
	}
	checkPhases(t, out, []string{"waiting"})
	if sent != 5 || recv != 0 {
		t.Fatalf("publish bytes sent=%d recv=%d", sent, recv)
	}
	out, sent, recv = execMeasured(t, a, "pull", `{"topic":"t","group":"g"}`)
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatal(out.GetErrorMessage())
	}
	checkPhases(t, out, []string{"waiting"})
	if sent != 0 || recv != 5 {
		t.Fatalf("pull bytes sent=%d recv=%d", sent, recv)
	}
	// An empty pull moved no message.
	out, _, recv = execMeasured(t, a, "pull", `{"topic":"t","group":"g"}`)
	if out.GetErrorClass() != "empty" || recv != 0 {
		t.Fatalf("empty pull: %s recv=%d", out.GetErrorClass(), recv)
	}
	checkPhases(t, out, []string{"waiting"})
}

func TestGCPPhasesAndBytes(t *testing.T) {
	srv := fakePubSub(t)
	a := New()
	a.SetBackend(&GCPBackend{Project: "p1", Endpoint: srv.URL, Token: func(context.Context) (string, error) { return "tok", nil }})

	out, sent, recv := execMeasured(t, a, "publish", `{"topic":"orders","body":"hello"}`)
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatal(out.GetErrorMessage())
	}
	ph := checkPhases(t, out, httpPhases)
	t.Logf("publish phases %v", ph)
	if ph["connect"] <= 0 || ph["waiting"] <= 0 {
		t.Fatalf("first publish: %v", ph)
	}
	// Message data, not the REST envelope.
	if sent != 5 || recv != 0 {
		t.Fatalf("publish bytes sent=%d recv=%d", sent, recv)
	}

	// Pull is two requests (pull, acknowledge) on the kept-alive connection.
	out, sent, recv = execMeasured(t, a, "pull", `{"topic":"orders","group":"orders-sub"}`)
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatal(out.GetErrorMessage())
	}
	ph = checkPhases(t, out, httpPhases)
	t.Logf("pull phases %v", ph)
	if ph["connect"] != 0 || ph["waiting"] <= 0 {
		t.Fatalf("pull: %v", ph)
	}
	if sent != 0 || recv != 5 {
		t.Fatalf("pull bytes sent=%d recv=%d", sent, recv)
	}

	// A failed call still carries its phases.
	out, _, _ = execMeasured(t, a, "publish", `{"topic":"nope","body":"x"}`)
	if out.GetStatus() != adapterv0.Status_ERROR {
		t.Fatalf("status %s", out.GetStatus())
	}
	checkPhases(t, out, httpPhases)
}
