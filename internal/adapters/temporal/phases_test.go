package temporal

import (
	"context"
	"encoding/json"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
)

var httpPhases = []string{"blocked", "dns", "connect", "tls", "sending", "waiting", "receiving"}

func execMeasured(t *testing.T, a *Adapter, kind string, payload map[string]string) (*adapterv0.Outcome, int64, int64) {
	t.Helper()
	raw, _ := json.Marshal(payload)
	op := &opmeta.Op{}
	out, err := a.Execute(opmeta.With(context.Background(), op), "s", &adapterv0.Operation{Kind: kind, Payload: raw})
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

func TestPhasesAndBytes(t *testing.T) {
	srv, _ := fakeFrontend(t)
	for _, tc := range []struct {
		name   string
		client Client
		phases []string
	}{
		{"memory", NewMemClient(), []string{"waiting"}},
		{"http", &HTTPClient{BaseURL: srv.URL, Namespace: "ns", TaskQueue: "orders"}, httpPhases},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := New(tc.client)
			out, sent, recv := execMeasured(t, a, "start_workflow", map[string]string{"workflow": "Checkout", "id": "w1", "input": `{"sku":1}`})
			if out.GetStatus() != adapterv0.Status_OK {
				t.Fatal(out.GetErrorMessage())
			}
			ph := checkPhases(t, out, tc.phases)
			t.Logf("start phases %v", ph)
			if sent != int64(len(`{"sku":1}`)) || recv != 0 {
				t.Fatalf("start bytes sent=%d recv=%d", sent, recv)
			}
			out, sent, recv = execMeasured(t, a, "signal", map[string]string{"workflow_id": "w1", "signal": "go", "input": "ready"})
			if out.GetStatus() != adapterv0.Status_OK {
				t.Fatal(out.GetErrorMessage())
			}
			checkPhases(t, out, tc.phases)
			if sent != 5 || recv != 0 {
				t.Fatalf("signal bytes sent=%d recv=%d", sent, recv)
			}
			out, sent, recv = execMeasured(t, a, "query", map[string]string{"workflow_id": "w1", "query": "state"})
			if out.GetStatus() != adapterv0.Status_OK {
				t.Fatal(out.GetErrorMessage())
			}
			checkPhases(t, out, tc.phases)
			if sent != 0 || recv != int64(len("ready")) {
				t.Fatalf("query bytes sent=%d recv=%d", sent, recv)
			}
			// A rejected op made no call: no phases, no bytes.
			out, sent, _ = execMeasured(t, a, "signal", map[string]string{"workflow_id": "w1"})
			if out.GetStatus() != adapterv0.Status_REJECTED || len(out.GetPhasesNano()) != 0 || sent != 0 {
				t.Fatalf("rejected: %s %v sent=%d", out.GetStatus(), out.GetPhasesNano(), sent)
			}
		})
	}
}
