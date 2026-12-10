package temporal

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

func TestMemClientStartSignalQuery(t *testing.T) {
	ctx := context.Background()
	c := NewMemClient()
	runID, err := c.StartWorkflow(ctx, "order", "wf-1", "hello")
	if err != nil || runID == "" {
		t.Fatalf("start run %q err %v", runID, err)
	}
	if err := c.Signal(ctx, "wf-1", runID, "update", "payload-1"); err != nil {
		t.Fatal(err)
	}
	if err := c.Signal(ctx, "wf-1", runID, "update", "payload-2"); err != nil {
		t.Fatal(err)
	}
	got, err := c.Query(ctx, "wf-1", runID, "state")
	if err != nil {
		t.Fatal(err)
	}
	if got != "payload-2" {
		t.Fatalf("query %q", got)
	}
	empty, err := c.Query(ctx, "missing", "", "state")
	if err != nil {
		t.Fatal(err)
	}
	if empty != "" {
		t.Fatalf("missing query %q", empty)
	}
	if len(c.Starts()) != 1 || len(c.Signals()) != 2 {
		t.Fatalf("starts %d signals %d", len(c.Starts()), len(c.Signals()))
	}
}

func TestAdapterQueryReturnsSignalInput(t *testing.T) {
	ctx := context.Background()
	mem := NewMemClient()
	a := New(mem)
	if err := a.Prepare(ctx, map[string]string{"token": "super-secret"}, map[string]string{"address": ""}); err != nil {
		t.Fatal(err)
	}
	if err := a.OpenSession(ctx, "s1", nil); err != nil {
		t.Fatal(err)
	}

	start, err := a.Execute(ctx, "s1", op("start_workflow", 1, map[string]string{
		"workflow": "order",
		"id":       "wf-1",
		"input":    "hello",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if start.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("start %s %s", start.GetStatus(), start.GetErrorMessage())
	}
	startCap := decode(t, start)
	if startCap.RunID == "" {
		t.Fatal("missing run id")
	}

	sig, err := a.Execute(ctx, "s1", op("signal", 2, map[string]string{
		"workflow_id": "wf-1",
		"run_id":      startCap.RunID,
		"signal":      "update",
		"input":       "from-signal",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if sig.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("signal %s %s", sig.GetStatus(), sig.GetErrorMessage())
	}

	q, err := a.Execute(ctx, "s1", op("query", 3, map[string]string{
		"workflow_id": "wf-1",
		"run_id":      startCap.RunID,
		"query":       "state",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if q.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("query %s %s", q.GetStatus(), q.GetErrorMessage())
	}
	if got := decode(t, q).Output; got != "from-signal" {
		t.Fatalf("output %q", got)
	}
	if strings.Contains(string(q.GetCapturesJson()), "super-secret") {
		t.Fatal("secret leaked into captures")
	}

	if err := a.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestUnknownKindRejected(t *testing.T) {
	ctx := context.Background()
	a := New(NewMemClient())
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(ctx, "s", &adapterv0.Operation{Kind: "step", Payload: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("status %s", out.GetStatus())
	}
}

func TestMissingFieldsRejected(t *testing.T) {
	ctx := context.Background()
	a := New(nil)
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		kind string
		body map[string]string
	}{
		{"start_workflow", map[string]string{"id": "x"}},
		{"signal", map[string]string{"workflow_id": "wf"}},
		{"signal", map[string]string{"signal": "go"}},
		{"query", map[string]string{"workflow_id": "wf"}},
		{"query", map[string]string{"query": "state"}},
	}
	for _, tc := range cases {
		out, err := a.Execute(ctx, "s", op(tc.kind, 1, tc.body))
		if err != nil {
			t.Fatal(err)
		}
		if out.GetStatus() != adapterv0.Status_REJECTED {
			t.Fatalf("%s status %s", tc.kind, out.GetStatus())
		}
	}
	out, err := a.Execute(ctx, "s", &adapterv0.Operation{Kind: "query", Payload: []byte(`{`)})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("invalid payload %s", out.GetStatus())
	}
}

func TestClientErrorOmitsSecret(t *testing.T) {
	const secret = "super-secret-token"
	ctx := context.Background()
	a := New(errClient{err: errors.New("dial failed " + secret)})
	if err := a.Prepare(ctx, map[string]string{"token": secret}, nil); err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(ctx, "s", op("start_workflow", 4, map[string]string{"workflow": "order"}))
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_ERROR {
		t.Fatalf("status %s", out.GetStatus())
	}
	if strings.Contains(out.GetErrorMessage(), secret) {
		t.Fatalf("secret leaked: %s", out.GetErrorMessage())
	}
	if !strings.Contains(out.GetErrorMessage(), "[redacted]") {
		t.Fatalf("message %q", out.GetErrorMessage())
	}
}

func TestPrepareNonEmptyAddress(t *testing.T) {
	a := New(nil)
	err := a.Prepare(context.Background(), nil, map[string]string{"address": "localhost:7233"})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestDescriptorOmitsStep(t *testing.T) {
	d := New(nil).Descriptor()
	if d.GetName() != "temporal" || d.GetContractVersion() != "0.1.0" {
		t.Fatalf("descriptor %+v", d)
	}
	got := map[string]string{}
	for _, k := range d.GetKinds() {
		if k.GetName() == "step" {
			t.Fatal("descriptor lists kind step")
		}
		got[k.GetName()] = k.GetInteractionShape()
	}
	for _, name := range []string{"start_workflow", "signal", "query"} {
		if got[name] != "Call" {
			t.Fatalf("kind %s shape %q", name, got[name])
		}
	}
	if len(got) != 3 {
		t.Fatalf("kinds %+v", got)
	}
}

func TestPrepareInstallsMemClient(t *testing.T) {
	ctx := context.Background()
	a := New(nil)
	if err := a.Prepare(ctx, nil, map[string]string{}); err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(ctx, "", op("start_workflow", 9, map[string]string{"workflow": "order", "id": "wf"}))
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_OK || decode(t, out).RunID == "" {
		t.Fatalf("status %s cap %s", out.GetStatus(), out.GetCapturesJson())
	}
}

type errClient struct{ err error }

func (e errClient) StartWorkflow(context.Context, string, string, string) (string, error) {
	return "", e.err
}
func (e errClient) Signal(context.Context, string, string, string, string) error { return e.err }
func (e errClient) Query(context.Context, string, string, string) (string, error) {
	return "", e.err
}

func op(kind string, id uint64, body map[string]string) *adapterv0.Operation {
	raw, err := json.Marshal(body)
	if err != nil {
		panic(err)
	}
	return &adapterv0.Operation{OpId: id, Kind: kind, Payload: raw}
}

func decode(t *testing.T, out *adapterv0.Outcome) captured {
	t.Helper()
	if len(out.GetCapturesJson()) == 0 || out.GetCapturesJson()[0] != '{' {
		t.Fatalf("captures %s", out.GetCapturesJson())
	}
	var cap captured
	if err := json.Unmarshal(out.GetCapturesJson(), &cap); err != nil {
		t.Fatal(err)
	}
	return cap
}
