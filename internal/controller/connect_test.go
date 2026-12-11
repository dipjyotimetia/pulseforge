package controller

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/contracts/worker/v0/workerv0connect"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
)

func connectClient(t *testing.T, m *Manager) (workerv0connect.WorkerControlClient, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(m.Handler())
	t.Cleanup(srv.Close)
	return workerv0connect.NewWorkerControlClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL))), srv
}

func withToken(ctx context.Context, token string) context.Context {
	ctx, info := connect.NewClientContext(ctx)
	info.RequestHeader().Set("Authorization", "Bearer "+token)
	return ctx
}

// A Connect-protocol client (HTTP/1.1 here) registers and watches the run.
func TestConnectRegisterAndWatch(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	client, _ := connectClient(t, m)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sum, _ := canonical.Digest(plan)
	reg, err := client.Register(withToken(ctx, IssueToken(testSecret, RoleWorker, "w1")), &workerv0.RegisterRequest{
		RunId: "demo", WorkerInstanceId: "w1", PlanContentDigest: sum[:],
	})
	if err != nil || reg.GetWorkerId() != "w1" {
		t.Fatalf("register %+v %v", reg, err)
	}
	// A worker token cannot read status, and errors keep their code.
	bad, err := client.Watch(withToken(ctx, IssueToken(testSecret, RoleWorker, "w1")), &workerv0.WatchRequest{})
	if err == nil {
		_, err = bad.Receive()
	}
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("worker watch: %v", err)
	}
	stream, err := client.Watch(withToken(ctx, IssueToken(testSecret, RoleViewer, "v")), &workerv0.WatchRequest{IntervalNano: int64(50 * time.Millisecond)})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	first, err := stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if first.GetPhase() != string(PhaseValidated) || len(first.GetWorkers()) != 1 || first.GetWorkers()[0].GetLease() != leaseActive {
		t.Fatalf("first status %+v", first)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	next, err := stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if next.GetPhase() != string(PhaseRunning) || next.GetHardEndUnixNano() == 0 {
		t.Fatalf("after start %+v", next)
	}
}

func TestStatusMetricsAndDashboard(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2})
	if err := m.Open(op, testPlan("demo", int64(time.Minute), 2)); err != nil {
		t.Fatal(err)
	}
	_, srv := connectClient(t, m)
	get := func(path, token string) (int, string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, srv.URL+path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(body)
	}
	if code, _ := get("/api/status", ""); code != http.StatusUnauthorized {
		t.Fatalf("status without token: %d", code)
	}
	if code, _ := get("/api/status", IssueToken(testSecret, RoleWorker, "w")); code != http.StatusForbidden {
		t.Fatalf("status with worker token: %d", code)
	}
	code, body := get("/api/status", IssueToken(testSecret, RoleViewer, "v"))
	if code != http.StatusOK {
		t.Fatalf("status: %d %s", code, body)
	}
	var st struct {
		RunID string `json:"runId"`
		Phase string `json:"phase"`
		Slots int    `json:"slots"`
	}
	if err := json.Unmarshal([]byte(body), &st); err != nil || st.RunID != "demo" || st.Phase != "validated" || st.Slots != 2 {
		t.Fatalf("status json %s %v", body, err)
	}
	code, body = get("/metrics", "")
	if code != http.StatusOK || !strings.Contains(body, `pulseforge_controller_phase{phase="validated"} 1`) || !strings.Contains(body, "pulseforge_controller_slots 2") {
		t.Fatalf("metrics %d\n%s", code, body)
	}
	if code, body = get("/", ""); code != http.StatusOK || !strings.Contains(body, "PulseForge controller") {
		t.Fatalf("dashboard %d", code)
	}
}
