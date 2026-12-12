package run

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/adapters/pubsub"
	"github.com/dipjyotimetia/pulseforge/internal/tlsconf/tlstest"
)

const kafkaPlan = `name: k
seed: 1
hardEnd: 5s
allowHosts: [127.0.0.1]
capabilities:
  - adapter: kafka
scenarios:
  - name: s
    workload: closed:1
    slots: 1
    steps:
      - name: produce
        op: kafka
        kind: produce
        payload: {topic: orders, value: hello-kafka}
        timeout: 2s
      - name: consume
        op: kafka
        kind: consume
        payload: {topic: orders, group: g1, match: hello-kafka}
        timeout: 2s
      - end: true
`

// Regression (H6): a run with kafka steps starts the Kafka adapter and
// routes produce and consume to it (in-memory broker in lab mode).
func TestKafkaStepsInLabRun(t *testing.T) {
	t.Setenv(EnvKafkaBrokers, "")
	var status bytes.Buffer
	sum, err := Execute(context.Background(), Config{
		Plan: compileYAML(t, kafkaPlan), OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, Lab: true, Status: &status,
	})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Completed != 1 || sum.Failed != 0 {
		t.Fatalf("completed %d failed %d counters %v", sum.Completed, sum.Failed, sum.Counters)
	}
	if !strings.Contains(status.String(), "in-memory broker") {
		t.Fatalf("no in-memory warning: %q", status.String())
	}
}

// Regression (H6): outside lab mode a kafka plan needs real brokers, and
// they must be allowlisted.
func TestKafkaWithoutBrokersFailsOutsideLab(t *testing.T) {
	t.Setenv(EnvKafkaBrokers, "")
	sum, err := Execute(context.Background(), Config{
		Plan: compileYAML(t, kafkaPlan), OutDir: filepath.Join(t.TempDir(), "out"), AllowHosts: []string{"127.0.0.1"},
	})
	if err == nil || sum.ExitCode != 3 || !strings.Contains(err.Error(), "names no brokers") {
		t.Fatalf("exit %d err %v", sum.ExitCode, err)
	}
	t.Setenv(EnvKafkaBrokers, "kafka.internal:9092")
	_, err = Execute(context.Background(), Config{
		Plan: compileYAML(t, kafkaPlan), OutDir: filepath.Join(t.TempDir(), "out2"), AllowHosts: []string{"127.0.0.1"},
	})
	if err == nil || !strings.Contains(err.Error(), "not allowlisted") {
		t.Fatalf("unlisted broker: %v", err)
	}
}

// Regression (A8): a pubsub plan with no Pub/Sub project fails outside lab
// mode instead of silently using the in-memory stand-in.
func TestPubSubInMemoryOnlyInLab(t *testing.T) {
	t.Setenv(pubsub.EnvProject, "")
	plan := compileYAML(t, "name: p\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\ncapabilities:\n  - adapter: pubsub\n"+
		"scenarios:\n  - name: s\n    workload: closed:1\n    slots: 1\n    steps:\n"+
		"      - {name: pub, op: pubsub, kind: publish, url: '{\"topic\":\"t\",\"data\":\"x\"}', timeout: 1s}\n      - end: true\n")
	_, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"), AllowHosts: []string{"127.0.0.1"}})
	if err == nil || !strings.Contains(err.Error(), pubsub.EnvProject) {
		t.Fatalf("err %v", err)
	}
	var status bytes.Buffer
	if _, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out2"), AllowHosts: []string{"127.0.0.1"}, Lab: true, Status: &status}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(status.String(), "in-memory stand-in") {
		t.Fatalf("no warning: %q", status.String())
	}
}

// Regression (H7/H8): plan-level adapter options reach the HTTP adapter: a
// private CA from adapters.http.tls, and HTTP/2 negotiated over TLS.
func TestPlanAdapterOptionsReachHTTP(t *testing.T) {
	pki := tlstest.New(t)
	var proto atomic.Value
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proto.Store(r.Proto)
	}))
	srv.EnableHTTP2 = true
	srv.TLS = pki.ServerConfig(false)
	srv.StartTLS()
	defer srv.Close()
	plan := compileYAML(t, "name: h2\nseed: 1\nhardEnd: 3s\nallowHosts: [127.0.0.1]\n"+
		"adapters:\n  http:\n    tls: {caFile: '"+pki.CAFile+"'}\n"+
		"scenarios:\n  - name: s\n    workload: closed:1\n    slots: 1\n    steps:\n"+
		"      - {name: get, op: http, kind: get, url: '"+srv.URL+"/', timeout: 2s}\n      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"), AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Completed != 1 || proto.Load() != "HTTP/2.0" {
		t.Fatalf("completed %d proto %v counters %v", sum.Completed, proto.Load(), sum.Counters)
	}
}

// Regression (A3): a journey keeps one WebSocket connection across its
// steps, and the connection is closed when the journey ends.
func TestWebSocketSessionInRun(t *testing.T) {
	var conns, closed atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		conns.Add(1)
		defer closed.Add(1)
		defer c.CloseNow()
		for {
			typ, msg, err := c.Read(context.Background())
			if err != nil {
				return
			}
			_ = c.Write(context.Background(), typ, append([]byte("echo:"), msg...))
		}
	}))
	defer srv.Close()
	ws := "ws" + strings.TrimPrefix(srv.URL, "http")
	plan := compileYAML(t, "name: w\nseed: 1\nhardEnd: 5s\nallowHosts: [127.0.0.1]\ncapabilities:\n  - adapter: websocket\n"+
		"scenarios:\n  - name: s\n    workload: closed:1\n    slots: 1\n    steps:\n"+
		"      - {name: connect, op: websocket, kind: ws_connect, url: '"+ws+"', timeout: 2s}\n"+
		"      - {name: send1, op: websocket, kind: ws_send, body: one, timeout: 2s}\n"+
		"      - {name: recv1, op: websocket, kind: ws_receive, payload: {match: 'echo:one'}, timeout: 2s}\n"+
		"      - {name: send2, op: websocket, kind: ws_send, body: two, timeout: 2s}\n"+
		"      - {name: recv2, op: websocket, kind: ws_receive, payload: {match: 'echo:two'}, timeout: 2s}\n"+
		"      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"), AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Completed != 1 || sum.Failed != 0 {
		t.Fatalf("completed %d failed %d counters %v", sum.Completed, sum.Failed, sum.Counters)
	}
	deadline := time.Now().Add(5 * time.Second)
	for closed.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if conns.Load() != 1 || closed.Load() != 1 {
		t.Fatalf("connections %d closed %d, want 1 and 1", conns.Load(), closed.Load())
	}
}

// shutdownCounter is the in-process Kafka adapter with its Shutdown RPC
// counted.
type shutdownCounter struct {
	adapterv0.AdapterServer
	calls *atomic.Int32
}

func (s shutdownCounter) Shutdown(ctx context.Context, req *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	s.calls.Add(1)
	return s.AdapterServer.Shutdown(ctx, req)
}

// Regression: the run shuts the host down before it stops the in-process
// Kafka server, so the adapter's Shutdown RPC arrives and its broker
// clients close. Before, the server was stopped first and Shutdown never
// ran, leaking the producer and consumer groups of every run.
func TestKafkaAdapterShutdownReachesServer(t *testing.T) {
	t.Setenv(EnvKafkaBrokers, "")
	var calls atomic.Int32
	orig := newKafkaServer
	newKafkaServer = func() adapterv0.AdapterServer { return shutdownCounter{AdapterServer: orig(), calls: &calls} }
	t.Cleanup(func() { newKafkaServer = orig })
	var status bytes.Buffer
	if _, err := Execute(context.Background(), Config{
		Plan: compileYAML(t, kafkaPlan), OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, Lab: true, Status: &status,
	}); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("kafka adapter Shutdown called %d times, want 1", got)
	}
}
