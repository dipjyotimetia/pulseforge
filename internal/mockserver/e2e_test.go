package mockserver_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/cli"
	"github.com/dipjyotimetia/typhon/internal/extadapter"
	"github.com/dipjyotimetia/typhon/internal/mockserver"
)

// TestRunMatchesServerTruth runs a real load test against the mock server
// and checks the report against what the server recorded: every request
// and error counted once, and every latency figure just above the
// server's service time. It is the end-to-end check of the numbers
// Typhon reports.
func TestRunMatchesServerTruth(t *testing.T) {
	if testing.Short() {
		t.Skip("runs a 6s load test")
	}
	ms := func(n int) mockserver.Duration { return mockserver.Duration(time.Duration(n) * time.Millisecond) }
	cfg := mockserver.Config{
		Seed:   5,
		Listen: mockserver.Listen{HTTP: "127.0.0.1:0", GRPC: "127.0.0.1:0", PubSub: "127.0.0.1:0", Temporal: "127.0.0.1:0"},
		Endpoints: map[string]mockserver.Endpoint{
			mockserver.EPLogin:         {Latency: mockserver.Latency{Kind: "fixed", Fixed: ms(20)}},
			mockserver.EPProduct:       {Latency: mockserver.Latency{Kind: "uniform", Min: ms(2), Max: ms(8)}},
			mockserver.EPCheckout:      {Latency: mockserver.Latency{Kind: "lognormal", Median: ms(15), P99: ms(60)}, ErrorRate: 0.1, ErrorStatus: 503},
			mockserver.EPGRPCEcho:      {Latency: mockserver.Latency{Kind: "fixed", Fixed: ms(3)}},
			mockserver.EPWSMessage:     {Latency: mockserver.Latency{Kind: "fixed", Fixed: ms(4)}},
			mockserver.EPPubSubPublish: {Latency: mockserver.Latency{Kind: "fixed", Fixed: ms(2)}},
			mockserver.EPTemporalStart: {Latency: mockserver.Latency{Kind: "fixed", Fixed: ms(6)}},
		},
		Subscriptions: map[string]string{"orders-sub": "orders"},
	}
	srv, err := mockserver.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	dir := t.TempDir()
	plan := fmt.Sprintf(`name: truth
seed: 1
hardEnd: 6s
allowHosts: ["127.0.0.1"]
capabilities:
  - adapter: http
  - adapter: websocket
  - adapter: grpc
adapters:
  pubsub:
    sidecar: {command: [./bin/typhon-pubsub]}
    kinds: [publish, pull]
    options: {project: p, emulator: "%[3]s"}
  temporal:
    sidecar: {command: [./bin/typhon-temporal]}
    kinds: [start_workflow, signal, query]
    options: {http: "http://%[4]s", task_queue: q}
dataSources:
  - {location: "range:1-100000", format: generator, selection: sequential}
scenarios:
  - name: shop
    workload: constant:20/s
    slots: 2
    steps:
      - {name: login, op: http, kind: post, url: "http://%[1]s/api/login", body: '{"user":"u{{0}}"}', timeout: 2s,
         captures: [{type: json_pointer, rule: /token, slot: 1}]}
      - {name: product, op: http, kind: get, url: "http://%[1]s/api/products/{{0}}", timeout: 2s}
      - {name: checkout, op: http, kind: post, url: "http://%[1]s/api/checkout", headers: {Authorization: "Bearer {{1}}"}, body: '{"cart_id":"c{{0}}"}', timeout: 2s, onError: continue}
      - end: true
  - name: rpc
    workload: constant:20/s
    slots: 1
    steps:
      - {name: echo, op: grpc, kind: unary, url: '{"target":"%[2]s","method":"/typhon.refserver.v0.Echo/Echo","body":"ping"}', timeout: 2s}
      - end: true
  - name: chat
    workload: constant:5/s
    slots: 1
    steps:
      - {name: connect, op: websocket, kind: ws_connect, url: "ws://%[1]s/ws/chat", timeout: 2s}
      - {name: say, op: websocket, kind: ws_send, body: hello}
      - {name: ack, op: websocket, kind: ws_receive, payload: {match: ack}, timeout: 2s}
      - {name: bye, op: websocket, kind: ws_close}
      - end: true
  - name: events
    workload: constant:10/s
    slots: 1
    steps:
      - {name: publish, op: pubsub, kind: publish, payload: {topic: orders}, body: 'o{{0}}', timeout: 2s}
      - {name: start, op: temporal, kind: start_workflow, payload: {workflow: W, id: "w{{0}}"}, timeout: 2s}
      - end: true
`, srv.HTTPAddr, srv.GRPCAddr, srv.PubSubAddr, srv.TemporalAddr)
	path := filepath.Join(dir, "plan.yaml")
	if err := os.WriteFile(path, []byte(plan), 0o644); err != nil {
		t.Fatal(err)
	}
	buildSidecars(t, dir)
	out := filepath.Join(dir, "evidence")
	// Exit 1: checkout fails 10% of the time on purpose. The mock server
	// shares this process, so on a busy machine (the race detector, every
	// package's tests at once) the generator's own timing gates, scheduler
	// lag and executor queue wait, can trip; latency is measured from the
	// intended send time either way.
	if code := cli.Execute([]string{"run", path, "--out", out, "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off"}); code != 0 && code != 1 {
		t.Fatalf("run exited %d", code)
	}
	f, err := os.Open(filepath.Join(out, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sum, err := mockserver.ReadClientSummary(f)
	if err != nil {
		t.Fatal(err)
	}
	maps := []mockserver.Mapping{
		{Endpoint: mockserver.EPLogin, Steps: []string{"shop.login"}},
		{Endpoint: mockserver.EPProduct, Steps: []string{"shop.product"}},
		{Endpoint: mockserver.EPCheckout, Steps: []string{"shop.checkout"}},
		{Endpoint: mockserver.EPGRPCEcho, Steps: []string{"rpc.echo"}},
		{Endpoint: mockserver.EPWSConnect, Steps: []string{"chat.connect"}},
		{Endpoint: mockserver.EPWSMessage, Steps: []string{"chat.ack"}},
		{Endpoint: mockserver.EPPubSubPublish, Steps: []string{"events.publish"}},
		{Endpoint: mockserver.EPTemporalStart, Steps: []string{"events.start"}},
	}
	// Shared CI machines are noisy, and this runs beside the other
	// packages' tests: the overhead bounds are looser than the demo's 5ms,
	// most for the tail, which a few stalled requests decide. Latency
	// counts from each request's intended send time, so a generator that
	// fell behind (the race detector, a starved CI runner) adds its own
	// reported lag to every figure: the bounds widen by the worst lag and
	// queue wait the run itself recorded, and by nothing else. The count
	// and error checks are exact, and the floor (UnderMS) is as tight as
	// ever.
	lag, wait := sum.Metrics["scheduler_lag_nano"], sum.Metrics["queue_wait_nano"]
	late := lag.MaxMS + wait.MaxMS
	t.Logf("generator lag p99 %.2fms max %.2fms, queue wait max %.2fms", lag.P99MS, lag.MaxMS, wait.MaxMS)
	tol := mockserver.Tolerance{OverheadMS: 15 + late, TailOverheadMS: 100 + late, UnderMS: 0.25}
	rows := mockserver.Compare(sum, srv.Stats().Snapshot(), maps, tol)
	for _, r := range rows {
		if !r.OK() {
			t.Errorf("%s: %v", r.Endpoint, r.Problems)
		}
		if r.ServerCount == 0 {
			t.Errorf("%s: no requests", r.Endpoint)
		}
	}
	if co := sum.Metrics["shop.checkout.latency_nano"]; co.Errors == 0 {
		t.Error("checkout reported no errors at a 10% error rate")
	}
	// The configured service time is a floor for what the client sees.
	if l := sum.Metrics["shop.login.latency_nano"]; l.P50MS < 20 {
		t.Errorf("login p50 %vms under the fixed 20ms service time", l.P50MS)
	}
}

// buildSidecars builds the Pub/Sub and Temporal sidecars into dir/bin and
// pins them in dir/adapters.lock, as a user would with typhon adapters add.
func buildSidecars(t *testing.T, dir string) {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	var lock extadapter.Lock
	for _, name := range []string{"pubsub", "temporal"} {
		bin := filepath.Join(dir, "bin", "typhon-"+name)
		cmd := exec.Command("go", "build", "-buildvcs=false", "-o", bin, "./extensions/"+name+"/cmd/typhon-"+name)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build typhon-%s: %v: %s", name, err, out)
		}
		digest, err := extadapter.FileDigest(bin)
		if err != nil {
			t.Fatal(err)
		}
		lock.Adapters = append(lock.Adapters, extadapter.LockEntry{Name: name, Digest: digest})
	}
	raw, err := json.Marshal(lock)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, extadapter.LockFile), raw, 0o644); err != nil {
		t.Fatal(err)
	}
}
