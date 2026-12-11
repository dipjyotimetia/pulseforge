package mockserver

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/coder/websocket"
	refserverv0 "github.com/dipjyotimetia/pulseforge/refserver/gen/v0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestLatencyQuantiles(t *testing.T) {
	l := Latency{Kind: "lognormal", Median: Duration(10 * time.Millisecond), P99: Duration(40 * time.Millisecond)}
	if got := l.Quantile(0.5); absDur(got-10*time.Millisecond) > time.Microsecond {
		t.Errorf("median %v", got)
	}
	if got := l.Quantile(0.99); absDur(got-40*time.Millisecond) > 10*time.Microsecond {
		t.Errorf("p99 %v", got)
	}
	// Sampling with the configured shape reproduces those quantiles.
	b := newBehaviour(Config{Seed: 7, Endpoints: map[string]Endpoint{"x": {Latency: l}}})
	const n = 200_000
	draws := make([]float64, n)
	for i := range draws {
		d, _ := b.draw("x")
		draws[i] = float64(d)
	}
	for _, q := range []float64{0.5, 0.95, 0.99} {
		got := quantile(draws, q)
		want := float64(l.Quantile(q))
		if math.Abs(got-want)/want > 0.03 {
			t.Errorf("q%g sampled %v, distribution %v", q, time.Duration(got), time.Duration(want))
		}
	}
	u := Latency{Kind: "uniform", Min: Duration(2 * time.Millisecond), Max: Duration(6 * time.Millisecond)}
	if got := u.Quantile(0.5); got != 4*time.Millisecond {
		t.Errorf("uniform median %v", got)
	}
}

func absDur(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

func quantile(v []float64, q float64) float64 {
	s := slices.Clone(v)
	slices.Sort(s)
	return s[int(q*float64(len(s)))-1]
}

func TestErrorRate(t *testing.T) {
	b := newBehaviour(Config{Seed: 3, Endpoints: map[string]Endpoint{"x": {ErrorRate: 0.1}}})
	fails := 0
	for i := 0; i < 100_000; i++ {
		if _, f := b.draw("x"); f {
			fails++
		}
	}
	if fails < 9_500 || fails > 10_500 {
		t.Fatalf("%d failures in 100000 at 10%%", fails)
	}
}

func TestConfigValidateAndLoad(t *testing.T) {
	bad := []Config{
		{Endpoints: map[string]Endpoint{"http.nope": {}}},
		{Endpoints: map[string]Endpoint{EPLogin: {Latency: Latency{Kind: "lognormal", Median: Duration(time.Second), P99: Duration(time.Millisecond)}}}},
		{Endpoints: map[string]Endpoint{EPLogin: {ErrorRate: 2}}},
		{Endpoints: map[string]Endpoint{EPLogin: {ErrorStatus: 200}}},
		{Endpoints: map[string]Endpoint{EPLogin: {Latency: Latency{Kind: "gamma"}}}},
	}
	for i, c := range bad {
		if c.Validate() == nil {
			t.Errorf("config %d accepted", i)
		}
	}
	path := filepath.Join(t.TempDir(), "m.yaml")
	src := "seed: 9\nendpoints:\n  http.login: {latency: {kind: fixed, fixed: 3ms}, errorRate: 0.5, errorStatus: 500}\n"
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Seed != 9 || c.Endpoints[EPLogin].Latency.Fixed != Duration(3*time.Millisecond) || c.Endpoints[EPLogin].ErrorStatus != 500 {
		t.Fatalf("loaded %+v", c.Endpoints[EPLogin])
	}
	if c.Endpoints[EPCheckout].ErrorRate != 0.01 || c.Listen.HTTP != ":8080" {
		t.Fatal("defaults not kept under the file")
	}
	if err := os.WriteFile(path, []byte("endpoints:\n  http.login: {latency: {kind: fixed, fixd: 3ms}}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(path); err == nil {
		t.Fatal("a misspelled field was accepted")
	}
}

// fast is a config with fixed, small latencies on loopback ports.
func fast(t *testing.T) *Server {
	t.Helper()
	eps := map[string]Endpoint{}
	for _, n := range EndpointNames {
		eps[n] = Endpoint{Latency: Latency{Kind: "fixed", Fixed: Duration(time.Millisecond)}}
	}
	s, err := New(Config{Seed: 1, Listen: Listen{HTTP: "127.0.0.1:0", GRPC: "127.0.0.1:0", PubSub: "127.0.0.1:0", Temporal: "127.0.0.1:0"},
		Endpoints: eps, Subscriptions: map[string]string{"orders-sub": "orders"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func post(t *testing.T, url, auth, body string) (int, map[string]any) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var out map[string]any
	raw, _ := io.ReadAll(res.Body)
	_ = json.Unmarshal(raw, &out)
	return res.StatusCode, out
}

func TestShopFlowAndStats(t *testing.T) {
	s := fast(t)
	base := "http://" + s.HTTPAddr
	code, out := post(t, base+"/api/login", "", `{"user":"ada"}`)
	tok, _ := out["token"].(string)
	if code != 200 || !strings.HasPrefix(tok, "tok_ada_") {
		t.Fatalf("login %d %v", code, out)
	}
	res, err := http.Get(base + "/api/products/42")
	if err != nil {
		t.Fatal(err)
	}
	var p product
	_ = json.NewDecoder(res.Body).Decode(&p)
	res.Body.Close()
	if p.ID != 42 || p.SKU != "SKU-00042" {
		t.Fatalf("product %+v", p)
	}
	if code, _ := post(t, base+"/api/cart", "", `{"sku":"SKU-00042"}`); code != 401 {
		t.Fatalf("cart without a token: %d", code)
	}
	code, out = post(t, base+"/api/cart", "Bearer "+tok, `{"sku":"SKU-00042","qty":2}`)
	cart, _ := out["cart_id"].(string)
	if code != 201 || cart == "" {
		t.Fatalf("cart %d %v", code, out)
	}
	code, out = post(t, base+"/api/checkout", "Bearer "+tok, `{"cart_id":"`+cart+`"}`)
	if code != 200 || out["status"] != "confirmed" {
		t.Fatalf("checkout %d %v", code, out)
	}
	snap := s.Stats().Snapshot()
	for ep, wantErrs := range map[string]int64{EPLogin: 0, EPProduct: 0, EPCart: 1, EPCheckout: 0} {
		e := snap.Endpoints[ep]
		if ep == EPCart && e.Count != 2 || ep != EPCart && e.Count != 1 || e.Errors != wantErrs {
			t.Errorf("%s: %+v", ep, e)
		}
		if e.P50MS < 1 || e.P50MS > 50 {
			t.Errorf("%s: service time %vms for a fixed 1ms", ep, e.P50MS)
		}
	}
	var prom bytes.Buffer
	s.Stats().WritePrometheus(&prom)
	for _, want := range []string{
		`pulseforge_mock_requests_total{endpoint="http.cart",protocol="http",outcome="error"} 1`,
		`pulseforge_mock_service_seconds_count{endpoint="http.login",protocol="http"} 1`,
		`pulseforge_mock_service_seconds_bucket{endpoint="http.login",protocol="http",le="+Inf"} 1`,
	} {
		if !strings.Contains(prom.String(), want) {
			t.Errorf("/metrics lacks %s", want)
		}
	}
	if code, _ := post(t, base+"/mock/reset", "", ""); code != 200 || len(s.Stats().Snapshot().Endpoints) != 0 {
		t.Fatal("reset kept the stats")
	}
}

func TestScriptedErrors(t *testing.T) {
	s, err := New(Config{Seed: 1, Listen: Listen{HTTP: "127.0.0.1:0"}, Endpoints: map[string]Endpoint{
		EPLogin: {ErrorRate: 1, ErrorStatus: 502},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	code, _ := post(t, "http://"+s.HTTPAddr+"/api/login", "", `{"user":"x"}`)
	if code != 502 || s.Stats().Snapshot().Endpoints[EPLogin].Errors != 1 {
		t.Fatalf("status %d, stats %+v", code, s.Stats().Snapshot())
	}
}

func TestWebSocketChat(t *testing.T) {
	s := fast(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws://"+s.HTTPAddr+"/ws/chat", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	for _, tc := range []struct{ send, want string }{{`{"type":"join"}`, `"joined"`}, {"hello", `"ack"`}} {
		if err := c.Write(ctx, websocket.MessageText, []byte(tc.send)); err != nil {
			t.Fatal(err)
		}
		_, msg, err := c.Read(ctx)
		if err != nil || !strings.Contains(string(msg), tc.want) {
			t.Fatalf("sent %s, got %s (%v)", tc.send, msg, err)
		}
	}
	_ = c.Close(websocket.StatusNormalClosure, "")
	if n := s.Stats().Snapshot().Endpoints[EPWSMessage].Count; n != 2 {
		t.Fatalf("ws.message count %d", n)
	}
}

func TestGRPC(t *testing.T) {
	s := fast(t)
	conn, err := grpc.NewClient(s.GRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := refserverv0.NewEchoClient(conn).Echo(ctx, &refserverv0.EchoRequest{Body: []byte("ping")})
	if err != nil || string(resp.GetBody()) != "ping" {
		t.Fatalf("echo %v %v", resp, err)
	}
	if s.Stats().Snapshot().Endpoints[EPGRPCEcho].Count != 1 {
		t.Fatal("echo not recorded")
	}
}

func TestGRPCScriptedError(t *testing.T) {
	s, err := New(Config{Seed: 1, Listen: Listen{GRPC: "127.0.0.1:0"}, Endpoints: map[string]Endpoint{EPGRPCEcho: {ErrorRate: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	conn, _ := grpc.NewClient(s.GRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer conn.Close()
	_, err = refserverv0.NewEchoClient(conn).Echo(context.Background(), &refserverv0.EchoRequest{})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("err %v", err)
	}
}

func TestPubSubPublishPullAck(t *testing.T) {
	s := fast(t)
	base := "http://" + s.PubSubAddr + "/v1/projects/p"
	data := base64.StdEncoding.EncodeToString([]byte(`{"id":1}`))
	code, out := post(t, base+"/topics/orders:publish", "", `{"messages":[{"data":"`+data+`"}]}`)
	if code != 200 || len(out["messageIds"].([]any)) != 1 {
		t.Fatalf("publish %d %v", code, out)
	}
	code, out = post(t, base+"/subscriptions/orders-sub:pull", "", `{"maxMessages":1}`)
	recv, _ := out["receivedMessages"].([]any)
	if code != 200 || len(recv) != 1 {
		t.Fatalf("pull %d %v", code, out)
	}
	m := recv[0].(map[string]any)
	if m["message"].(map[string]any)["data"] != data {
		t.Fatalf("pulled %v", m)
	}
	if code, _ := post(t, base+"/subscriptions/orders-sub:acknowledge", "", `{"ackIds":["`+m["ackId"].(string)+`"]}`); code != 200 {
		t.Fatalf("ack %d", code)
	}
	// Nothing left: the pull waits pullWait, then answers with none.
	start := time.Now()
	_, out = post(t, base+"/subscriptions/orders-sub:pull", "", `{}`)
	if r, _ := out["receivedMessages"].([]any); len(r) != 0 || time.Since(start) < pullWait/2 {
		t.Fatalf("empty pull %v after %v", out, time.Since(start))
	}
	if code, _ := post(t, base+"/subscriptions/missing:pull", "", `{}`); code != 404 {
		t.Fatalf("unknown subscription %d", code)
	}
}

func TestTemporalStartSignalQuery(t *testing.T) {
	s := fast(t)
	base := "http://" + s.TemporalAddr + "/api/v1/namespaces/default/workflows/wf-1"
	start := `{"workflowType":{"name":"Order"},"taskQueue":{"name":"q"}}`
	if code, out := post(t, base, "", start); code != 200 || out["runId"] == "" {
		t.Fatalf("start %d %v", code, out)
	}
	if code, _ := post(t, base, "", start); code != 409 {
		t.Fatalf("second start of a running workflow: %d", code)
	}
	if code, _ := post(t, base+"/signal/packed", "", `{}`); code != 200 {
		t.Fatalf("signal %d", code)
	}
	code, out := post(t, base+"/query/status", "", `{}`)
	payloads := out["queryResult"].(map[string]any)["payloads"].([]any)
	raw, _ := base64.StdEncoding.DecodeString(payloads[0].(map[string]any)["data"].(string))
	if code != 200 || !strings.Contains(string(raw), `"signals":1`) || !strings.Contains(string(raw), "RUNNING") {
		t.Fatalf("query %d %s", code, raw)
	}
	if code, _ := post(t, base+"/signal/complete", "", `{}`); code != 200 {
		t.Fatal("complete")
	}
	if code, _ := post(t, base, "", start); code != 200 {
		t.Fatalf("restart after complete: %d", code)
	}
	if code, _ := post(t, "http://"+s.TemporalAddr+"/api/v1/namespaces/default/workflows/nope/signal/x", "", `{}`); code != 404 {
		t.Fatalf("signal unknown workflow %d", code)
	}
}

func TestCompare(t *testing.T) {
	snap := Snapshot{Endpoints: map[string]EndpointSnapshot{
		EPLogin:    {Count: 100, Errors: 1, P50MS: 10, P95MS: 20, P99MS: 30, MeanMS: 12},
		EPGRPCTalk: {Count: 300},
	}}
	sum := ClientSummary{Metrics: map[string]clientMetric{
		"s.login.latency_nano": {Count: 100, Errors: 1, P50MS: 10.5, P95MS: 20.6, P99MS: 31, MeanMS: 12.4},
		"s.talk.latency_nano":  {Count: 100, P50MS: 9},
	}}
	f := false
	maps := []Mapping{{Endpoint: EPLogin, Steps: []string{"s.login"}}, {Endpoint: EPGRPCTalk, Steps: []string{"s.talk"}, PerOp: 3, Latency: &f}}
	rows := Compare(sum, snap, maps, DefaultTolerance)
	for _, r := range rows {
		if !r.OK() {
			t.Errorf("%s: %v", r.Endpoint, r.Problems)
		}
	}
	// A client figure under the server's, a count off by one, and an
	// overhead beyond the tolerance are each reported.
	sum.Metrics["s.login.latency_nano"] = clientMetric{Count: 99, Errors: 1, P50MS: 9, P95MS: 40, P99MS: 31, MeanMS: 12.4}
	rows = Compare(sum, snap, maps[:1], DefaultTolerance)
	if got := len(rows[0].Problems); got != 3 {
		t.Fatalf("problems %v", rows[0].Problems)
	}
	var buf bytes.Buffer
	if n := WriteRows(&buf, rows); n != 3 || !strings.Contains(buf.String(), "MISMATCH") {
		t.Fatalf("WriteRows %d\n%s", n, buf.String())
	}
}

// Two steps that call one endpoint: their percentiles cannot be averaged
// (here the weighted p99 would be 60ms against a true 100ms), so the
// comparison uses the merged histograms, or only the mean without them.
func TestCompareMergesStepHistograms(t *testing.T) {
	fast, slow := hdr.New(1, 60e9, 3), hdr.New(1, 60e9, 3)
	all := hdr.New(1, 60e9, 3)
	for i := range 100 {
		v := int64(10e6 + i*1000) // ~10ms
		_ = fast.RecordValue(v)
		_ = all.RecordValue(v)
		w := int64(100e6 + i*1000) // ~100ms
		_ = slow.RecordValue(w)
		_ = all.RecordValue(w)
	}
	ms := func(ns int64) float64 { return float64(ns) / 1e6 }
	snap := Snapshot{Endpoints: map[string]EndpointSnapshot{EPTemporalSignal: {
		Count: 200, P50MS: ms(all.ValueAtQuantile(50)), P95MS: ms(all.ValueAtQuantile(95)),
		P99MS: ms(all.ValueAtQuantile(99)), MeanMS: all.Mean() / 1e6,
	}}}
	sum := ClientSummary{Metrics: map[string]clientMetric{
		"f.pack.latency_nano": {Count: 100, P50MS: ms(fast.ValueAtQuantile(50)), P95MS: ms(fast.ValueAtQuantile(95)), P99MS: ms(fast.ValueAtQuantile(99)), MeanMS: fast.Mean() / 1e6},
		"f.done.latency_nano": {Count: 100, P50MS: ms(slow.ValueAtQuantile(50)), P95MS: ms(slow.ValueAtQuantile(95)), P99MS: ms(slow.ValueAtQuantile(99)), MeanMS: slow.Mean() / 1e6},
	}}
	maps := []Mapping{{Endpoint: EPTemporalSignal, Steps: []string{"f.pack", "f.done"}}}

	rows := Compare(sum, snap, maps, DefaultTolerance)
	if !rows[0].OK() || !rows[0].MeanOnly {
		t.Fatalf("without histograms: mean only, and it matches: %+v", rows[0])
	}
	sum.Histograms = map[string]*hdr.Histogram{"f.pack.latency_nano": fast, "f.done.latency_nano": slow}
	rows = Compare(sum, snap, maps, DefaultTolerance)
	if !rows[0].OK() || rows[0].MeanOnly {
		t.Fatalf("merged histograms: %+v", rows[0])
	}
	if p99 := rows[0].Client[2]; p99 < 99 {
		t.Fatalf("merged p99 %.2fms, want ~100", p99)
	}
}
