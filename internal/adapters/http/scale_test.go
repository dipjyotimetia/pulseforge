package httpadapter

import (
	"context"
	"errors"
	"fmt"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
)

// connCounter is a server that counts the connections it accepted and
// remembers their source addresses.
func connCounter(t *testing.T) (*httptest.Server, *atomic.Int64, *sync.Map) {
	t.Helper()
	var conns atomic.Int64
	var remotes sync.Map
	srv := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		host, _, _ := net.SplitHostPort(r.RemoteAddr)
		remotes.Store(host, true)
	}))
	srv.Config.ConnState = func(_ net.Conn, s nethttp.ConnState) {
		if s == nethttp.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv, &conns, &remotes
}

// Sessions are spread over transport shards by their key: one shard is
// one connection pool, so sequential sessions of four shards open at most
// four connections, and one session always reuses its own.
func TestTransportShardsBySession(t *testing.T) {
	srv, conns, _ := connCounter(t)
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1", "transport_shards": "4"}); err != nil {
		t.Fatal(err)
	}
	if n := len(a.transport().shards); n != 4 {
		t.Fatalf("%d shards, want 4", n)
	}
	for i := range 40 {
		if out := mustExec(t, a, fmt.Sprintf("s-%d", i), "get", map[string]any{"url": srv.URL}); out.GetStatus() != adapterv0.Status_OK {
			t.Fatalf("status %s", out.GetStatus())
		}
	}
	if n := conns.Load(); n < 2 || n > 4 {
		t.Fatalf("%d connections for 40 sequential sessions over 4 shards, want 2..4", n)
	}
	// An explicit connection cap keeps a single transport, so the cap is
	// the adapter's.
	b := New()
	if err := b.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1", "max_conns_per_host": "10"}); err != nil {
		t.Fatal(err)
	}
	if n := len(b.transport().shards); n != 1 {
		t.Fatalf("%d shards with max_conns_per_host, want 1", n)
	}
}

// Without transportShards, a low-concurrency run uses one pool whatever
// the core count: 40 sequential journeys reuse one connection (H3). The
// pool spreads over more shards only as requests in flight grow.
func TestDefaultShardsFollowConcurrency(t *testing.T) {
	srv, conns, _ := connCounter(t)
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	tr := a.transport()
	tr.shards = append(tr.shards, tr.mk(""), tr.mk(""), tr.mk("")) // as if on a many-core box
	for i := range 40 {
		if out := mustExec(t, a, fmt.Sprintf("s-%d", i), "get", map[string]any{"url": srv.URL}); out.GetStatus() != adapterv0.Status_OK {
			t.Fatalf("status %s", out.GetStatus())
		}
	}
	if n := conns.Load(); n != 1 {
		t.Fatalf("%d connections for 40 sequential journeys, want 1", n)
	}
	if n := tr.active.Load(); n != 1 {
		t.Fatalf("active shards %d at concurrency 1, want 1", n)
	}
	tr.grow(3*shardLoad + 1)
	if n := tr.active.Load(); n != 4 {
		t.Fatalf("active shards %d at %d in flight, want 4", n, 3*shardLoad+1)
	}
	tr.grow(1)
	if n := tr.active.Load(); n != 4 {
		t.Fatalf("active shards shrank to %d", n)
	}
	tr.grow(1 << 20)
	if n := int(tr.active.Load()); n != len(tr.shards) {
		t.Fatalf("active shards %d, want capped at %d", n, len(tr.shards))
	}
}

// connectionMode perUser: every connection group has connections of its
// own, closed when its session ends.
func TestConnectionModePerUser(t *testing.T) {
	srv, conns, _ := connCounter(t)
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1", "connection_mode": "per_user"}); err != nil {
		t.Fatal(err)
	}
	for u := range 3 {
		ctx := opmeta.WithConnGroup(context.Background(), fmt.Sprintf("u-%d", u))
		for range 3 {
			out, err := a.Execute(ctx, fmt.Sprintf("journey-%d", u), &adapterv0.Operation{OpId: 1, Kind: "get", Payload: []byte(`{"url":"` + srv.URL + `"}`)})
			if err != nil || out.GetStatus() != adapterv0.Status_OK {
				t.Fatalf("out %v err %v", out, err)
			}
		}
	}
	if n := conns.Load(); n != 3 {
		t.Fatalf("%d connections for 3 users of 3 requests each, want one per user", n)
	}
	// A journey without a group is its own user and loses its
	// connections when it ends.
	mustExec(t, a, "solo", "get", map[string]any{"url": srv.URL})
	if _, ok := a.transport().users.Load("solo"); !ok {
		t.Fatal("no transports for the journey")
	}
	_ = a.CloseSession(context.Background(), "solo")
	if _, ok := a.transport().users.Load("solo"); ok {
		t.Fatal("the journey's transports outlived it")
	}
	if err := New().Prepare(context.Background(), nil, map[string]string{"connection_mode": "bogus"}); err == nil {
		t.Fatal("an unknown connection_mode was accepted")
	}
}

// localAddrs spreads connections over the listed source addresses.
func TestLocalAddrsRotate(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.2:0")
	if err != nil {
		t.Skipf("127.0.0.2 not usable here: %v", err)
	}
	_ = probe.Close()
	srv, _, remotes := connCounter(t)
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1", "local_addrs": "127.0.0.2, 127.0.0.3", "max_idle_per_host": "0"}); err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		mustExec(t, a, fmt.Sprintf("s-%d", i), "get", map[string]any{"url": srv.URL, "headers": map[string]string{"Connection": "close"}})
	}
	for _, ip := range []string{"127.0.0.2", "127.0.0.3"} {
		if _, ok := remotes.Load(ip); !ok {
			var seen []string
			remotes.Range(func(k, _ any) bool { seen = append(seen, k.(string)); return true })
			t.Fatalf("no connection from %s; sources %v", ip, seen)
		}
	}
	if err := New().Prepare(context.Background(), nil, map[string]string{"local_addrs": "not-an-ip"}); err == nil || !strings.Contains(err.Error(), "local_addrs") {
		t.Fatalf("err %v, want a local_addrs error", err)
	}
}

// A cookie-less plan never builds a cookie jar; the first Set-Cookie does.
func TestCookieJarMadeOnFirstCookie(t *testing.T) {
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		if r.URL.Path == "/set" {
			nethttp.SetCookie(w, &nethttp.Cookie{Name: "sid", Value: "1"})
		}
		if c, err := r.Cookie("sid"); err == nil {
			w.Header().Set("X-Sid", c.Value)
		}
	}))
	defer srv.Close()
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	mustExec(t, a, "s", "get", map[string]any{"url": srv.URL + "/plain"})
	if _, ok := a.sessions.Load("s"); ok {
		t.Fatal("a jar was made with no cookie set")
	}
	mustExec(t, a, "s", "get", map[string]any{"url": srv.URL + "/set"})
	if _, ok := a.sessions.Load("s"); !ok {
		t.Fatal("no jar after Set-Cookie")
	}
	out := mustExec(t, a, "s", "get", map[string]any{"url": srv.URL + "/check"})
	if got := decode(t, out).Headers["X-Sid"]; got != "1" {
		t.Fatalf("cookie not sent back: X-Sid %q", got)
	}
}

// When a name's answer expires under load, requests keep the old answer
// while one lookup refreshes it, and a name never seen is looked up once
// for all its concurrent callers.
func TestDNSSingleLookupAndStaleWhileRevalidate(t *testing.T) {
	a := New()
	var lookups atomic.Int64
	gate := make(chan struct{})
	a.dns.resolve = func(ctx context.Context, host string) ([]net.IPAddr, error) {
		lookups.Add(1)
		<-gate
		return []net.IPAddr{{IP: net.ParseIP("10.0.0.1")}}, nil
	}
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			if ips, err := a.lookup(context.Background(), "svc.test"); err != nil || len(ips) != 1 {
				t.Errorf("ips %v err %v", ips, err)
			}
		})
	}
	time.Sleep(20 * time.Millisecond)
	close(gate)
	wg.Wait()
	if n := lookups.Load(); n != 1 {
		t.Fatalf("%d lookups for 50 concurrent callers, want 1", n)
	}
	// Expire the answer: callers get it at once while one refresh runs.
	e := a.dns.load("svc.test")
	e.exp = time.Now().Add(-time.Second).UnixNano()
	refresh := make(chan struct{})
	a.dns.resolve = func(ctx context.Context, host string) ([]net.IPAddr, error) {
		lookups.Add(1)
		<-refresh
		return []net.IPAddr{{IP: net.ParseIP("10.0.0.2")}}, nil
	}
	for range 50 {
		wg.Go(func() {
			ips, err := a.lookup(context.Background(), "svc.test")
			if err != nil || !ips[0].Equal(net.ParseIP("10.0.0.1")) {
				t.Errorf("stale answer: ips %v err %v", ips, err)
			}
		})
	}
	wg.Wait()
	close(refresh)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ips, _ := a.lookup(context.Background(), "svc.test"); ips[0].Equal(net.ParseIP("10.0.0.2")) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if n := lookups.Load(); n != 2 {
		t.Fatalf("%d lookups after the refresh, want 2", n)
	}
	// A failed lookup is the caller's error.
	a.dns.resolve = func(context.Context, string) ([]net.IPAddr, error) { return nil, errors.New("nxdomain") }
	if _, err := a.lookup(context.Background(), "missing.test"); err == nil {
		t.Fatal("a failed lookup returned no error")
	}
}
