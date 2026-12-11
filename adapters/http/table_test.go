package httpadapter

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/engine/opmeta"
	"github.com/dipjyotimetia/pulseforge/engine/port"
)

func TestPrepareRejectsInvalidConfig(t *testing.T) {
	tests := []struct {
		key, value, wantErr string
	}{
		{"max_body", "-1", "max_body: invalid"},
		{"max_body", "lots", "max_body: invalid"},
		{"proxy", "not a url", "proxy: invalid url"},
		{"default_timeout", "soon", "default_timeout: invalid"},
		{"default_timeout", "-1s", "default_timeout: invalid"},
		{"max_conns_per_host", "-2", "max_conns_per_host: invalid"},
		{"max_idle_per_host", "x", "max_idle_per_host: invalid"},
	}
	for _, tt := range tests {
		t.Run(tt.key+"="+tt.value, func(t *testing.T) {
			err := New().Prepare(t.Context(), nil, map[string]string{tt.key: tt.value})
			if err == nil || err.Error() != tt.wantErr {
				t.Fatalf("Prepare = %v, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestPrepareAcceptsConfig(t *testing.T) {
	cfg := map[string]string{
		"max_body":           "1024",
		"proxy":              "http://proxy.example:3128",
		"default_timeout":    "5s",
		"max_conns_per_host": "8",
		"max_idle_per_host":  "4",
	}
	a := New()
	if err := a.Prepare(t.Context(), nil, cfg); err != nil {
		t.Fatal(err)
	}
	pol := a.policy()
	if pol.maxBody != 1024 || pol.timeout.String() != "5s" {
		t.Fatalf("policy %+v", pol)
	}
	// A second Prepare replaces the transports.
	if err := a.Prepare(t.Context(), nil, nil); err != nil {
		t.Fatal(err)
	}
}

func TestIntConfig(t *testing.T) {
	tests := []struct {
		raw     string
		want    int
		wantErr bool
	}{
		{"", 7, false},
		{"  ", 7, false},
		{"3", 3, false},
		{" 0 ", 0, false},
		{"-1", 0, true},
		{"1.5", 0, true},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%q", tt.raw), func(t *testing.T) {
			got, err := intConfig(map[string]string{"k": tt.raw}, "k", 7)
			if (err != nil) != tt.wantErr || got != tt.want {
				t.Fatalf("intConfig = %d, %v", got, err)
			}
		})
	}
}

func TestIPNetwork(t *testing.T) {
	v4, v6 := net.ParseIP("10.0.0.1"), net.ParseIP("2001:db8::1")
	tests := []struct {
		network string
		ip      net.IP
		want    string
		ok      bool
	}{
		{"tcp", v4, "tcp4", true},
		{"tcp", v6, "tcp6", true},
		{"tcp4", v4, "tcp4", true},
		{"tcp4", v6, "", false},
		{"tcp6", v6, "tcp6", true},
		{"tcp6", v4, "", false},
		{"other network dials by family", v4, "tcp4", true},
		{"other network dials by family", v6, "tcp6", true},
	}
	for _, tt := range tests {
		t.Run(tt.network+"/"+tt.ip.String(), func(t *testing.T) {
			got, ok := ipNetwork(tt.network, tt.ip)
			if got != tt.want || ok != tt.ok {
				t.Fatalf("ipNetwork = %q, %v; want %q, %v", got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestIsGeneratorFault(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"emfile", fmt.Errorf("dial: %w", syscall.EMFILE), true},
		{"enfile", syscall.ENFILE, true},
		{"eaddrnotavail", syscall.EADDRNOTAVAIL, true},
		{"text open files", errors.New("accept: too many open files"), true},
		{"text assign", errors.New("Cannot assign requested address"), true},
		{"refused", syscall.ECONNREFUSED, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isGeneratorFault(tt.err); got != tt.want {
				t.Fatalf("isGeneratorFault(%v) = %v", tt.err, got)
			}
		})
	}
}

func TestHeaderBytes(t *testing.T) {
	tests := []struct {
		h    http.Header
		want int64
	}{
		{nil, 2},
		{http.Header{"A": {"b"}}, 2 + 1 + 1 + 4},
		{http.Header{"Ab": {"c", "de"}}, 2 + (2 + 1 + 4) + (2 + 2 + 4)},
	}
	for _, tt := range tests {
		if got := headerBytes(tt.h); got != tt.want {
			t.Fatalf("headerBytes(%v) = %d, want %d", tt.h, got, tt.want)
		}
	}
}

func TestBytesReachOpmeta(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("hello"))
	}))
	t.Cleanup(srv.Close)
	a := New()
	if err := a.Prepare(t.Context(), nil, map[string]string{"allow_hosts": "127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	op := &opmeta.Op{}
	ctx := opmeta.With(t.Context(), op)
	out, err := a.Execute(ctx, "", &adapterv0.Operation{OpId: 1, Kind: "get", Payload: []byte(`{"url":"` + srv.URL + `"}`)})
	if err != nil || out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("Execute = %v, %v", out, err)
	}
	sent, recv := op.Bytes()
	if sent <= 0 || recv <= int64(len("hello")) {
		t.Fatalf("bytes sent=%d recv=%d", sent, recv)
	}
}

func TestDebugHook(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("z", DebugBodyLimit+10)))
	}))
	t.Cleanup(srv.Close)
	a := New()
	if err := a.Prepare(t.Context(), nil, map[string]string{"allow_hosts": "127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var got []Exchange
	a.SetDebug(1, func(ex Exchange) {
		mu.Lock()
		got = append(got, ex)
		mu.Unlock()
	})
	for range 2 {
		mustExec(t, a, "", "get", map[string]any{"url": srv.URL, "headers": map[string]string{"X-Test": "1"}})
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("hook saw %d exchanges, want 1", len(got))
	}
	ex := got[0]
	if ex.Method != http.MethodGet || ex.StatusCode != 200 || ex.RequestHeader.Get("X-Test") != "1" {
		t.Fatalf("exchange %+v", ex)
	}
	if len(ex.ResponseBody) != DebugBodyLimit || !ex.BodyTruncated {
		t.Fatalf("body %d bytes, truncated=%v", len(ex.ResponseBody), ex.BodyTruncated)
	}
	a.SetDebug(0, nil)
	if a.debugTake() != nil {
		t.Fatal("debug still on after SetDebug(0, nil)")
	}
	var nilHook *debugHook
	if nilHook.bodyLimit() != 0 {
		t.Fatal("nil hook has a body limit")
	}
	nilHook.report(nil, "", nil, nil, false, nil)
}

func TestReadFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.txt")
	if err := os.WriteFile(path, []byte("contents"), 0o600); err != nil {
		t.Fatal(err)
	}
	a := New()
	if err := a.Prepare(t.Context(), nil, map[string]string{"allow_hosts": "file", "lab": "true"}); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		url    string
		wantSt adapterv0.Status
		body   string
	}{
		{name: "reads", url: "file://" + path, wantSt: adapterv0.Status_OK, body: "contents"},
		{name: "missing", url: "file://" + path + ".missing", wantSt: adapterv0.Status_ERROR},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := mustExec(t, a, "", "get", map[string]any{"url": tt.url})
			if out.GetStatus() != tt.wantSt {
				t.Fatalf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
			}
			if tt.body != "" && decode(t, out).Body != tt.body {
				t.Fatalf("body %q", decode(t, out).Body)
			}
		})
	}
}

func TestSessionsAndClock(t *testing.T) {
	a := New()
	if err := a.OpenSession(t.Context(), "s", nil); err != nil {
		t.Fatal(err)
	}
	if err := a.CloseSession(t.Context(), "s"); err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	_, ok := a.sessions["s"]
	a.mu.Unlock()
	if ok {
		t.Fatal("session kept after CloseSession")
	}
	a.SetClock(port.NewVirtual(42))
	if got := a.now(); got != 42 {
		t.Fatalf("now = %d, want the virtual clock's 42", got)
	}
	a.SetClock(nil)
	if a.now() <= 42 {
		t.Fatal("nil clock did not fall back to wall time")
	}
	if err := a.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}
