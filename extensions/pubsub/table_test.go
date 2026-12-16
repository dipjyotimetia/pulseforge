package pubsub

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
)

// stubBackend returns fixed results from Publish and Pull.
type stubBackend struct {
	pubErr  error
	body    string
	ok      bool
	pullErr error
}

func (s stubBackend) Publish(context.Context, string, string) error { return s.pubErr }

func (s stubBackend) Pull(context.Context, string, string) (string, bool, error) {
	return s.body, s.ok, s.pullErr
}

func TestExecuteOutcomes(t *testing.T) {
	valid := []byte(`{"topic":"t","body":"b"}`)
	tests := []struct {
		name      string
		backend   Backend
		op        *adapterv0.Operation
		shut      bool
		wantSt    adapterv0.Status
		wantClass string
		wantMsg   string
	}{
		{name: "nil op", op: nil, wantSt: adapterv0.Status_REJECTED, wantClass: "rejected", wantMsg: "unknown kind "},
		{name: "unknown kind", op: &adapterv0.Operation{Kind: "ack", Payload: valid}, wantSt: adapterv0.Status_REJECTED, wantClass: "rejected", wantMsg: "unknown kind ack"},
		{name: "empty payload", op: &adapterv0.Operation{Kind: "publish"}, wantSt: adapterv0.Status_REJECTED, wantClass: "rejected", wantMsg: "invalid payload"},
		{name: "bad json", op: &adapterv0.Operation{Kind: "publish", Payload: []byte(`{`)}, wantSt: adapterv0.Status_REJECTED, wantClass: "rejected", wantMsg: "invalid payload"},
		{name: "blank topic", op: &adapterv0.Operation{Kind: "pull", Payload: []byte(`{"topic":"  "}`)}, wantSt: adapterv0.Status_REJECTED, wantClass: "rejected", wantMsg: "topic is required"},
		{name: "shut down", shut: true, op: &adapterv0.Operation{Kind: "publish", Payload: valid}, wantSt: adapterv0.Status_ERROR, wantClass: "error", wantMsg: "adapter shut down"},
		{name: "publish error", backend: stubBackend{pubErr: errors.New("down")}, op: &adapterv0.Operation{Kind: "publish", Payload: valid}, wantSt: adapterv0.Status_ERROR, wantClass: "error", wantMsg: "down"},
		{name: "publish timeout", backend: stubBackend{pubErr: fmt.Errorf("post: %w", context.DeadlineExceeded)}, op: &adapterv0.Operation{Kind: "publish", Payload: valid}, wantSt: adapterv0.Status_TIMEOUT, wantClass: "timeout"},
		{name: "pull cancelled", backend: stubBackend{pullErr: context.Canceled}, op: &adapterv0.Operation{Kind: "pull", Payload: valid}, wantSt: adapterv0.Status_CANCELLED, wantClass: "cancelled", wantMsg: "context canceled"},
		{name: "pull empty", backend: stubBackend{}, op: &adapterv0.Operation{Kind: "pull", Payload: valid}, wantSt: adapterv0.Status_ERROR, wantClass: "empty", wantMsg: "no message available"},
		{name: "pull ok", backend: stubBackend{body: "m", ok: true}, op: &adapterv0.Operation{Kind: "pull", Payload: valid}, wantSt: adapterv0.Status_OK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := New()
			if tt.backend != nil {
				a.SetBackend(tt.backend)
			}
			if tt.shut {
				if err := a.Shutdown(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			out, err := a.Execute(t.Context(), "s", tt.op)
			if err != nil {
				t.Fatal(err)
			}
			if out.GetStatus() != tt.wantSt || out.GetErrorClass() != tt.wantClass {
				t.Fatalf("got %s/%q (%s), want %s/%q", out.GetStatus(), out.GetErrorClass(), out.GetErrorMessage(), tt.wantSt, tt.wantClass)
			}
			if tt.wantMsg != "" && out.GetErrorMessage() != tt.wantMsg {
				t.Fatalf("message %q, want %q", out.GetErrorMessage(), tt.wantMsg)
			}
			if out.GetCompletedMonoNano() < out.GetDispatchedMonoNano() || len(out.GetCapturesJson()) == 0 {
				t.Fatalf("bad bracket or captures: %v", out)
			}
		})
	}
}

func TestExecuteDoneContext(t *testing.T) {
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, cancel2 := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel2()
	for _, tt := range []struct {
		name string
		ctx  context.Context
		want adapterv0.Status
	}{
		{"cancelled", cancelled, adapterv0.Status_CANCELLED},
		{"expired", expired, adapterv0.Status_TIMEOUT},
	} {
		t.Run(tt.name, func(t *testing.T) {
			out, err := New().Execute(tt.ctx, "s", op("publish", map[string]string{"topic": "t"}))
			if err != nil || out.GetStatus() != tt.want {
				t.Fatalf("got %v, %v; want %s", out, err, tt.want)
			}
		})
	}
}

func TestSessionsAndSetters(t *testing.T) {
	a := &Adapter{}
	ctx := t.Context()
	if err := a.OpenSession(ctx, "k", nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := a.sessions["k"]; !ok {
		t.Fatal("session not recorded")
	}
	if err := a.CloseSession(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if err := a.CloseSession(ctx, "unknown"); err != nil {
		t.Fatalf("closing an unknown session: %v", err)
	}
	if err := a.Prepare(ctx, nil, nil); err != nil || a.current() == nil {
		t.Fatalf("Prepare left no broker: %v", err)
	}
	a.SetBroker(nil)
	if _, ok := a.current().(*Broker); !ok {
		t.Fatal("SetBroker(nil) did not install a broker")
	}
	a.SetBackend(nil)
	if _, ok := a.current().(*Broker); !ok {
		t.Fatal("SetBackend(nil) did not install a broker")
	}
}

func TestMustJSON(t *testing.T) {
	for _, tt := range []struct {
		in   any
		want string
	}{
		{captured{Body: "x"}, `{"body":"x"}`},
		{[]int{1}, `{}`},
		{func() {}, `{}`},
	} {
		if got := string(mustJSON(tt.in)); got != tt.want {
			t.Fatalf("mustJSON(%T) = %s, want %s", tt.in, got, tt.want)
		}
	}
}

func TestFromConfigCredentials(t *testing.T) {
	b, err := FromConfig(map[string]string{"project": "p1"}, map[string]string{"token": "static"})
	if err != nil || b.Endpoint != "https://pubsub.googleapis.com" {
		t.Fatalf("token: %+v %v", b, err)
	}
	if tok, err := b.Token(t.Context()); err != nil || tok != "static" {
		t.Fatalf("Token = %q, %v", tok, err)
	}
	b, err = FromConfig(map[string]string{"project": "p1"}, nil)
	if err != nil || b.Token == nil {
		t.Fatalf("metadata: %+v %v", b, err)
	}
	if (&GCPBackend{Endpoint: "://bad"}).Host() != "" {
		t.Fatal("unparseable endpoint has a host")
	}
}

func TestMetadataToken(t *testing.T) {
	var calls atomic.Int32
	var status atomic.Int32
	status.Store(http.StatusOK)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Metadata-Flavor") != "Google" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(int(status.Load()))
		_, _ = io.WriteString(w, fmt.Sprintf(`{"access_token":"tok%d","expires_in":3600}`, calls.Load()))
	}))
	t.Cleanup(srv.Close)

	now := time.Unix(1_000_000, 0)
	tokenAt := metadataTokenFrom(srv.Client(), srv.URL, func() time.Time { return now })
	ctx := t.Context()
	if tok, err := tokenAt(ctx); err != nil || tok != "tok1" {
		t.Fatalf("first = %q, %v", tok, err)
	}
	if tok, _ := tokenAt(ctx); tok != "tok1" || calls.Load() != 1 {
		t.Fatalf("cached token not reused: %q after %d calls", tok, calls.Load())
	}
	now = now.Add(time.Hour - 30*time.Second)
	if tok, err := tokenAt(ctx); err != nil || tok != "tok2" {
		t.Fatalf("near expiry = %q, %v", tok, err)
	}

	status.Store(http.StatusInternalServerError)
	failing := metadataTokenFrom(srv.Client(), srv.URL, time.Now)
	if _, err := failing(ctx); err == nil || err.Error() != "metadata server: HTTP 500" {
		t.Fatalf("HTTP error = %v", err)
	}
	unreachable := metadataTokenFrom(srv.Client(), "http://127.0.0.1:1/token", time.Now)
	if _, err := unreachable(ctx); err == nil {
		t.Fatal("unreachable metadata server gave a token")
	}
}

func TestCallCredentialError(t *testing.T) {
	b := &GCPBackend{Project: "p", Endpoint: "http://127.0.0.1:1", Token: func(context.Context) (string, error) {
		return "", errors.New("no creds")
	}}
	err := b.Publish(t.Context(), "t", "x")
	if err == nil || err.Error() != "pubsub: credentials: no creds" {
		t.Fatalf("err = %v", err)
	}
	if _, _, err := b.Pull(t.Context(), "t", ""); err == nil {
		t.Fatal("pull without a subscription succeeded")
	}
}
