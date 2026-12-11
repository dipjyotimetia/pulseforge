package pubsub

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

// fakePubSub implements the REST calls the backend makes, with one queue per
// subscription fed by its topic.
func fakePubSub(t *testing.T) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	queue := map[string][]string{}
	acked := map[string]bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer tok" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":{"message":"no auth"}}`)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/v1/projects/p1/topics/orders:publish":
			var in struct {
				Messages []struct{ Data string } `json:"messages"`
			}
			_ = json.Unmarshal(raw, &in)
			queue["orders-sub"] = append(queue["orders-sub"], in.Messages[0].Data)
			_, _ = io.WriteString(w, `{"messageIds":["1"]}`)
		case "/v1/projects/p1/subscriptions/orders-sub:pull":
			q := queue["orders-sub"]
			if len(q) == 0 {
				_, _ = io.WriteString(w, `{}`)
				return
			}
			queue["orders-sub"] = q[1:]
			_, _ = io.WriteString(w, `{"receivedMessages":[{"ackId":"a1","message":{"data":"`+q[0]+`"}}]}`)
		case "/v1/projects/p1/subscriptions/orders-sub:acknowledge":
			if !strings.Contains(string(raw), `"a1"`) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			acked["a1"] = true
			_, _ = io.WriteString(w, `{}`)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error":{"message":"Resource not found"}}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestGCPBackendThroughAdapter(t *testing.T) {
	srv := fakePubSub(t)
	b := &GCPBackend{Project: "p1", Endpoint: srv.URL, Token: func(context.Context) (string, error) { return "tok", nil }}
	a := New()
	a.SetBackend(b)
	ctx := context.Background()
	exec := func(kind, payload string) *adapterv0.Outcome {
		t.Helper()
		out, err := a.Execute(ctx, "s", &adapterv0.Operation{Kind: kind, Payload: []byte(payload)})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	if out := exec("publish", `{"topic":"orders","body":"hello"}`); out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("publish %+v", out)
	}
	out := exec("pull", `{"topic":"orders","group":"orders-sub"}`)
	if out.GetStatus() != adapterv0.Status_OK || !strings.Contains(string(out.GetCapturesJson()), `"hello"`) {
		t.Fatalf("pull %+v", out)
	}
	if out := exec("pull", `{"topic":"orders","group":"orders-sub"}`); out.GetStatus() != adapterv0.Status_OK || !strings.Contains(string(out.GetCapturesJson()), `"body":""`) {
		t.Fatalf("empty pull %+v", out)
	}
	if out := exec("publish", `{"topic":"nope","body":"x"}`); out.GetStatus() == adapterv0.Status_OK {
		t.Fatalf("publish to a missing topic succeeded: %+v", out)
	}
	if out := exec("pull", `{"topic":"orders"}`); out.GetStatus() == adapterv0.Status_OK {
		t.Fatal("pull without a subscription succeeded")
	}
}

func TestPubSubFromEnv(t *testing.T) {
	t.Setenv(EnvProject, "")
	if b, err := FromEnv(); b != nil || err != nil {
		t.Fatalf("unset: %v %v", b, err)
	}
	t.Setenv(EnvProject, "p1")
	t.Setenv(EnvEmulator, "localhost:8085")
	b, err := FromEnv()
	if err != nil || b.Endpoint != "http://localhost:8085" || b.Token != nil || b.Host() != "localhost" {
		t.Fatalf("emulator %+v %v", b, err)
	}
}
