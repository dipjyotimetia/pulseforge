package pubsub

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

// A pulled message whose data is not UTF-8 (published by another producer)
// is captured base64-encoded with body_encoding "base64", as the http
// adapter does: as a plain JSON string every invalid byte would turn into
// U+FFFD and the data would be lost.
func TestPullBinaryDataCaptured(t *testing.T) {
	raw := []byte{0x00, 0xff, 0xfe, 0x80, 'x'}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/v1/projects/p1/subscriptions/bin-sub:pull":
			_, _ = io.WriteString(w, `{"receivedMessages":[{"ackId":"a1","message":{"data":"`+base64.StdEncoding.EncodeToString(raw)+`"}}]}`)
		default:
			_, _ = io.WriteString(w, `{}`)
		}
	}))
	t.Cleanup(srv.Close)
	a := New()
	a.SetBackend(&GCPBackend{Project: "p1", Endpoint: srv.URL, Token: func(context.Context) (string, error) { return "tok", nil }})
	out, err := a.Execute(context.Background(), "s", &adapterv0.Operation{Kind: "pull", Payload: []byte(`{"topic":"t","group":"bin-sub"}`)})
	if err != nil || out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("pull %v %+v", err, out)
	}
	var c struct {
		Body         string `json:"body"`
		BodyEncoding string `json:"body_encoding"`
	}
	if err := json.Unmarshal(out.GetCapturesJson(), &c); err != nil {
		t.Fatal(err)
	}
	if c.BodyEncoding != "base64" {
		t.Fatalf("captures %s: binary data captured as text (body % x), want body_encoding base64", out.GetCapturesJson(), []byte(c.Body))
	}
	got, err := base64.StdEncoding.DecodeString(c.Body)
	if err != nil || string(got) != string(raw) {
		t.Fatalf("decoded body % x (%v), want % x", got, err, raw)
	}
}

// A UTF-8 message is captured as is, with no body_encoding.
func TestPullTextDataUnchanged(t *testing.T) {
	a := New()
	b := NewBroker()
	b.Append("t", "héllo")
	a.SetBroker(b)
	out, err := a.Execute(context.Background(), "s", &adapterv0.Operation{Kind: "pull", Payload: []byte(`{"topic":"t","group":"g"}`)})
	if err != nil || out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("pull %v %+v", err, out)
	}
	if got := string(out.GetCapturesJson()); got != `{"body":"héllo"}` {
		t.Fatalf("captures %s, want {\"body\":\"héllo\"}", got)
	}
}
