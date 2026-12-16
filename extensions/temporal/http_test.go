package temporal

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// fakeFrontend mimics the Temporal HTTP API routes the client uses.
func fakeFrontend(t *testing.T) (*httptest.Server, *[]string) {
	t.Helper()
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		calls = append(calls, r.Method+" "+r.URL.EscapedPath()+" "+r.Header.Get("Authorization"))
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		switch {
		case strings.HasSuffix(r.URL.Path, "/query/state"):
			data := base64.StdEncoding.EncodeToString([]byte(`"ready"`))
			_, _ = io.WriteString(w, `{"queryResult":{"payloads":[{"metadata":{"encoding":"anNvbi9wbGFpbg=="},"data":"`+data+`"}]}}`)
		case strings.Contains(r.URL.Path, "/signal/"):
			if body["signalName"] != "go" {
				http.Error(w, `{"message":"bad signal"}`, http.StatusBadRequest)
				return
			}
			_, _ = io.WriteString(w, `{}`)
		case strings.HasSuffix(r.URL.Path, "/workflows/missing/query/x"):
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"message":"workflow not found"}`)
		default:
			tq, _ := body["taskQueue"].(map[string]any)
			wt, _ := body["workflowType"].(map[string]any)
			in, _ := body["input"].(map[string]any)
			ps, _ := in["payloads"].([]any)
			if tq["name"] != "orders" || wt["name"] != "Checkout" || len(ps) != 1 {
				http.Error(w, `{"message":"bad start"}`, http.StatusBadRequest)
				return
			}
			_, _ = io.WriteString(w, `{"runId":"run-1","started":true}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &calls
}

func TestHTTPClient(t *testing.T) {
	srv, calls := fakeFrontend(t)
	c := &HTTPClient{BaseURL: srv.URL, Namespace: "prod ns", TaskQueue: "orders", APIKey: "k", Identity: "pf"}
	ctx := context.Background()
	run, err := c.StartWorkflow(ctx, "Checkout", "order-1", `{"sku":1}`)
	if err != nil || run != "run-1" {
		t.Fatalf("start %q %v", run, err)
	}
	if err := c.Signal(ctx, "order-1", run, "go", "now"); err != nil {
		t.Fatal(err)
	}
	out, err := c.Query(ctx, "order-1", run, "state")
	if err != nil || out != "ready" {
		t.Fatalf("query %q %v", out, err)
	}
	if _, err := c.Query(ctx, "missing", "", "x"); !IsNotFound(err) || !strings.Contains(err.Error(), "workflow not found") {
		t.Fatalf("missing: %v", err)
	}
	want := []string{
		"POST /api/v1/namespaces/prod%20ns/workflows/order-1 Bearer k",
		"POST /api/v1/namespaces/prod%20ns/workflows/order-1/signal/go Bearer k",
		"POST /api/v1/namespaces/prod%20ns/workflows/order-1/query/state Bearer k",
	}
	for i, w := range want {
		if (*calls)[i] != w {
			t.Fatalf("call %d: %q, want %q", i, (*calls)[i], w)
		}
	}
	if _, err := (&HTTPClient{BaseURL: srv.URL}).StartWorkflow(ctx, "W", "", ""); err == nil {
		t.Fatal("start without a task queue succeeded")
	}
}

func TestFirstPayloadTextShorthand(t *testing.T) {
	got, err := firstPayloadText(json.RawMessage(`[{"n":1}]`))
	if err != nil || got != `{"n":1}` {
		t.Fatalf("%q %v", got, err)
	}
}

func TestFromConfig(t *testing.T) {
	if c, err := FromConfig(nil, nil); c != nil || err != nil {
		t.Fatalf("unset: %v %v", c, err)
	}
	if _, err := FromConfig(map[string]string{"http": "temporal:7233"}, nil); err == nil {
		t.Fatal("non-URL accepted")
	}
	c, err := FromConfig(map[string]string{"http": "http://temporal:7243/", "task_queue": "q"}, nil)
	if err != nil || c.BaseURL != "http://temporal:7243" || c.Namespace != "default" || c.Host() != "temporal" {
		t.Fatalf("%+v %v", c, err)
	}
}
