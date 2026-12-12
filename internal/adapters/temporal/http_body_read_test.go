package temporal

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

// A 200 whose body never arrives (the connection drops after the headers)
// is not a started workflow: StartWorkflow must report the failed read, not
// succeed with an empty run id.
func TestStartWorkflowBodyCutOffIsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, buf, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 64\r\n\r\n")
		_ = buf.Flush()
	}))
	defer srv.Close()
	c := &HTTPClient{BaseURL: srv.URL, Namespace: "ns", TaskQueue: "q", HTTP: srv.Client()}
	run, err := c.StartWorkflow(context.Background(), "W", "id-1", "")
	if err == nil {
		t.Fatalf("StartWorkflow succeeded with run id %q although the response body was cut off", run)
	}
}

// The client's own timeout firing while the body is read is a failed call,
// not a success with no result.
func TestQueryBodyReadTimeoutIsError(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", "64")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)
	hc := srv.Client()
	hc.Timeout = 200 * time.Millisecond
	c := &HTTPClient{BaseURL: srv.URL, Namespace: "ns", TaskQueue: "q", HTTP: hc}
	out, err := c.Query(context.Background(), "wf", "", "state")
	if err == nil {
		t.Fatalf("Query succeeded with %q although reading the body timed out", out)
	}
}

// Through the adapter, the same cut-off start is recorded as an OK op.
func TestAdapterStartBodyCutOffIsNotOK(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, buf, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 64\r\n\r\n")
		_ = buf.Flush()
	}))
	defer srv.Close()
	a := New(&HTTPClient{BaseURL: srv.URL, Namespace: "ns", TaskQueue: "q", HTTP: srv.Client()})
	out, err := a.Execute(context.Background(), "s", &adapterv0.Operation{OpId: 1, Kind: "start_workflow", Payload: []byte(`{"workflow":"W","id":"id-1"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() == adapterv0.Status_OK {
		t.Fatalf("status OK for a start whose response body was cut off (captures %s)", out.GetCapturesJson())
	}
}
