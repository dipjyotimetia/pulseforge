package refserver

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	refserverv0 "github.com/dipjyotimetia/pulseforge/refserver/gen/v0"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newTestServer(t *testing.T, script string) (*Server, *httptest.Server) {
	t.Helper()
	s, err := NewServer("127.0.0.1:0", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if script != "" {
		if err := s.script.apply(json.RawMessage(script)); err != nil {
			t.Fatal(err)
		}
	}
	ts := httptest.NewServer(s.routes())
	t.Cleanup(ts.Close)
	return s, ts
}

func TestHTTPEchoScripts(t *testing.T) {
	tests := []struct {
		name       string
		script     string
		method     string
		path       string
		body       string
		wantStatus int
		wantBody   string
		wantTruth  int
	}{
		{name: "get", script: `{"latency":{"fixed_ns":1}}`, method: http.MethodGet, path: "/http/echo?body=hey", wantStatus: 200, wantBody: "hey", wantTruth: 200},
		{name: "post", script: `{"latency":{"fixed_ns":1}}`, method: http.MethodPost, path: "/http/echo", body: "posted", wantStatus: 200, wantBody: "posted", wantTruth: 200},
		{name: "scripted error", script: `{"latency":{"fixed_ns":1},"error_rate":1.5}`, method: http.MethodGet, path: "/http/echo", wantStatus: 500, wantBody: "scripted error\n", wantTruth: 500},
		{name: "slow body fills empty body", script: `{"latency":{"fixed_ns":1},"slow_body":{"enabled":true,"bytes_per_sec":1000000,"body_bytes":1100}}`, method: http.MethodGet, path: "/http/echo", wantStatus: 200, wantBody: strings.Repeat("\x00", 1100), wantTruth: 200},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, ts := newTestServer(t, tt.script)
			req, err := http.NewRequestWithContext(t.Context(), tt.method, ts.URL+tt.path, strings.NewReader(tt.body))
			if err != nil {
				t.Fatal(err)
			}
			resp, err := ts.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != tt.wantStatus || string(b) != tt.wantBody {
				t.Fatalf("got %d %q, want %d %q", resp.StatusCode, b, tt.wantStatus, tt.wantBody)
			}
			recs := s.truth.query(0)
			if len(recs) != 1 || recs[0].StatusCode != tt.wantTruth || recs[0].Method != tt.method {
				t.Fatalf("truth %+v", recs)
			}
		})
	}
}

func TestHTTPEchoResetConnection(t *testing.T) {
	_, ts := newTestServer(t, `{"reset_connection":true}`)
	resp, err := ts.Client().Get(ts.URL + "/http/echo")
	if err == nil {
		_ = resp.Body.Close()
		t.Fatalf("reset connection answered %d", resp.StatusCode)
	}
}

func TestControlEndpoints(t *testing.T) {
	s, ts := newTestServer(t, "")
	s.truth.append(TruthRecord{Transport: "http"})
	s.truth.append(TruthRecord{Transport: "grpc"})

	resp, err := ts.Client().Get(ts.URL + "/control/truth?limit=1")
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Records []TruthRecord `json:"records"`
	}
	err = json.NewDecoder(resp.Body).Decode(&got)
	_ = resp.Body.Close()
	if err != nil || len(got.Records) != 1 || got.Records[0].Transport != "grpc" {
		t.Fatalf("truth = %+v, %v", got, err)
	}

	resp, err = ts.Client().Post(ts.URL+"/control/script", "application/json", strings.NewReader(`{`))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad script status = %d", resp.StatusCode)
	}
}

func TestGRPCEcho(t *testing.T) {
	tests := []struct {
		name     string
		script   string
		body     []byte
		wantCode codes.Code
		wantLen  int
	}{
		{name: "echo", script: `{"latency":{"fixed_ns":1}}`, body: []byte("abc"), wantLen: 3},
		{name: "slow body fills", script: `{"latency":{"fixed_ns":1},"slow_body":{"enabled":true,"body_bytes":8}}`, wantLen: 8},
		{name: "scripted error", script: `{"latency":{"fixed_ns":1},"error_rate":2}`, wantCode: codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, _ := newTestServer(t, tt.script)
			e := &echoGRPC{srv: s}
			resp, err := e.Echo(t.Context(), &refserverv0.EchoRequest{Body: tt.body})
			if status.Code(err) != tt.wantCode {
				t.Fatalf("code = %v, want %v", status.Code(err), tt.wantCode)
			}
			if len(resp.GetBody()) != tt.wantLen {
				t.Fatalf("body len = %d, want %d", len(resp.GetBody()), tt.wantLen)
			}
			if recs := s.truth.query(0); len(recs) != 1 || recs[0].Transport != "grpc" {
				t.Fatalf("truth %+v", recs)
			}
		})
	}
}

func TestCloseWithoutCancel(t *testing.T) {
	s, err := NewServer("127.0.0.1:0", "127.0.0.1:0", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(s.BaseURL(), "http://127.0.0.1:") {
		t.Fatalf("BaseURL = %q", s.BaseURL())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}
