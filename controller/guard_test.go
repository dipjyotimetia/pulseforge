package controller

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/contracts/worker/v0/workerv0connect"
)

// An unauthenticated upload is refused from its headers, before the
// controller reads the body; other unary calls are held to a small body.
func TestGuardBodies(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	if err := m.Open(operator(), testPlan("demo", int64(time.Minute), 1)); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(m.Handler())
	defer srv.Close()

	post := func(path, token string, body []byte) int {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+path, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/proto")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	big := bytes.Repeat([]byte{0}, 2<<20)
	if code := post(workerv0connect.WorkerControlUploadEvidenceProcedure, "", big); code != http.StatusUnauthorized {
		t.Fatalf("anonymous upload: %d", code)
	}
	if code := post(workerv0connect.WorkerControlUploadEvidenceProcedure, "worker:w:bad", big); code != http.StatusUnauthorized {
		t.Fatalf("forged upload: %d", code)
	}
	if code := post(workerv0connect.WorkerControlRegisterProcedure, IssueToken(testSecret, RoleWorker, "w"), big); code == http.StatusOK {
		t.Fatalf("2 MiB register accepted: %d", code)
	}
}
