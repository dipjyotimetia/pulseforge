package controller

import (
	"net/http"
	"testing"
	"time"
)

// /api/status holds a run's worker ids, leases and verdict, so it must
// apply the same run scope as the RPCs: a viewer token minted for another
// run under the same secret reads nothing here.
func TestStatusAPIChecksRunScope(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	if err := m.Open(operator(), testPlan("demo", int64(time.Minute), 1)); err != nil {
		t.Fatal(err)
	}
	_, srv := connectClient(t, m)
	get := func(token string) int {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/status", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
		return res.StatusCode
	}
	exp := time.Now().Add(time.Hour)
	if code := get(IssueScopedToken(testSecret, RoleViewer, "v", "other", exp)); code != http.StatusForbidden {
		t.Fatalf("viewer token for another run: %d, want 403", code)
	}
	if code := get(IssueScopedToken(testSecret, RoleViewer, "v", "demo", exp)); code != http.StatusOK {
		t.Fatalf("viewer token for this run: %d, want 200", code)
	}
	if code := get(IssueToken(testSecret, RoleViewer, "v")); code != http.StatusOK {
		t.Fatalf("unscoped viewer token: %d, want 200", code)
	}
	if code := get("not-a-token"); code != http.StatusUnauthorized {
		t.Fatalf("bad token: %d, want 401", code)
	}
}
