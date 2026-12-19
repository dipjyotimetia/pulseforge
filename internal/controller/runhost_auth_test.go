package controller

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
)

// The Host's /metrics names every team's runs, so it needs the admin token
// or the metrics token; a run's own metrics and status need a token of
// that run; and an unknown run answers exactly like a run the caller may
// not read, so run ids cannot be enumerated.
func TestHostMetricsAndRunPagesNeedATokenOfTheirOwn(t *testing.T) {
	const metricsToken = "scrape-me-0123456789"
	th := newTestHost(t, func(o *HostOptions) { o.MetricsToken = metricsToken })
	a := submit(t, th, "alpha", 1)
	b := submit(t, th, "beta", 1)
	admin := IssueToken(hostAdminSecret, RoleOperator, "admin")
	cases := []struct {
		path, token string
		want        int
	}{
		{"/metrics", "", http.StatusUnauthorized},
		{"/metrics", a.GetViewerToken(), http.StatusUnauthorized},
		{"/metrics", a.GetOperatorToken(), http.StatusUnauthorized},
		{"/metrics", metricsToken + "x", http.StatusUnauthorized},
		{"/metrics", metricsToken, http.StatusOK},
		{"/metrics", admin, http.StatusOK},
		{"/runs/alpha/metrics", "", http.StatusUnauthorized},
		{"/runs/alpha/metrics", b.GetViewerToken(), http.StatusUnauthorized},
		{"/runs/alpha/metrics", a.GetJoinToken(), http.StatusUnauthorized},
		{"/runs/alpha/metrics", a.GetViewerToken(), http.StatusOK},
		{"/runs/alpha/metrics", admin, http.StatusOK},
		{"/runs/alpha/api/status", a.GetOperatorToken(), http.StatusOK},
		{"/runs/nosuch/metrics", a.GetViewerToken(), http.StatusUnauthorized},
		{"/runs/nosuch/api/status", "", http.StatusUnauthorized},
		{"/runs/nosuch/metrics", admin, http.StatusUnauthorized},
		// The dashboard page asks for the token in the browser: it is the
		// same page whether or not the run exists.
		{"/runs/alpha/", "", http.StatusOK},
		{"/runs/nosuch/", "", http.StatusOK},
	}
	for _, c := range cases {
		if got := getStatus(t, th.addr+c.path, c.token); got != c.want {
			t.Errorf("GET %s with %q: %d, want %d", c.path, c.token, got, c.want)
		}
	}
	// Unknown and forbidden read the same, body included.
	if x, y := getBody(t, th.addr+"/runs/nosuch/api/status", b.GetViewerToken()), getBody(t, th.addr+"/runs/alpha/api/status", b.GetViewerToken()); x != y {
		t.Errorf("unknown run %q differs from forbidden %q", x, y)
	}
	if x, y := getBody(t, th.addr+"/runs/nosuch/", ""), getBody(t, th.addr+"/runs/alpha/", ""); x != y || !strings.Contains(x, "<html") {
		t.Errorf("dashboard differs between a known and an unknown run")
	}
	if body := getBody(t, th.addr+"/metrics", metricsToken); !strings.Contains(body, `run="alpha"`) {
		t.Errorf("metrics token scrape lacks the runs:\n%s", body)
	}
}

// A refused plan names the submitter's files by their plan paths, never
// by where the controller staged them.
func TestHostPlanErrorsHideTheStateDir(t *testing.T) {
	th := newTestHost(t, func(o *HostOptions) {
		o.Compile = func(_ string, scenarios []string, _ bool) (*planv0.Plan, []byte, error) {
			return nil, nil, fmt.Errorf("compiler: %s:3:1: bad step", scenarios[0])
		}
	})
	ctx, c := th.admin(t)
	_, err := c.CreateRun(ctx, &workerv0.CreateRunRequest{
		Files:   []*workerv0.PlanFile{{Path: "plans/x.yaml", Content: []byte("x")}},
		Workers: 1,
	})
	if err == nil || !strings.Contains(err.Error(), "plans/x.yaml:3:1") || strings.Contains(err.Error(), th.dir) || strings.Contains(err.Error(), ".typhon-serve") {
		t.Fatalf("refusal %v", err)
	}
}
