package plan_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	"github.com/dipjyotimetia/typhon/pkg/plan"
)

func shopServer() (*httptest.Server, *sync.Map) {
	seen := &sync.Map{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/login":
			seen.Store("login-ct", r.Header.Get("Content-Type"))
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"token":"tok-1"}`))
		case "/items":
			seen.Store("items-auth", r.Header.Get("Authorization"))
			_, _ = w.Write([]byte(`{"items":[1,2]}`))
		case "/health":
			_, _ = w.Write([]byte(`ok`))
		}
	}))
	return srv, seen
}

func shopPlan(base string) *plan.Plan {
	p := plan.NewPlan("shop").Seed(7).HardEnd(time.Second).AllowHosts("127.0.0.1")
	s := p.Scenario("browse").Workload("constant:5/s").Slots(1).InFlight(4)
	s.HTTP("login", "POST", base+"/login").
		Header("Content-Type", "application/json").
		Body(`{"user":"u1"}`).
		ExpectStatus(201).
		Timeout(2*time.Second).
		CaptureJSON("/token", 0).
		Check("has token", `slot0 != ""`)
	s.Assert("token is tok-1", `slot0 == "tok-1"`)
	s.HTTP("items", "GET", base+"/items").Header("Authorization", "Bearer {{0}}")
	p.Scenario("probe").Workload("constant:2/s").HTTP("health", "GET", base+"/health")
	p.Threshold("browse", "items", "p99", "lte", "2s").
		ChecksThreshold("", "gte", "100%")
	return p
}

// Example: build a plan in Go and run it.
func ExampleNewPlan() {
	srv, seen := shopServer()
	defer srv.Close()
	built, err := shopPlan(srv.URL).Build()
	if err != nil {
		fmt.Println(err)
		return
	}
	dir, _ := os.MkdirTemp("", "sdk-example-")
	defer os.RemoveAll(dir)
	gates := verdict.DefaultGates()
	delete(gates, "p99_scheduler_lag")
	sum, err := run.Execute(context.Background(), run.Config{Plan: built, OutDir: filepath.Join(dir, "evidence"), Gates: gates})
	if err != nil {
		fmt.Println(err)
		return
	}
	auth, _ := seen.Load("items-auth")
	fmt.Println("scenarios", len(built.Scenarios), "exit", sum.ExitCode, "failed", sum.Failed)
	fmt.Println("items sent", auth)
	fmt.Println("checks passed", sum.Counters["checks.pass"] == sum.Counters["checks.total"])
	// Output:
	// scenarios 2 exit 0 failed 0
	// items sent Bearer tok-1
	// checks passed true
}

// The fluent plan is the plan its YAML compiles to.
func TestFluentMatchesYAML(t *testing.T) {
	p := shopPlan("http://127.0.0.1:1")
	built, err := p.Build()
	if err != nil {
		t.Fatal(err)
	}
	doc, _ := p.YAML()
	path := filepath.Join(t.TempDir(), "plan.yaml")
	if err := os.WriteFile(path, []byte(doc), 0o644); err != nil {
		t.Fatal(err)
	}
	want, _, err := compiler.Compile([]string{path}, compiler.Options{})
	if err != nil {
		t.Fatal(err)
	}
	a, _ := canonical.DigestHex(built)
	b, _ := canonical.DigestHex(want)
	if a != b {
		t.Fatalf("digests differ:\n%s", doc)
	}
	again, _ := shopPlan("http://127.0.0.1:1").Build()
	if c, _ := canonical.DigestHex(again); c != a {
		t.Fatal("digest not stable across builds")
	}
	if built.Header.HardEndUnixNano != int64(time.Second) || built.Header.Seed != 7 || len(built.Thresholds) != 2 || len(built.Captures) != 1 {
		t.Fatalf("plan %+v", built.Header)
	}
}

func TestFluentErrors(t *testing.T) {
	if _, err := plan.NewPlan("x").Build(); err == nil || !strings.Contains(err.Error(), "scenario") {
		t.Fatalf("no scenario: %v", err)
	}
	p := plan.NewPlan("x")
	p.Scenario("s").Workload("bogus").HTTP("g", "GET", "http://h/")
	if _, err := p.Build(); err == nil || !strings.Contains(err.Error(), "unknown workload") {
		t.Fatalf("diagnostics: %v", err)
	}
	if _, err := plan.NewPlan("x").HardEnd(-1).Build(); err == nil {
		t.Fatal("negative hard end accepted")
	}
}

// Query, Form and JSON render as the step fields of the same names; a
// name added twice becomes a list in the order added.
func TestFluentQueryFormJSON(t *testing.T) {
	p := plan.NewPlan("x")
	s := p.Scenario("s").Workload("constant:1/s").Slots(1)
	s.HTTP("q", "GET", "http://h/").Query("tag", "a").Query("v", "{{0}}").Query("tag", "b")
	s.HTTP("f", "POST", "http://h/").Form("name", "{{0}}")
	s.HTTP("j", "POST", "http://h/").JSON(map[string]any{"msg": "{{0}}", "n": 1})
	doc, err := p.YAML()
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"query:\n          \"tag\": [\"a\", \"b\"]\n          \"v\": \"{{0}}\"\n",
		"form:\n          \"name\": \"{{0}}\"\n",
		`json: {"msg":"{{0}}","n":1}`,
	} {
		if !strings.Contains(doc, want) {
			t.Fatalf("missing %q in:\n%s", want, doc)
		}
	}
	if _, err := p.Build(); err != nil {
		t.Fatal(err)
	}
	bad := plan.NewPlan("x")
	bad.Scenario("s").HTTP("j", "POST", "http://h/").JSON("text")
	if _, err := bad.Build(); err == nil || !strings.Contains(err.Error(), "object or an array") {
		t.Fatalf("scalar json: %v", err)
	}
}
