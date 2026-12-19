package cli

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/controller"
	"github.com/dipjyotimetia/typhon/internal/logging"
)

// anyToken matches a Typhon bearer token of any role.
var anyToken = regexp.MustCompile(`(?:operator|viewer|worker|join):[^\s":]*:[0-9a-f]{64}`)

// jsonLines parses stderr as one JSON object per line and fails on any
// other line.
func jsonLines(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimRight(raw, "\n"), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("stderr line is not a JSON record: %q (%v)\nstderr:\n%s", line, err, raw)
		}
		for _, k := range []string{"time", "level", "msg", "component"} {
			if _, ok := rec[k]; !ok {
				t.Fatalf("record lacks %s: %s", k, line)
			}
		}
		out = append(out, rec)
	}
	return out
}

// pingScenario writes a small open-loop HTTP scenario against url.
func pingScenario(t *testing.T, name, url, hardEnd string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, name+".yaml")
	src := "name: " + name + "\nseed: 1\nhardEnd: " + hardEnd + "\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:10/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + url + "/\n        timeout: 2s\n      - end: true\n" +
		"metrics:\n  - {scenario: ping, step: get, measure: latency_nano}\n"
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLogFlagsResolve(t *testing.T) {
	t.Setenv(logging.EnvFormat, "json")
	t.Setenv(logging.EnvLevel, "warn")
	var errb bytes.Buffer
	st, err := (&logFlags{}).resolve(&errb, "run")
	if err != nil || !st.json() || !st.levelSet || st.level.String() != "WARN" {
		t.Fatalf("env not applied: %+v %v", st, err)
	}
	st, err = (&logFlags{format: "text", level: "debug"}).resolve(&errb, "run")
	if err != nil || st.json() || !st.active() || st.level.String() != "DEBUG" {
		t.Fatalf("flags must win over env: %+v %v", st, err)
	}
	t.Setenv(logging.EnvFormat, "")
	t.Setenv(logging.EnvLevel, "")
	st, err = (&logFlags{}).resolve(&errb, "run")
	if err != nil || st.active() {
		t.Fatalf("default must be plain text with nothing extra: %+v %v", st, err)
	}
	if got := workerLogArgs(newRun(false)); len(got) != 0 {
		t.Fatalf("default worker log args %v", got)
	}
	for _, args := range [][]string{{"run", "--log-format", "xml", "x.yaml"}, {"worker", "--log-level", "loud", "x.yaml"}} {
		var out, eb bytes.Buffer
		if code := execute(t.Context(), args, &out, &eb); code != 3 || !strings.Contains(eb.String(), args[1]) {
			t.Fatalf("%v: code %d stderr %q", args, code, eb.String())
		}
	}
}

// The default (text) format prints no log records, only the old status
// lines; json format turns stderr into JSON records with the run id and
// leaves stdout alone.
func TestRunLogFormats(t *testing.T) {
	if testing.Short() {
		t.Skip("runs load")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	scenario := pingScenario(t, "logrun", srv.URL, "2s")
	gate := []string{"--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off", "--gate", "missed_arrival_rate=off"}

	var textOut, textErr bytes.Buffer
	code := execute(t.Context(), append([]string{"run", "--out", filepath.Join(t.TempDir(), "ev"), scenario}, gate...), &textOut, &textErr)
	if code != 0 {
		t.Fatalf("text run exit %d\n%s", code, textErr.String())
	}
	if strings.Contains(textErr.String(), "level=") || strings.Contains(textErr.String(), `"level"`) {
		t.Fatalf("text format printed log records:\n%s", textErr.String())
	}

	var jsonOut, jsonErr bytes.Buffer
	code = execute(t.Context(), append([]string{"run", "--log-format", "json", "--out", filepath.Join(t.TempDir(), "ev"), scenario}, gate...), &jsonOut, &jsonErr)
	if code != 0 {
		t.Fatalf("json run exit %d\n%s", code, jsonErr.String())
	}
	// Stdout is the JSON verdict either way.
	var verdict map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(jsonOut.Bytes()), &verdict); err != nil {
		t.Fatalf("stdout is not the JSON verdict: %v\n%s", err, jsonOut.String())
	}
	if strings.Count(jsonOut.String(), "\n") != strings.Count(textOut.String(), "\n") {
		t.Fatalf("stdout changed:\ntext:\n%s\njson:\n%s", textOut.String(), jsonOut.String())
	}
	recs := jsonLines(t, jsonErr.String())
	if len(recs) == 0 {
		t.Fatal("json run logged nothing")
	}
	sawSummary := false
	for _, r := range recs {
		if r["component"] != "run" {
			t.Errorf("component %v in %v", r["component"], r)
		}
		id, _ := r["run_id"].(string)
		if !strings.HasPrefix(id, "run-") {
			t.Errorf("record without run_id: %v", r)
		}
		if r["msg"] == "run summary" {
			sawSummary = true
			if text, _ := r["text"].(string); !strings.Contains(text, "\n") {
				t.Errorf("run summary text %q", text)
			}
		}
	}
	if !sawSummary {
		t.Errorf("no run summary record:\n%s", jsonErr.String())
	}
}

// A worker's token never reaches its logs, even at debug level and on
// the error path.
func TestWorkerTokenNotLogged(t *testing.T) {
	plan, _, err := compiler.Compile([]string{pingScenario(t, "tok", "http://127.0.0.1:1", "2s")}, compiler.Options{})
	if err != nil {
		t.Fatal(err)
	}
	// The controller holds another secret, so the token is refused at once.
	mgr := controller.New(controller.Options{Secret: strings.Repeat("s", 40), Dir: t.TempDir(), ExpectedWorkers: 1})
	if err := mgr.Open(controller.Identity{Role: controller.RoleOperator, Subject: "t"}, plan); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = mgr.Serve(lis) }()
	defer mgr.Stop()
	token := controller.IssueToken(strings.Repeat("k", 40), controller.RoleWorker, "w-7")
	scenario := pingScenario(t, "tok", "http://127.0.0.1:1", "2s")
	for _, args := range [][]string{
		{"worker", "--log-format", "json", "--log-level", "debug", "--token", token, "--controller", lis.Addr().String(), scenario},
		{"worker", "--log-level", "debug", "--token", token, "--controller", lis.Addr().String(), scenario},
	} {
		var out, errb bytes.Buffer
		code := execute(t.Context(), args, &out, &errb)
		if code != 3 {
			t.Fatalf("%v: exit %d\n%s", args, code, errb.String())
		}
		all := out.String() + errb.String()
		mac := token[strings.LastIndexByte(token, ':')+1:]
		if strings.Contains(all, token) || strings.Contains(all, mac) {
			t.Fatalf("worker output holds its token:\n%s", all)
		}
		if args[1] != "--log-format" {
			if !strings.Contains(errb.String(), "event=worker.registering") {
				t.Fatalf("text --log-level debug logged no events:\n%s", errb.String())
			}
			continue
		}
		recs := jsonLines(t, errb.String())
		var sawRegistering, sawError bool
		for _, r := range recs {
			if r["component"] != "worker" || r["run_id"] != "tok" || r["worker_id"] != "w-7" {
				t.Errorf("record ids: %v", r)
			}
			sawRegistering = sawRegistering || r["event"] == "worker.registering"
			sawError = sawError || (r["level"] == "ERROR" && r["exit_code"] == 3.0)
		}
		if !sawRegistering || !sawError {
			t.Fatalf("want a registering event and an error record:\n%s", errb.String())
		}
	}
}

// buildBinary builds cmd/typhon, which `local` starts as its workers.
func buildBinary(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := filepath.Join(t.TempDir(), "typhon")
	out, err := exec.Command("go", "build", "-o", bin, "../../cmd/typhon").CombinedOutput()
	if err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

// `local --log-format json`: every stderr line, the worker processes'
// included, is a JSON record carrying the run id, the controller logs its
// lifecycle events, and no token is printed.
func TestLocalJSONLogs(t *testing.T) {
	restore := SetWorkerExecutable(buildBinary(t))
	defer restore()
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	scenario := pingScenario(t, "loglocal", srv.URL, "2s")
	var out, errb bytes.Buffer
	start := time.Now()
	code := execute(t.Context(), []string{"local", "--processes", "2", "--log-format", "json",
		"--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off", "--gate", "missed_arrival_rate=off", "--gate", "p99_queue_wait=off",
		"--evidence-dir", filepath.Join(t.TempDir(), "evidence"), scenario}, &out, &errb)
	if code != 0 {
		t.Fatalf("local exit %d after %s\n%s", code, time.Since(start), errb.String())
	}
	if m := anyToken.FindString(errb.String() + out.String()); m != "" {
		t.Fatalf("output holds a token %q:\n%s", m, errb.String())
	}
	recs := jsonLines(t, errb.String())
	events := map[string]bool{}
	workers := map[string]bool{}
	for _, r := range recs {
		if r["run_id"] != "loglocal" {
			t.Errorf("record without run_id loglocal: %v", r)
		}
		if ev, ok := r["event"].(string); ok {
			events[r["component"].(string)+" "+ev] = true
		}
		if r["component"] == "worker" {
			id, _ := r["worker_id"].(string)
			workers[id] = true
		}
	}
	for _, want := range []string{
		"controller run.opened", "controller worker.registered", "controller run.started",
		"controller upload.received", "controller run.finished", "controller verdict",
		"worker worker.registered", "worker upload.sent",
	} {
		if !events[want] {
			t.Errorf("no %s record:\n%s", want, errb.String())
		}
	}
	if !workers["local-1"] || !workers["local-2"] || len(workers) != 2 {
		t.Errorf("worker ids %v", workers)
	}
	// Stdout keeps the human summary and verdict lines.
	if !strings.Contains(out.String(), "verdict exit=0") {
		t.Errorf("stdout:\n%s", out.String())
	}
}
