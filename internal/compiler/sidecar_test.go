package compiler

import (
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/extadapter"
)

const sidecarSteps = "scenarios:\n  - name: s\n    workload: closed:1\n    slots: 1\n    steps:\n" +
	"      - {name: get, op: http, kind: get, url: 'http://127.0.0.1/x'}\n" +
	"      - {name: q, op: orders-db, kind: query, payload: {sql: 'SELECT 1', args: [{int: '{{0}}'}]}}\n      - end: true\n"

// A declared adapter becomes a capability after http, carrying its launch
// spec under reserved keys and its options as given; ops name it.
func TestSidecarAdapterLowers(t *testing.T) {
	src := adaptersHead + `adapters:
  orders-db:
    sidecar: {command: [./bin/pulseforge-sql, -v]}
    kinds: [query, exec]
    defaultTimeout: 2s
    options: {driver: spanner, dsn: 'secret://env/SPANNER_DSN', max_open_conns: 64, ping: false}
  http: {http2: false}
` + sidecarSteps
	plan, diags := compileSrc(t, src)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	caps := plan.GetCapabilities()
	if len(caps) != 2 || caps[0].GetAdapter() != "http" || caps[1].GetAdapter() != "orders-db" {
		t.Fatalf("capabilities %v", caps)
	}
	if caps[0].GetOptions()["http2"] != "false" {
		t.Fatalf("http options lost: %v", caps[0].GetOptions())
	}
	o := caps[1].GetOptions()
	want := map[string]string{
		extadapter.KeyCommand: `["./bin/pulseforge-sql","-v"]`,
		"driver":              "spanner", "dsn": "secret://env/SPANNER_DSN", "max_open_conns": "64", "ping": "false",
		"default_timeout": "2s",
	}
	for k, v := range want {
		if o[k] != v {
			t.Errorf("%s = %q, want %q", k, o[k], v)
		}
	}
	if len(o) != len(want) || strings.Join(caps[1].GetOperationKinds(), ",") != "query,exec" {
		t.Fatalf("options %v kinds %v", o, caps[1].GetOperationKinds())
	}
	var ids []uint32
	for _, st := range plan.GetSteps() {
		if st.GetOpcode() == planv0.Opcode_OP {
			ids = append(ids, st.GetAdapterId())
		}
	}
	if len(ids) != 2 || ids[0] != 0 || ids[1] != 1 {
		t.Fatalf("op adapter ids %v, want http 0 and orders-db 1", ids)
	}
	sc, err := extadapter.FromPlan(plan)
	if err != nil || len(sc) != 1 || sc[0].ID != 1 || sc[0].Command[1] != "-v" {
		t.Fatalf("FromPlan %+v %v", sc, err)
	}
}

func TestSidecarAdapterErrors(t *testing.T) {
	for _, tc := range []struct{ name, block, steps, want string }{
		{"builtin name", "  kafka: {sidecar: {socket: /s}}\n", httpSteps, "built-in"},
		{"bad name", "  Orders_DB: {sidecar: {socket: /s}}\n", httpSteps, "lowercase"},
		{"both launch modes", "  orders-db: {sidecar: {socket: /s, command: x}}\n", sidecarSteps, "exactly one"},
		{"no launch mode", "  orders-db: {sidecar: {}}\n", sidecarSteps, "exactly one"},
		{"empty command", "  orders-db: {sidecar: {command: []}}\n", sidecarSteps, "program path"},
		{"reserved option", "  orders-db: {sidecar: {socket: /s}, options: {pf.x: 1}}\n", sidecarSteps, "cannot start"},
		{"nested option", "  orders-db: {sidecar: {socket: /s}, options: {pool: {a: 1}}}\n", sidecarSteps, "scalars"},
		{"unknown key", "  orders-db: {sidecar: {socket: /s}, image: x}\n", sidecarSteps, "image"},
		{"undeclared kind", "  orders-db: {sidecar: {socket: /s}, kinds: [exec]}\n", sidecarSteps, `no kind "query"`},
		{"op without kind", "  orders-db: {sidecar: {socket: /s}}\n",
			"scenarios:\n  - name: s\n    workload: closed:1\n    slots: 1\n    steps:\n      - {name: q, op: orders-db, payload: {sql: x}}\n      - end: true\n", "needs a kind"},
		{"undeclared adapter", "  http: {http2: true}\n", sidecarSteps, `unknown adapter "orders-db"`},
		{"engine option", "  orders-db: {sidecar: {socket: /s}, options: {allow_hosts: '*'}}\n", sidecarSteps, "set by the run"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, diags := compileSrc(t, adaptersHead+"adapters:\n"+tc.block+tc.steps)
			if len(diags) == 0 {
				t.Fatal("no diagnostic")
			}
			all := ""
			for _, d := range diags {
				all += d.Error() + "\n"
			}
			if !strings.Contains(all, tc.want) {
				t.Fatalf("diagnostics %s, want %q", all, tc.want)
			}
		})
	}
}

// Stream steps name no adapter and carry adapter id 0, so a sidecar may
// not be the first capability: the streams would be routed to it.
func TestSidecarCannotBeFirstCapability(t *testing.T) {
	src := adaptersHead + "capabilities:\n  - adapter: orders-db\n  - adapter: http\nadapters:\n  orders-db: {sidecar: {socket: /s}}\n" + sidecarSteps
	_, diags := compileSrc(t, src)
	all := ""
	for _, d := range diags {
		all += d.Error()
	}
	if !strings.Contains(all, "first entry of capabilities") {
		t.Fatalf("diagnostics %q", all)
	}
}
