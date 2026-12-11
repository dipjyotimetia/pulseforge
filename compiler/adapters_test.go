package compiler

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

func compileSrc(t *testing.T, src string) (*planv0.Plan, []Diagnostic) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "s.yaml")
	if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := Compile([]string{path}, Options{})
	if err != nil && len(diags) == 0 {
		t.Fatal(err)
	}
	return plan, diags
}

func literalTemplate(t *testing.T, plan *planv0.Plan, id uint32) string {
	t.Helper()
	var sb strings.Builder
	for _, sg := range plan.GetTemplates()[id].GetSegments() {
		lit, ok := sg.GetPart().(*planv0.TemplateSegment_Literal)
		if !ok {
			sb.WriteString("0")
			continue
		}
		sb.Write(lit.Literal)
	}
	return sb.String()
}

const adaptersHead = "name: a\nseed: 1\nhardEnd: 10s\nallowHosts: [127.0.0.1]\n"

const httpSteps = "scenarios:\n  - name: s\n    workload: closed:1\n    slots: 1\n    steps:\n" +
	"      - {name: get, op: http, kind: get, url: 'http://127.0.0.1/x'}\n      - end: true\n"

// Regression (H7/H8): the adapters block reaches the plan as capability
// options, keyed as the adapters' Prepare reads them.
func TestAdaptersBlockLowersToOptions(t *testing.T) {
	src := adaptersHead + `adapters:
  http:
    http2: false
    proxy: http://proxy.internal:3128
    defaultTimeout: 30s
    maxBody: 10485760
    maxConnsPerHost: 64
    tls:
      caFile: ca.pem
      minVersion: "1.3"
      hosts:
        API.example.com: {serverName: internal.example, certFile: c.pem, keyFile: k.pem}
  grpc:
    connsPerTarget: 8
    defaultTimeout: 5s
    protoset: [a.binpb, b.binpb]
    tls: true
  kafka:
    brokers: [b1:9092, b2:9092]
    sasl: {mechanism: scram-sha-512, username: load, password: secret://env/KAFKA_PASSWORD}
` + httpSteps
	plan, diags := compileSrc(t, src)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	opts := map[string]map[string]string{}
	for i, c := range plan.GetCapabilities() {
		if i == 0 && c.GetAdapter() != "http" {
			t.Fatalf("capability 0 is %s; op: http must keep resolving to it", c.GetAdapter())
		}
		opts[c.GetAdapter()] = c.GetOptions()
	}
	want := map[string]map[string]string{
		"http": {"http2": "false", "proxy": "http://proxy.internal:3128", "default_timeout": "30s", "max_body": "10485760",
			"max_conns_per_host": "64", "tls.ca_file": "ca.pem", "tls.min_version": "1.3",
			"tls.hosts.api.example.com.server_name": "internal.example", "tls.hosts.api.example.com.cert_file": "c.pem", "tls.hosts.api.example.com.key_file": "k.pem"},
		"grpc":  {"conns_per_target": "8", "default_timeout": "5s", "protoset": "a.binpb,b.binpb", "tls": "true"},
		"kafka": {"brokers": "b1:9092,b2:9092", "sasl.mechanism": "SCRAM-SHA-512", "sasl.username": "load", "sasl.password": "secret://env/KAFKA_PASSWORD"},
	}
	for name, kv := range want {
		for k, v := range kv {
			if got := opts[name][k]; got != v {
				t.Errorf("%s.%s = %q, want %q", name, k, got, v)
			}
		}
		if len(opts[name]) != len(kv) {
			t.Errorf("%s options %v", name, opts[name])
		}
	}
}

func TestAdaptersBlockErrors(t *testing.T) {
	for _, tc := range []struct{ name, block string }{
		{"unknown adapter", "adapters:\n  ftp: {x: 1}\n"},
		{"unknown option", "adapters:\n  http: {http3: true}\n"},
		{"bad bool", "adapters:\n  http: {http2: maybe}\n"},
		{"bad duration", "adapters:\n  grpc: {defaultTimeout: soon}\n"},
		{"bad tls key", "adapters:\n  http: {tls: {caFiles: x}}\n"},
		{"bad tls version", "adapters:\n  http: {tls: {minVersion: '2.0'}}\n"},
		{"plain password", "adapters:\n  kafka: {sasl: {mechanism: PLAIN, username: u, password: hunter2}}\n"},
		{"bad mechanism", "adapters:\n  kafka: {sasl: {mechanism: GSSAPI, username: u, password: secret://env/X}}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, diags := compileSrc(t, adaptersHead+tc.block+httpSteps)
			if len(diags) == 0 {
				t.Fatal("no diagnostic")
			}
		})
	}
}

// Regression (A3/H6): websocket and kafka steps take their extra fields
// from payload, and kinds are checked against the adapter.
func TestPayloadAndAdapterKinds(t *testing.T) {
	src := adaptersHead + `capabilities:
  - adapter: websocket
  - adapter: kafka
scenarios:
  - name: s
    workload: closed:1
    slots: 1
    steps:
      - op: websocket
        kind: ws_connect
        url: ws://127.0.0.1/chat
        headers: {Authorization: "Bearer {{0}}"}
        payload: {subprotocols: [chat.v2]}
      - op: websocket
        kind: ws_receive
        payload: {count: 3, match: "done-{{0}}"}
      - op: kafka
        kind: produce
        payload: {topic: orders, value: "v{{0}}"}
      - end: true
`
	plan, diags := compileSrc(t, src)
	if len(diags) > 0 {
		t.Fatal(diags)
	}
	got := []string{}
	for _, st := range plan.GetSteps() {
		if st.GetOpcode() == planv0.Opcode_OP {
			got = append(got, literalTemplate(t, plan, st.GetTemplateId()))
		}
	}
	for i, s := range got {
		if !json.Valid([]byte(s)) {
			t.Fatalf("template %d is not JSON: %s", i, s)
		}
	}
	if !strings.Contains(got[0], `"subprotocols":["chat.v2"]`) || !strings.Contains(got[1], `"count":3`) || !strings.Contains(got[2], `"topic":"orders"`) {
		t.Fatalf("templates %q", got)
	}

	bad := adaptersHead + "capabilities:\n  - adapter: websocket\nscenarios:\n  - name: s\n    workload: closed:1\n    steps:\n" +
		"      - {op: websocket, kind: send, url: 'ws://127.0.0.1/'}\n      - end: true\n"
	if _, diags := compileSrc(t, bad); len(diags) == 0 {
		t.Fatal("unknown websocket kind accepted")
	}
	reserved := adaptersHead + httpSteps[:len(httpSteps)-len("      - end: true\n")] +
		"      - {op: http, kind: get, url: 'http://127.0.0.1/', payload: {url: x}}\n      - end: true\n"
	if _, diags := compileSrc(t, reserved); len(diags) == 0 {
		t.Fatal("payload.url accepted")
	}
}
