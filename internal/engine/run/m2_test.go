package run_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/compiler"
	"github.com/dipjyotimetia/pulseforge/internal/engine/correlator"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestExecuteCorrelator(t *testing.T) {
	eng := correlator.New()
	if !eng.Deliver("order-1", []byte(`{"ok":true}`)) {
		t.Fatal("deliver")
	}
	dir := t.TempDir()
	scenario := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte(awaitScenario), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{scenario}, compiler.Options{})
	if err != nil {
		t.Fatalf("compile: %v (%v)", err, diags)
	}
	summary, err := run.Execute(context.Background(), run.Config{
		Plan:        plan,
		MaxArrivals: 1,
		HardEnd:     3 * time.Second,
		OutDir:      filepath.Join(dir, "evidence"),
		BaseDir:     dir,
		Correlator:  eng,
	})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Dispatched == 0 || summary.Failed != 0 || summary.ExitCode != 0 {
		t.Fatalf("dispatched %d failed %d exit %d", summary.Dispatched, summary.Failed, summary.ExitCode)
	}
	if eng.Stats().Matched == 0 {
		t.Fatalf("stats %+v", eng.Stats())
	}
}

func TestExecuteGRPCUnary(t *testing.T) {
	addr := startRunEcho(t)
	dir := t.TempDir()
	scenario := filepath.Join(dir, "scenario.yaml")
	body := strings.ReplaceAll(grpcScenario, "ADDR", addr)
	if err := os.WriteFile(scenario, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{scenario}, compiler.Options{})
	if err != nil {
		t.Fatalf("compile: %v (%v)", err, diags)
	}
	summary, err := run.Execute(context.Background(), run.Config{
		Plan:        plan,
		MaxArrivals: 1,
		HardEnd:     3 * time.Second,
		OutDir:      filepath.Join(dir, "evidence"),
		BaseDir:     dir,
		AllowHosts:  []string{"127.0.0.1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Dispatched == 0 || summary.Failed != 0 || summary.ExitCode != 0 {
		t.Fatalf("dispatched %d failed %d exit %d", summary.Dispatched, summary.Failed, summary.ExitCode)
	}
	// The gRPC adapter stamps outcomes from its own clock; the host must
	// rebase them so the latency sample is kept.
	if _, err := os.Stat(filepath.Join(dir, "evidence", "histograms", "echo.call.latency_nano.pb")); err != nil {
		t.Fatalf("no gRPC latency series: %v", err)
	}
}

type runCodec struct{}

func (runCodec) Name() string { return "proto" }

func (runCodec) Marshal(v any) ([]byte, error) {
	b := v.(*[]byte)
	return append([]byte(nil), (*b)...), nil
}

func (runCodec) Unmarshal(data []byte, v any) error {
	p := v.(*[]byte)
	*p = append([]byte(nil), data...)
	return nil
}

func startRunEcho(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer(grpc.ForceServerCodec(runCodec{}))
	gs.RegisterService(&grpc.ServiceDesc{
		ServiceName: "echo.Echo",
		Methods: []grpc.MethodDesc{{
			MethodName: "Echo",
			Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				var req []byte
				if err := dec(&req); err != nil {
					return nil, err
				}
				_, _, n := protowire.ConsumeTag(req)
				if n < 0 {
					return nil, errors.New("bad tag")
				}
				body, _ := protowire.ConsumeBytes(req[n:])
				out := protowire.AppendTag(nil, 1, protowire.BytesType)
				out = protowire.AppendBytes(out, body)
				return &out, nil
			},
		}},
		Metadata: "echo.proto",
	}, nil)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	return lis.Addr().String()
}

const awaitScenario = `name: await
seed: 1
hardEnd: 5s
scenarios:
  - name: wait
    workload: constant:5/s
    overload: Drop
    slots: 2
    inFlight: 2
    steps:
      - awaitReg: {key: order-1, slot: 0}
      - await: {slot: 0, timeout: 2s}
      - end: true
`

const grpcScenario = `name: grpc
seed: 1
hardEnd: 5s
allowHosts: ["127.0.0.1"]
capabilities:
  - adapter: grpc
scenarios:
  - name: echo
    workload: constant:5/s
    overload: Drop
    slots: 1
    inFlight: 2
    steps:
      - name: call
        op: grpc
        kind: unary
        url: '{"target":"ADDR","method":"/echo.Echo/Echo","body":"ping"}'
        timeout: 2s
      - end: true
metrics:
  - {scenario: echo, step: call, measure: latency_nano}
`
