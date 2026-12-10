package controller

import (
	"archive/tar"
	"bytes"
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

func TestDisjointShardsAndStaleFence(t *testing.T) {
	now := time.Unix(0, 1_700_000_000_000_000_000)
	c := New(func() time.Time { return now })
	plan := &planv0.Plan{
		Header:    &planv0.Header{Name: "t", Seed: 1, HardEndUnixNano: int64(30 * time.Second)},
		Scenarios: []*planv0.Scenario{{WorkloadModel: "closed:1", OverloadPolicy: "Drop"}},
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := c.Open(RunSpec{
		RunID:      "run-1",
		Plan:       plan,
		ShardCount: 2,
		OutDir:     dir + "/evidence",
		LeaseTTL:   time.Second,
	}); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := c.Serve(lis)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := workerv0.NewWorkerControlClient(conn)
	ctx := context.Background()
	first, err := client.Register(ctx, &workerv0.RegisterRequest{
		RunId: "run-1", WorkerInstanceId: "a", PlanContentDigest: sum[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Register(ctx, &workerv0.RegisterRequest{
		RunId: "run-1", WorkerInstanceId: "b", PlanContentDigest: sum[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	if first.GetBinding().GetScenarioIndex() == second.GetBinding().GetScenarioIndex() {
		t.Fatalf("both workers received shard %d", first.GetBinding().GetScenarioIndex())
	}
	if _, err := client.Register(ctx, &workerv0.RegisterRequest{
		RunId: "run-1", WorkerInstanceId: "c", PlanContentDigest: sum[:],
	}); err == nil {
		t.Fatal("expected the third worker to be rejected")
	}
	if n := c.ExpireDue(now.Add(time.Second)); n != 2 {
		t.Fatalf("expired %d", n)
	}
	again, err := client.Register(ctx, &workerv0.RegisterRequest{
		RunId: "run-1", WorkerInstanceId: "a2", PlanContentDigest: sum[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	if again.GetFencingToken() == first.GetFencingToken() {
		t.Fatal("reassignment reused a fencing token")
	}
	stale := metadata.NewOutgoingContext(ctx, metadata.Pairs(
		MetaWorkerID, first.GetWorkerId(),
		MetaFence, strconv.FormatUint(first.GetFencingToken(), 10),
	))
	resp, err := client.UploadEvidence(stale, &workerv0.UploadEvidenceRequest{
		RunId: "run-1", WorkerId: first.GetWorkerId(),
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: tinyTar(t, 1)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetAccepted() || resp.GetRejectionReason() != "stale fence" {
		t.Fatalf("stale upload %+v", resp)
	}
	fresh := metadata.NewOutgoingContext(ctx, metadata.Pairs(
		MetaWorkerID, again.GetWorkerId(),
		MetaFence, strconv.FormatUint(again.GetFencingToken(), 10),
	))
	resp, err = client.UploadEvidence(fresh, &workerv0.UploadEvidenceRequest{
		RunId: "run-1", WorkerId: again.GetWorkerId(),
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: tinyTar(t, 4)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !resp.GetAccepted() {
		t.Fatalf("fresh upload %+v", resp)
	}
	if err := c.Finalize("run-1"); err != nil {
		t.Fatal(err)
	}
	if c.State("run-1") != StateCompleted {
		t.Fatalf("state %s", c.State("run-1"))
	}
}

func tinyTar(t *testing.T, scheduled uint64) []byte {
	t.Helper()
	body, err := proto.Marshal(&evidencev0.Counters{Values: map[string]uint64{"scheduled": scheduled, "completed": scheduled}})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{Name: "counters.pb", Mode: 0o644, Size: int64(len(body))}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}
