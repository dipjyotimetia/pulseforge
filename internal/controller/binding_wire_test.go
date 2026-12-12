package controller

import (
	"archive/zip"
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"github.com/dipjyotimetia/pulseforge/internal/engine/data"
	"google.golang.org/protobuf/proto"
)

// zipOfSize builds a valid bundle (counters.pb plus stored padding)
// that is exactly size bytes long.
func zipOfSize(t *testing.T, size int) []byte {
	t.Helper()
	counters, err := proto.Marshal(&evidencev0.Counters{Values: map[string]uint64{"completed": 1}})
	if err != nil {
		t.Fatal(err)
	}
	build := func(pad int) []byte {
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		for _, f := range []struct {
			name string
			body []byte
		}{{"counters.pb", counters}, {"pad.bin", make([]byte, pad)}} {
			w, err := zw.CreateHeader(&zip.FileHeader{Name: f.name, Method: zip.Store})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.Write(f.body); err != nil {
				t.Fatal(err)
			}
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	base := len(build(0))
	out := build(size - base)
	if len(out) != size {
		t.Fatalf("zip is %d bytes, want %d", len(out), size)
	}
	return out
}

// A bundle of exactly the advertised max_upload_bytes is accepted: the
// transport limit leaves room for the rest of the request. One byte more
// is refused by the exact bundle check.
func TestUploadAtAdvertisedLimitIsAccepted(t *testing.T) {
	op := operator()
	const limit = 64 << 10
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), MaxUploadBytes: limit, ExpectedWorkers: 1})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = m.ServePlaintext(lis) }()
	t.Cleanup(func() { m.Stop(); _ = lis.Close() })

	client, closeIdle := newWorkerClient(lis.Addr().String(), nil, nil)
	defer closeIdle()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = withToken(ctx, IssueToken(testSecret, RoleWorker, "w1"))
	sum, _ := canonical.Digest(plan)
	reg, err := client.Register(ctx, &workerv0.RegisterRequest{RunId: "demo", WorkerInstanceId: "w1", PlanContentDigest: sum[:]})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	adv := int(reg.GetBinding().GetMaxUploadBytes())
	if adv != limit {
		t.Fatalf("binding advertises %d, want %d", adv, limit)
	}
	// The worker's own check (len(zipped) > limit) lets this bundle through.
	body := zipOfSize(t, adv)
	up, err := client.UploadEvidence(ctx, &workerv0.UploadEvidenceRequest{
		RunId: reg.GetBinding().GetRunId(), WorkerId: reg.GetWorkerId(), FencingToken: reg.GetFencingToken(),
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: body},
	})
	if err != nil {
		t.Fatalf("a %d-byte bundle (the advertised max_upload_bytes) was refused: code %s: %v", len(body), connect.CodeOf(err), err)
	}
	if !up.GetAccepted() {
		t.Fatalf("rejected: %s", up.GetRejectionReason())
	}
	over := zipOfSize(t, adv+1)
	_, err = client.UploadEvidence(ctx, &workerv0.UploadEvidenceRequest{
		RunId: reg.GetBinding().GetRunId(), WorkerId: reg.GetWorkerId(), FencingToken: reg.GetFencingToken(),
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: over},
	})
	if connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("a %d-byte bundle (one over max_upload_bytes): %v, want resource_exhausted", len(over), err)
	}
}

// Data rows are partitioned by the fleet-wide data shard, not by a slot's
// open-loop shard of its own scenario: with two open-loop scenarios on two
// workers each slot is "shard 0 of 1" of its scenario, yet the workers must
// get disjoint rows of a `selection: unique` source.
func TestFleetUniqueDataRowsAreDisjoint(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "users.csv"), []byte("user\nu1\nu2\nu3\nu4\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2})
	plan := testPlan("demo", int64(time.Minute), 1, 1)
	plan.Scenarios[0].WorkloadModel = "constant:10/s"
	plan.Scenarios[1].WorkloadModel = "constant:10/s"
	plan.DataSources = []*planv0.DataSource{{Location: "users.csv", Format: "csv", SelectionMode: "unique"}}
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	client, _ := connectClient(t, m)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sum, _ := canonical.Digest(plan)
	seen := map[string]string{}
	for _, w := range []string{"w1", "w2"} {
		reg, err := client.Register(withToken(ctx, IssueToken(testSecret, RoleWorker, w)), &workerv0.RegisterRequest{
			RunId: "demo", WorkerInstanceId: w, PlanContentDigest: sum[:],
		})
		if err != nil {
			t.Fatal(err)
		}
		b := reg.GetBinding()
		// What RunWorker hands the engine, and what the engine hands data.Load.
		id, count := dataShard(b)
		set, err := data.Load(plan, dir, id, max(count, 1), plan.GetHeader().GetSeed())
		if err != nil {
			t.Fatal(err)
		}
		for {
			row, err := set.Next(0)
			if err != nil {
				break
			}
			if prev, dup := seen[row["user"]]; dup {
				t.Fatalf("row %s goes to both %s and %s (bindings: scenarios %v data shard %d/%d): a unique row is sent twice by the fleet",
					row["user"], prev, w, b.GetScenarioIndices(), id, count)
			}
			seen[row["user"]] = w
		}
	}
}
