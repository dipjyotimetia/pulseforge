package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func uploadFleet(t *testing.T, shared string) (*Manager, uint64) {
	t.Helper()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, StartLead: -1, SharedUploadDir: shared})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	reg, err := registerAs(t, m, plan, "w")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	return m, reg.GetFencingToken()
}

func chunksOf(body []byte, size int, fence uint64) []*workerv0.UploadEvidenceChunk {
	var out []*workerv0.UploadEvidenceChunk
	whole := sha256.Sum256(body)
	for off := 0; off < len(body); off += size {
		end := min(off+size, len(body))
		sum := sha256.Sum256(body[off:end])
		c := &workerv0.UploadEvidenceChunk{Offset: uint64(off), Data: body[off:end], DataSha256: sum[:]}
		if off == 0 {
			c.RunId, c.WorkerId, c.FencingToken, c.TotalSize = "demo", "w", fence, uint64(len(body))
		}
		if end == len(body) {
			c.BundleSha256 = whole[:]
		}
		out = append(out, c)
	}
	return out
}

func feed(chunks []*workerv0.UploadEvidenceChunk) func() (*workerv0.UploadEvidenceChunk, error) {
	i := 0
	return func() (*workerv0.UploadEvidenceChunk, error) {
		if i >= len(chunks) {
			return nil, io.EOF
		}
		i++
		return chunks[i-1], nil
	}
}

// A chunked upload is checked chunk by chunk and as a whole, then stored
// exactly like a unary one.
func TestUploadStreamChecksChunks(t *testing.T) {
	ctx := incomingAuth(IssueToken(testSecret, RoleWorker, "w"))
	body := minimalBundle(t)
	for name, mutate := range map[string]func([]*workerv0.UploadEvidenceChunk) []*workerv0.UploadEvidenceChunk{
		"bad chunk sum": func(c []*workerv0.UploadEvidenceChunk) []*workerv0.UploadEvidenceChunk {
			c[1].DataSha256 = make([]byte, 32)
			return c
		},
		"bad bundle sum": func(c []*workerv0.UploadEvidenceChunk) []*workerv0.UploadEvidenceChunk {
			c[len(c)-1].BundleSha256 = make([]byte, 32)
			return c
		},
		"out of order": func(c []*workerv0.UploadEvidenceChunk) []*workerv0.UploadEvidenceChunk {
			c[1], c[2] = c[2], c[1]
			return c
		},
		"truncated": func(c []*workerv0.UploadEvidenceChunk) []*workerv0.UploadEvidenceChunk { return c[:len(c)-1] },
		"too large": func(c []*workerv0.UploadEvidenceChunk) []*workerv0.UploadEvidenceChunk {
			c[0].TotalSize = 1 << 40
			return c
		},
	} {
		t.Run(name, func(t *testing.T) {
			m, fence := uploadFleet(t, "")
			if _, err := m.uploadEvidenceStream(ctx, feed(mutate(chunksOf(body, 100, fence)))); err == nil {
				t.Fatal("accepted")
			}
			if m.Progress(time.Now()).Uploaded != 0 {
				t.Fatal("stored")
			}
		})
	}
	m, fence := uploadFleet(t, "")
	res, err := m.uploadEvidenceStream(ctx, feed(chunksOf(body, 100, fence)))
	if err != nil || !res.GetAccepted() {
		t.Fatalf("good stream: %+v %v", res, err)
	}
	if sum := sha256.Sum256(body); !bytes.Equal(res.GetStoredManifestDigest(), sum[:]) || m.Progress(time.Now()).Uploaded != 1 {
		t.Fatalf("stored %x", res.GetStoredManifestDigest())
	}
}

// file:// uploads: only inside the shared directory, regular files, with a
// matching digest.
func TestUploadBundleURI(t *testing.T) {
	ctx := incomingAuth(IssueToken(testSecret, RoleWorker, "w"))
	body := minimalBundle(t)
	sum := sha256.Sum256(body)
	shared := t.TempDir()
	outside := filepath.Join(t.TempDir(), "b.zip")
	if err := os.WriteFile(outside, body, 0o644); err != nil {
		t.Fatal(err)
	}
	inside := filepath.Join(shared, "b.zip")
	if err := os.WriteFile(inside, body, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(shared, "link.zip")); err != nil {
		t.Fatal(err)
	}
	uri := func(p string) string { return (&url.URL{Scheme: "file", Path: p}).String() }
	req := func(u string, digest []byte, fence uint64) *workerv0.UploadEvidenceRequest {
		return &workerv0.UploadEvidenceRequest{RunId: "demo", WorkerId: "w", FencingToken: fence, BundleSha256: digest,
			Payload: &workerv0.UploadEvidenceRequest_BundleUri{BundleUri: u}}
	}
	for name, c := range map[string]struct {
		uri    string
		digest []byte
		code   codes.Code
	}{
		"outside":   {uri(outside), sum[:], codes.PermissionDenied},
		"dotdot":    {uri(shared + "/../" + filepath.Base(filepath.Dir(outside)) + "/b.zip"), sum[:], codes.PermissionDenied},
		"symlink":   {uri(filepath.Join(shared, "link.zip")), sum[:], codes.InvalidArgument},
		"digest":    {uri(inside), make([]byte, 32), codes.DataLoss},
		"no digest": {uri(inside), nil, codes.InvalidArgument},
		"scheme":    {"http://x/b.zip", sum[:], codes.InvalidArgument},
	} {
		t.Run(name, func(t *testing.T) {
			m, fence := uploadFleet(t, shared)
			if _, err := m.UploadEvidence(ctx, req(c.uri, c.digest, fence)); status.Code(err) != c.code {
				t.Fatalf("code %v, want %v", status.Code(err), c.code)
			}
		})
	}
	m, fence := uploadFleet(t, shared)
	res, err := m.UploadEvidence(ctx, req(uri(inside), sum[:], fence))
	if err != nil || !res.GetAccepted() || m.Progress(time.Now()).Uploaded != 1 {
		t.Fatalf("good uri: %+v %v", res, err)
	}
	// Without a shared directory URI uploads are refused as before.
	m, fence = uploadFleet(t, "")
	if res, err := m.UploadEvidence(ctx, req(uri(inside), sum[:], fence)); err != nil || res.GetAccepted() {
		t.Fatalf("uri without a shared dir: %+v %v", res, err)
	}
}

// A worker that mounts the advertised shared directory uploads through it
// and removes its file afterwards.
func TestWorkerUploadsThroughSharedDir(t *testing.T) {
	op := operator()
	shared := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, StartLead: -1, SharedUploadDir: shared})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	go func() {
		for m.Progress(time.Now()).Registered < 1 {
			time.Sleep(5 * time.Millisecond)
		}
		_ = m.Start(op, "demo")
	}()
	exec := func(context.Context, run.Config) (run.Summary, error) {
		return run.Summary{BundleDir: bundleDir(t)}, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	if err := RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, "w"), Dial: dial, Exec: exec, SharedUploadDir: shared}); err != nil {
		t.Fatal(err)
	}
	if m.Progress(time.Now()).Uploaded != 1 {
		t.Fatal("no upload")
	}
	left, _ := os.ReadDir(shared)
	if len(left) != 0 {
		t.Fatalf("shared dir not cleaned: %v", left)
	}
}

// A streamed bundle reaches the evidence directory chunk by chunk (L2):
// the stored file is the bundle, and neither a good nor a failed stream
// leaves a temporary file behind. A stale fence writes nothing.
func TestUploadStreamGoesToDisk(t *testing.T) {
	ctx := incomingAuth(IssueToken(testSecret, RoleWorker, "w"))
	body := minimalBundle(t)
	leftovers := func(t *testing.T, m *Manager) {
		t.Helper()
		_ = filepath.WalkDir(m.dir, func(p string, d os.DirEntry, err error) error {
			if err == nil && strings.HasPrefix(d.Name(), ".upload-") {
				t.Errorf("temporary upload left behind: %s", p)
			}
			return nil
		})
	}
	m, fence := uploadFleet(t, "")
	bad := chunksOf(body, 100, fence)
	bad[2].DataSha256 = make([]byte, 32)
	if _, err := m.uploadEvidenceStream(ctx, feed(bad)); err == nil {
		t.Fatal("bad chunk accepted")
	}
	leftovers(t, m)
	if res, err := m.uploadEvidenceStream(ctx, feed(chunksOf(body, 100, fence+99))); err == nil && res.GetAccepted() {
		t.Fatal("stale fence accepted")
	}
	leftovers(t, m)
	res, err := m.uploadEvidenceStream(ctx, feed(chunksOf(body, 100, fence)))
	if err != nil || !res.GetAccepted() {
		t.Fatalf("good stream: %+v %v", res, err)
	}
	stored, err := os.ReadFile(m.bundlePath(m.evidenceID, "w"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored, body) {
		t.Fatalf("stored bundle differs from the upload (%d vs %d bytes)", len(stored), len(body))
	}
	leftovers(t, m)
}

// A strict execution checks the uploader's slot and lease on the first
// chunk, before it receives (or holds) the rest of the bundle.
func TestStrictUploadStreamChecksLeaseFirst(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xstream", 1)
	r.register("w")
	body := minimalBundle(t)
	for name, c := range map[string]struct {
		worker string
		fence  uint64
	}{
		"unknown worker": {"intruder", 1},
		"stale fence":    {"w", r.fence["w"] + 99},
	} {
		t.Run(name, func(t *testing.T) {
			chunks := chunksOf(body, 100, c.fence)
			chunks[0].RunId, chunks[0].WorkerId = "xstream", c.worker
			calls := 0
			next := feed(chunks)
			recv := func() (*workerv0.UploadEvidenceChunk, error) { calls++; return next() }
			res, err := r.m.uploadEvidenceStream(incomingAuth(IssueToken(testSecret, RoleWorker, c.worker)), recv)
			if err == nil && res.GetAccepted() {
				t.Fatal("accepted")
			}
			if calls != 1 {
				t.Fatalf("received %d chunks before refusing, want 1", calls)
			}
		})
	}
}
