package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// uploadChunkBytes is the most data one UploadEvidenceChunk carries.
const uploadChunkBytes = 4 << 20

// uploadEvidenceStream receives a chunked upload (UploadEvidenceStream):
// every chunk in order with a matching SHA-256, the declared size within
// the upload limit, and the whole bundle's SHA-256 on the last chunk.
//
// A legacy run's bundle goes to a temporary file in the evidence
// directory chunk by chunk, so the controller holds one chunk of it in
// memory, not the bundle: its SHA-256 is checked again from the file, the
// file inspected and committed as a unary upload's bytes would be. A
// strict execution's bundle is checked against the slot's lease first,
// written to a temporary file as it arrives, and read back (its SHA-256
// checked again) for UploadEvidence once complete.
func (m *Manager) uploadEvidenceStream(ctx context.Context, recv func() (*workerv0.UploadEvidenceChunk, error)) (*workerv0.UploadEvidenceResponse, error) {
	id, err := m.authorizeCtx(ctx, ActionUpload)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	maxUp := m.maxUploadLocked()
	strict := m.execID != ""
	m.unlock()
	first, err := recv()
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "controller: upload stream: %v", err)
	}
	total := first.GetTotalSize()
	if total == 0 || total > uint64(maxUp) {
		return nil, status.Errorf(codes.ResourceExhausted, "controller: evidence bundle is %d bytes, outside 1 to the %d byte upload limit", total, maxUp)
	}
	req := &workerv0.UploadEvidenceRequest{
		RunId:        first.GetRunId(),
		WorkerId:     first.GetWorkerId(),
		FencingToken: first.GetFencingToken(),
	}
	if strict {
		return m.uploadStrictStream(ctx, id, req, first, recv, total)
	}
	began := time.Now()
	res, err := m.uploadStreamToFile(id, req, first, recv, total)
	m.logUpload(began, req, int(total), res, err)
	return res, err
}

// uploadStrictStream is uploadEvidenceStream for a strict execution. The
// worker's slot and lease are checked before a byte is received (a
// retry for a slot with a receipt goes on, for uploadStrict to answer),
// the chunks go to a temporary file in the evidence directory, and the
// bundle is read back, its SHA-256 checked from the disk, only once it has
// all arrived. The upload slot (guardBodies) is held throughout, so the
// memory is the reservation's.
func (m *Manager) uploadStrictStream(ctx context.Context, id Identity, req *workerv0.UploadEvidenceRequest, first *workerv0.UploadEvidenceChunk, recv func() (*workerv0.UploadEvidenceChunk, error), total uint64) (*workerv0.UploadEvidenceResponse, error) {
	if err := checkWorkerID(id, req.GetWorkerId()); err != nil {
		return nil, err
	}
	m.mu.Lock()
	var reason string
	switch w := m.workers[req.GetWorkerId()]; {
	case m.runID == "" || req.GetRunId() != "" && req.GetRunId() != m.runID:
		reason = "unknown run"
	case w == nil || w.slot < 0 || w.slot >= len(m.slots):
		reason = "unknown worker"
	case m.receipts[w.slot] != nil:
	default:
		reason = m.uploadRejectionLocked(req)
	}
	dir := m.dir
	m.unlock()
	if reason != "" {
		return rejected(reason)
	}
	tmp, err := os.CreateTemp(dir, ".upload-*")
	if err != nil {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	want, err := receiveChunks(first, recv, total, func(p []byte) error {
		if _, err := tmp.Write(p); err != nil {
			return status.Errorf(codes.Internal, "controller: store evidence: %v", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	buf := make([]byte, total)
	if _, err := io.ReadFull(tmp, buf); err != nil {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: read back: %v", err)
	}
	if sum := sha256.Sum256(buf); !bytes.Equal(sum[:], want) {
		return nil, status.Error(codes.DataLoss, "controller: upload stream: stored bundle fails its checksum")
	}
	req.Payload = &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: buf}
	return m.UploadEvidence(ctx, req)
}

// uploadStreamToFile is uploadEvidenceStream for a legacy run: the lease
// is checked before any byte is written, the chunks go to a temporary
// file beside the worker's stored bundle, and the stored file is checked
// (SHA-256, then the bundle's contents) before it is committed.
func (m *Manager) uploadStreamToFile(id Identity, req *workerv0.UploadEvidenceRequest, first *workerv0.UploadEvidenceChunk, recv func() (*workerv0.UploadEvidenceChunk, error), total uint64) (*workerv0.UploadEvidenceResponse, error) {
	if err := checkWorkerID(id, req.GetWorkerId()); err != nil {
		return nil, err
	}
	m.mu.Lock()
	runID, evID := m.runID, m.evidenceID
	reason := m.uploadRejectionLocked(req)
	m.unlock()
	if reason != "" {
		return rejected(reason)
	}
	path := m.bundlePath(evID, req.GetWorkerId())
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".upload-*")
	if err != nil {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	want, err := receiveChunks(first, recv, total, func(p []byte) error {
		if _, err := tmp.Write(p); err != nil {
			return status.Errorf(codes.Internal, "controller: store evidence: %v", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// The digest is checked again from what reached the disk, then the
	// bundle is inspected from the same file.
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	h := sha256.New()
	if n, err := io.Copy(h, tmp); err != nil || uint64(n) != total {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: read back %d of %d bytes: %v", n, total, err)
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	if !bytes.Equal(sum[:], want) {
		return nil, status.Error(codes.DataLoss, "controller: upload stream: stored bundle fails its checksum")
	}
	ev, err := inspectBundleAt(tmp, int64(total), m.bundleLimits)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "controller: evidence: %v", err)
	}
	if err := tmp.Close(); err != nil {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	if err := os.Chmod(tmp.Name(), 0o644); err != nil {
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	return m.commitUpload(req, runID, tmp.Name(), path, ev, sum)
}

// receiveChunks reads an upload's chunks from first on, checks each one's
// order, size and SHA-256, hands its data to put, and returns the bundle
// SHA-256 the last chunk declares once the data hashed so far matches it.
func receiveChunks(first *workerv0.UploadEvidenceChunk, recv func() (*workerv0.UploadEvidenceChunk, error), total uint64, put func([]byte) error) ([]byte, error) {
	whole := sha256.New()
	var got uint64
	for c := first; ; {
		data := c.GetData()
		if c.GetOffset() != got || len(data) > uploadChunkBytes || got+uint64(len(data)) > total {
			return nil, status.Error(codes.InvalidArgument, "controller: upload stream: chunk out of order or past the declared size")
		}
		if len(data) > 0 {
			sum := sha256.Sum256(data)
			if !bytes.Equal(sum[:], c.GetDataSha256()) {
				return nil, status.Errorf(codes.DataLoss, "controller: upload stream: chunk at %d fails its checksum", c.GetOffset())
			}
			if err := put(data); err != nil {
				return nil, err
			}
			got += uint64(len(data))
			whole.Write(data)
		}
		if final := c.GetBundleSha256(); len(final) > 0 {
			if got != total {
				return nil, status.Error(codes.InvalidArgument, "controller: upload stream: ended before the declared size")
			}
			if !bytes.Equal(whole.Sum(nil), final) {
				return nil, status.Error(codes.DataLoss, "controller: upload stream: bundle fails its checksum")
			}
			return final, nil
		}
		if len(data) == 0 {
			return nil, status.Error(codes.InvalidArgument, "controller: upload stream: empty chunk")
		}
		next, err := recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, status.Error(codes.InvalidArgument, "controller: upload stream: ended without the bundle checksum")
			}
			return nil, status.Errorf(codes.Unavailable, "controller: upload stream: %v", err)
		}
		c = next
	}
}

// resolveBundleURI turns a file:// upload into a bytes upload: the path
// must lie inside the shared upload directory (opened through os.Root, so
// neither ".." nor a symbolic link leaves it), name a regular file within
// the upload limit, and match bundle_sha256. The controller stores its
// own copy in the evidence directory; the worker removes the file once
// its upload is answered, so a retry after a lost answer still finds it.
func (m *Manager) resolveBundleURI(req *workerv0.UploadEvidenceRequest) (*workerv0.UploadEvidenceRequest, error) {
	m.mu.Lock()
	shared, maxUp := m.sharedUploadDir, m.maxUploadLocked()
	m.unlock()
	if shared == "" {
		return nil, status.Error(codes.FailedPrecondition, "uri payload rejected: the controller has no shared upload directory")
	}
	u, err := url.Parse(req.GetBundleUri())
	if err != nil || u.Scheme != "file" || (u.Host != "" && u.Host != "localhost") || u.RawQuery != "" || u.Fragment != "" {
		return nil, status.Error(codes.InvalidArgument, "controller: bundle_uri must be a file:// URI")
	}
	rel, err := filepath.Rel(shared, filepath.Clean(u.Path))
	if err != nil || !filepath.IsLocal(rel) {
		return nil, status.Error(codes.PermissionDenied, "controller: bundle_uri is outside the shared upload directory")
	}
	if len(req.GetBundleSha256()) != sha256.Size {
		return nil, status.Error(codes.InvalidArgument, "controller: bundle_uri needs bundle_sha256")
	}
	root, err := os.OpenRoot(shared)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "controller: shared upload directory: %v", err)
	}
	defer root.Close()
	st, err := root.Lstat(rel)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, status.Error(codes.NotFound, "controller: bundle_uri names no file")
	case err != nil:
		return nil, status.Error(codes.PermissionDenied, "controller: bundle_uri: "+sanitize(err))
	case !st.Mode().IsRegular():
		return nil, status.Error(codes.InvalidArgument, "controller: bundle_uri is not a regular file")
	case st.Size() > int64(maxUp):
		return nil, status.Errorf(codes.ResourceExhausted, "controller: evidence bundle is %d bytes, over the %d byte upload limit", st.Size(), maxUp)
	}
	f, err := root.Open(rel)
	if err != nil {
		return nil, status.Error(codes.PermissionDenied, "controller: bundle_uri: "+sanitize(err))
	}
	body, err := io.ReadAll(io.LimitReader(f, int64(maxUp)+1))
	_ = f.Close()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "controller: bundle_uri: %v", err)
	}
	if len(body) > maxUp {
		return nil, status.Errorf(codes.ResourceExhausted, "controller: evidence bundle is over the %d byte upload limit", maxUp)
	}
	sum := sha256.Sum256(body)
	if !bytes.Equal(sum[:], req.GetBundleSha256()) {
		return nil, status.Error(codes.DataLoss, "controller: bundle at bundle_uri fails its checksum")
	}
	out := &workerv0.UploadEvidenceRequest{
		RunId: req.GetRunId(), WorkerId: req.GetWorkerId(), FencingToken: req.GetFencingToken(),
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: body},
	}
	return out, nil
}

// sanitize keeps an error's last part, without the controller's paths.
func sanitize(err error) string {
	msg := err.Error()
	if i := strings.LastIndex(msg, ": "); i >= 0 {
		return msg[i+2:]
	}
	return msg
}

// CheckSharedUploadDir checks a --shared-upload-dir: an absolute path to
// an existing directory.
func CheckSharedUploadDir(dir string) error {
	if dir == "" {
		return nil
	}
	if !filepath.IsAbs(dir) {
		return fmt.Errorf("controller: --shared-upload-dir %q must be an absolute path (workers send absolute file:// URIs)", dir)
	}
	st, err := os.Stat(dir)
	if err != nil || !st.IsDir() {
		return fmt.Errorf("controller: --shared-upload-dir %q is not a directory", dir)
	}
	return nil
}
