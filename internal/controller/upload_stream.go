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

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// uploadChunkBytes is the most data one UploadEvidenceChunk carries.
const uploadChunkBytes = 4 << 20

// uploadEvidenceStream assembles a chunked upload (UploadEvidenceStream):
// every chunk in order with a matching SHA-256, the declared size within
// the upload limit, and the whole bundle's SHA-256 on the last chunk. The
// assembled bundle then goes through UploadEvidence unchanged, so a
// streamed bundle is checked, stored and answered exactly as a unary one.
func (m *Manager) uploadEvidenceStream(ctx context.Context, recv func() (*workerv0.UploadEvidenceChunk, error)) (*workerv0.UploadEvidenceResponse, error) {
	if _, err := m.authorizeCtx(ctx, ActionUpload); err != nil {
		return nil, err
	}
	m.mu.Lock()
	maxUp := m.maxUploadLocked()
	m.unlock()
	first, err := recv()
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "controller: upload stream: %v", err)
	}
	total := first.GetTotalSize()
	if total == 0 || total > uint64(maxUp) {
		return nil, status.Errorf(codes.ResourceExhausted, "controller: evidence bundle is %d bytes, outside 1 to the %d byte upload limit", total, maxUp)
	}
	buf := make([]byte, 0, total)
	whole := sha256.New()
	for c := first; ; {
		data := c.GetData()
		if c.GetOffset() != uint64(len(buf)) || len(data) > uploadChunkBytes || uint64(len(buf)+len(data)) > total {
			return nil, status.Error(codes.InvalidArgument, "controller: upload stream: chunk out of order or past the declared size")
		}
		if len(data) > 0 {
			sum := sha256.Sum256(data)
			if !bytes.Equal(sum[:], c.GetDataSha256()) {
				return nil, status.Errorf(codes.DataLoss, "controller: upload stream: chunk at %d fails its checksum", c.GetOffset())
			}
			buf = append(buf, data...)
			whole.Write(data)
		}
		if final := c.GetBundleSha256(); len(final) > 0 {
			if uint64(len(buf)) != total {
				return nil, status.Error(codes.InvalidArgument, "controller: upload stream: ended before the declared size")
			}
			if !bytes.Equal(whole.Sum(nil), final) {
				return nil, status.Error(codes.DataLoss, "controller: upload stream: bundle fails its checksum")
			}
			break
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
	return m.UploadEvidence(ctx, &workerv0.UploadEvidenceRequest{
		RunId:        first.GetRunId(),
		WorkerId:     first.GetWorkerId(),
		FencingToken: first.GetFencingToken(),
		Payload:      &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: buf},
	})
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
