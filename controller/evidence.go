package controller

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	"google.golang.org/protobuf/proto"
)

// storedEvidence is one accepted worker upload, kept for the finish merge.
type storedEvidence struct {
	counters map[string]uint64
	files    []FileDigest
}

// inspectBundle reads counters and the plan digest from a worker zip.
// A payload that is not a zip has no counters and no files.
func inspectBundle(body []byte) (map[string]uint64, []FileDigest, error) {
	if len(body) < 4 || body[0] != 'P' || body[1] != 'K' {
		return map[string]uint64{}, nil, nil
	}
	zr, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
	if err != nil {
		return nil, nil, fmt.Errorf("zip: %w", err)
	}
	counters := map[string]uint64{}
	var files []FileDigest
	for _, f := range zr.File {
		if f.FileInfo().IsDir() {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return nil, nil, err
		}
		buf, rerr := io.ReadAll(rc)
		_ = rc.Close()
		if rerr != nil {
			return nil, nil, rerr
		}
		base := filepath.Base(f.Name)
		if base == "counters.pb" || strings.HasSuffix(f.Name, "/counters.pb") {
			var msg evidencev0.Counters
			if err := proto.Unmarshal(buf, &msg); err != nil {
				return nil, nil, fmt.Errorf("counters.pb: %w", err)
			}
			if msg.GetValues() != nil {
				counters = msg.GetValues()
			}
			continue
		}
		if base == "plan.pb" {
			sum := sha256.Sum256(buf)
			files = append(files, FileDigest{Path: "plan.pb", Digest: hex.EncodeToString(sum[:])})
		}
	}
	return counters, files, nil
}

// mergeAndWriteLocked sums uploaded counters and rejects conflicting plan bytes.
// The caller holds m.mu. A positive expected worker count requires that many uploads.
func (m *Manager) mergeAndWriteLocked() error {
	if m.expected > 0 && len(m.bundles) < m.expected {
		return fmt.Errorf("controller: evidence missing: got %d want %d", len(m.bundles), m.expected)
	}
	ids := make([]string, 0, len(m.bundles))
	for id := range m.bundles {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	parts := make([]map[string]uint64, 0, len(ids))
	fileParts := make([][]FileDigest, 0, len(ids))
	for _, id := range ids {
		b := m.bundles[id]
		parts = append(parts, b.counters)
		fileParts = append(fileParts, b.files)
	}
	if _, err := MergeFiles(fileParts...); err != nil {
		return err
	}
	merged := MergeCounters(parts...)
	m.merged = merged
	if m.dir == "" || m.runID == "" {
		return nil
	}
	dir := filepath.Join(m.dir, m.runID, "merged")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	raw, err := json.Marshal(merged)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "counters.json"), raw, 0o644)
}
