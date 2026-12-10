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

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// storedEvidence is one accepted worker upload, kept for the finish merge.
type storedEvidence struct {
	counters   map[string]uint64
	files      []FileDigest
	histograms map[string]*hdr.Histogram
}

// maxBundleEntryBytes caps one decompressed zip member so a small upload
// cannot expand into an unbounded allocation on the controller.
const maxBundleEntryBytes = 256 << 20

// inspectBundle reads counters, latency histograms, and the plan digest from a
// worker zip. A payload that is not a zip has no counters and no files.
func inspectBundle(body []byte) (storedEvidence, error) {
	out := storedEvidence{counters: map[string]uint64{}, histograms: map[string]*hdr.Histogram{}}
	if len(body) < 4 || body[0] != 'P' || body[1] != 'K' {
		return out, nil
	}
	zr, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
	if err != nil {
		return storedEvidence{}, fmt.Errorf("zip: %w", err)
	}
	for _, f := range zr.File {
		if f.FileInfo().IsDir() {
			continue
		}
		base := filepath.Base(f.Name)
		isCounters := base == "counters.pb"
		isPlan := base == "plan.pb"
		isHist := strings.HasPrefix(f.Name, "histograms/") && strings.HasSuffix(base, ".pb") && !strings.Contains(strings.TrimPrefix(f.Name, "histograms/"), "/")
		if !isCounters && !isPlan && !isHist {
			continue
		}
		buf, err := readZipEntry(f)
		if err != nil {
			return storedEvidence{}, err
		}
		switch {
		case isCounters:
			var msg evidencev0.Counters
			if err := proto.Unmarshal(buf, &msg); err != nil {
				return storedEvidence{}, fmt.Errorf("counters.pb: %w", err)
			}
			if msg.GetValues() != nil {
				out.counters = msg.GetValues()
			}
		case isPlan:
			sum := sha256.Sum256(buf)
			out.files = append(out.files, FileDigest{Path: "plan.pb", Digest: hex.EncodeToString(sum[:])})
		case isHist:
			var msg evidencev0.Histogram
			if err := proto.Unmarshal(buf, &msg); err != nil {
				return storedEvidence{}, fmt.Errorf("%s: %w", f.Name, err)
			}
			h, err := iev.Decompress(msg.GetHdrCompressed())
			if err != nil {
				return storedEvidence{}, fmt.Errorf("%s: %w", f.Name, err)
			}
			series := msg.GetSeriesKey()
			if series == "" {
				series = strings.TrimSuffix(base, ".pb")
			}
			if !validSeries(series) {
				return storedEvidence{}, fmt.Errorf("invalid histogram series %q", series)
			}
			out.histograms[series] = h
		}
	}
	return out, nil
}

// validSeries matches the bundle writer's rule: a series key is one path element.
func validSeries(s string) bool {
	if s == "" || s == "." || s == ".." || len(s) > 255 {
		return false
	}
	return !strings.ContainsAny(s, "/\\\x00")
}

func readZipEntry(f *zip.File) ([]byte, error) {
	if f.UncompressedSize64 > maxBundleEntryBytes {
		return nil, fmt.Errorf("%s: entry too large", f.Name)
	}
	rc, err := f.Open()
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	buf, err := io.ReadAll(io.LimitReader(rc, maxBundleEntryBytes+1))
	if err != nil {
		return nil, err
	}
	if len(buf) > maxBundleEntryBytes {
		return nil, fmt.Errorf("%s: entry too large", f.Name)
	}
	return buf, nil
}

// MergeHistograms merges HDR histograms that share a series key. Inputs are
// not modified. Merging the raw distributions is the only correct way to get
// fleet-wide percentiles: averaging or summing per-worker percentiles is not.
func MergeHistograms(parts ...map[string]*hdr.Histogram) map[string]*hdr.Histogram {
	out := make(map[string]*hdr.Histogram)
	for _, part := range parts {
		for k, h := range part {
			if h == nil {
				continue
			}
			if dst, ok := out[k]; ok {
				dst.Merge(h)
				continue
			}
			out[k] = h.Clone()
		}
	}
	return out
}

// SeriesSummary is a merged latency series in nanoseconds.
type SeriesSummary struct {
	Count uint64 `json:"count"`
	Min   int64  `json:"min_nano"`
	P50   int64  `json:"p50_nano"`
	P90   int64  `json:"p90_nano"`
	P99   int64  `json:"p99_nano"`
	P999  int64  `json:"p999_nano"`
	Max   int64  `json:"max_nano"`
}

func summarize(h *hdr.Histogram) SeriesSummary {
	if h == nil || h.TotalCount() == 0 {
		return SeriesSummary{}
	}
	return SeriesSummary{
		Count: uint64(h.TotalCount()),
		Min:   h.Min(),
		P50:   iev.Percentile(h, 50),
		P90:   iev.Percentile(h, 90),
		P99:   iev.Percentile(h, 99),
		P999:  iev.Percentile(h, 99.9),
		Max:   h.Max(),
	}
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
	histParts := make([]map[string]*hdr.Histogram, 0, len(ids))
	for _, id := range ids {
		b := m.bundles[id]
		parts = append(parts, b.counters)
		fileParts = append(fileParts, b.files)
		histParts = append(histParts, b.histograms)
	}
	if _, err := MergeFiles(fileParts...); err != nil {
		return err
	}
	merged := MergeCounters(parts...)
	hists := MergeHistograms(histParts...)
	m.merged = merged
	m.mergedHists = hists
	if m.dir == "" || m.runID == "" {
		return nil
	}
	dir := filepath.Join(m.dir, m.runID, "merged")
	if err := os.MkdirAll(filepath.Join(dir, "histograms"), 0o755); err != nil {
		return err
	}
	raw, err := json.Marshal(merged)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "counters.json"), raw, 0o644); err != nil {
		return err
	}
	series := make([]string, 0, len(hists))
	for k := range hists {
		series = append(series, k)
	}
	sort.Strings(series)
	summary := make(map[string]SeriesSummary, len(hists))
	for _, k := range series {
		if !validSeries(k) {
			return fmt.Errorf("controller: invalid histogram series %q", k)
		}
		msg, err := iev.ToProto(k, hists[k])
		if err != nil {
			return err
		}
		b, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "histograms", k+".pb"), b, 0o644); err != nil {
			return err
		}
		summary[k] = summarize(hists[k])
	}
	raw, err = json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "latency.json"), raw, 0o644)
}

// MergedLatency summarizes the latency histograms merged by the last
// successful Finish, keyed by series.
func (m *Manager) MergedLatency() map[string]SeriesSummary {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]SeriesSummary, len(m.mergedHists))
	for k, h := range m.mergedHists {
		out[k] = summarize(h)
	}
	return out
}
