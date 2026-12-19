// Package bundle writes an evidence directory or a zstd-compressed tar.
// Files land in a temporary directory and replace the destination only after
// digests are final and a forbidden-substring scan passes.
package bundle

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/dipjyotimetia/typhon/contracts"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"
)

const mediaType = "application/octet-stream"

// Files is the run output written into one evidence bundle.
type Files struct {
	RunID                      string
	Plan                       *planv0.Plan
	StartUnixNano, EndUnixNano int64
	WorkerIDs                  []string
	Counters                   map[string]uint64
	Intervals                  []*evidencev0.IntervalSnapshot
	// IntervalFiles are interval snapshots already on disk (one
	// serialized evidence.v0.IntervalSnapshot a file, as a run streams them
	// while it goes), oldest first. They come before Intervals and are
	// read one at a time, so a long run need not hold its snapshots in
	// memory.
	IntervalFiles []string
	Histograms    map[string]*hdr.Histogram
	// Encoded holds run-total histograms already encoded (from sparse
	// histograms), by series, written as they are. A series must not be
	// in both Histograms and Encoded.
	Encoded                       map[string]*evidencev0.Histogram
	Journeys                      *evidencev0.JourneyOutcomes
	Validity                      []evidencev0.ValidityRecord
	Objectives                    []evidencev0.ObjectiveRecord
	Environment, Shards, Adapters map[string]any
	Samples, Ambiguous            []string
	Forbidden                     []string
	// RunInfo adds fields to run.json, such as the verdict exit code.
	RunInfo map[string]any
}

type manifestJSON struct {
	ContractVersion         string       `json:"contract_version"`
	RunID                   string       `json:"run_id"`
	PlanContentDigest       string       `json:"plan_content_digest"`
	CollectionStartUnixNano int64        `json:"collection_start_unix_nano"`
	CollectionEndUnixNano   int64        `json:"collection_end_unix_nano"`
	WorkerIDs               []string     `json:"worker_ids"`
	Files                   []bundleFile `json:"files"`
	BundleDigest            string       `json:"bundle_digest"`
}

type bundleFile struct {
	Path          string `json:"path"`
	MediaType     string `json:"media_type"`
	ContentDigest string `json:"content_digest"`
	SizeBytes     int64  `json:"size_bytes"`
}

type writtenFile struct {
	path   string
	digest []byte
	size   int64
}

var protoMarshal = proto.MarshalOptions{Deterministic: true}

// Write creates dir atomically. If any file contains a Forbidden substring,
// Write returns an error and does not leave dir in place.
//
// An existing dir is replaced only when it is empty or is itself a bundle
// (its manifest matches the directory): pointing --out at a source tree must not delete
// it. The old bundle is moved aside and removed only after the new one is
// in place, so a failed rename leaves the old bundle where it was.
func Write(dir string, f Files) error {
	if err := replaceable(dir); err != nil {
		return err
	}
	parent := filepath.Dir(dir)
	tmp, err := stage(parent, f)
	if err != nil {
		return err
	}
	var aside string
	if _, err := os.Stat(dir); err == nil {
		aside = tmp + ".old"
		if err := os.Rename(dir, aside); err != nil {
			os.RemoveAll(tmp)
			return err
		}
	}
	if err := os.Rename(tmp, dir); err != nil {
		os.RemoveAll(tmp)
		if aside != "" {
			_ = os.Rename(aside, dir)
		}
		return err
	}
	if aside != "" {
		_ = os.RemoveAll(aside)
	}
	return nil
}

// replaceable reports an error when dir exists and holds something other
// than an earlier bundle.
func replaceable(dir string) error {
	info, err := os.Stat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("bundle: %s exists and is not a directory", dir)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(entries) > 0 && !Owned(dir) {
		return fmt.Errorf("bundle: %s is not empty and holds no evidence bundle; refusing to replace it", dir)
	}
	return nil
}

// WriteTarZst writes a zstd frame whose payload is a tar of the bundle,
// including manifest.json. Forbidden content is rejected and path is not created.
func WriteTarZst(path string, f Files) error {
	parent := filepath.Dir(path)
	tmp, err := stage(parent, f)
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)

	out, err := os.CreateTemp(parent, ".pf-bundle-*.tar.zst")
	if err != nil {
		return err
	}
	outName := out.Name()
	success := false
	defer func() {
		if !success {
			os.Remove(outName)
		}
	}()

	enc, err := zstd.NewWriter(out)
	if err != nil {
		out.Close()
		return err
	}
	terr := writeTar(enc, tmp)
	cerr := enc.Close()
	ferr := out.Close()
	if terr != nil {
		return terr
	}
	if cerr != nil {
		return cerr
	}
	if ferr != nil {
		return ferr
	}
	if err := os.Rename(outName, path); err != nil {
		return err
	}
	success = true
	return nil
}

func stage(parent string, f Files) (string, error) {
	if parent == "" {
		parent = "."
	}
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp(parent, ".pf-bundle-")
	if err != nil {
		return "", err
	}
	cleanup := true
	defer func() {
		if cleanup {
			os.RemoveAll(dir)
		}
	}()
	prepared, err := prepare(f)
	if err != nil {
		return "", err
	}
	if err := writeTree(dir, prepared); err != nil {
		return "", err
	}
	if err := scanForbidden(dir, f.Forbidden); err != nil {
		return "", err
	}
	cleanup = false
	return dir, nil
}

func prepare(f Files) (Files, error) {
	if f.Plan == nil {
		f.Plan = &planv0.Plan{}
	}
	if f.Counters == nil {
		f.Counters = map[string]uint64{}
	} else {
		f.Counters = copyU64(f.Counters)
	}
	if len(f.Intervals) == 0 && len(f.IntervalFiles) == 0 {
		f.Intervals = []*evidencev0.IntervalSnapshot{{
			StartUnixNano: f.StartUnixNano,
			EndUnixNano:   f.EndUnixNano,
			Counters:      &evidencev0.Counters{Values: copyU64(f.Counters)},
		}}
	}
	if err := intervalSumsMatch(f.Counters, f.IntervalFiles, f.Intervals); err != nil {
		return Files{}, err
	}
	if f.WorkerIDs == nil {
		f.WorkerIDs = []string{}
	}
	if f.Validity == nil {
		f.Validity = []evidencev0.ValidityRecord{}
	}
	if f.Objectives == nil {
		f.Objectives = []evidencev0.ObjectiveRecord{}
	}
	if f.Environment == nil {
		f.Environment = map[string]any{}
	}
	if f.Shards == nil {
		f.Shards = map[string]any{}
	}
	if f.Adapters == nil {
		f.Adapters = map[string]any{}
	}
	if f.Journeys == nil {
		f.Journeys = &evidencev0.JourneyOutcomes{}
	}
	if f.Histograms == nil {
		f.Histograms = map[string]*hdr.Histogram{}
	}
	return f, nil
}

// tree writes bundle members under root and records each one's digest
// and size for the manifest.
type tree struct {
	root  string
	files []writtenFile
}

func (t *tree) add(rel string, data []byte) error {
	sum := sha256.Sum256(data)
	digest := make([]byte, len(sum))
	copy(digest, sum[:])
	if err := writeDisk(t.root, rel, data); err != nil {
		return err
	}
	t.files = append(t.files, writtenFile{path: rel, digest: digest, size: int64(len(data))})
	return nil
}

func (t *tree) addProto(rel string, m proto.Message) error {
	b, err := protoMarshal.Marshal(m)
	if err != nil {
		return err
	}
	return t.add(rel, b)
}

func (t *tree) addJSON(rel string, v any) error {
	b, err := encodeJSON(v)
	if err != nil {
		return err
	}
	return t.add(rel, b)
}

func writeTree(root string, f Files) error {
	t := &tree{root: root}
	if err := t.addProto("plan.pb", f.Plan); err != nil {
		return err
	}
	if err := t.addDocuments(f); err != nil {
		return err
	}
	if err := t.addProto("counters.pb", &evidencev0.Counters{Values: f.Counters}); err != nil {
		return err
	}
	if err := t.addProto("journeys.pb", f.Journeys); err != nil {
		return err
	}
	if err := t.addHistograms(f.Histograms, f.Encoded); err != nil {
		return err
	}
	if err := t.addIntervals(f.IntervalFiles, f.Intervals); err != nil {
		return err
	}
	return t.writeManifest(f)
}

// addDocuments writes run.json, the JSON documents and the JSONL logs.
func (t *tree) addDocuments(f Files) error {
	runInfo := map[string]any{}
	maps.Copy(runInfo, f.RunInfo)
	runInfo["run_id"] = f.RunID
	runInfo["start_unix_nano"] = f.StartUnixNano
	runInfo["end_unix_nano"] = f.EndUnixNano
	if err := t.addJSON("run.json", runInfo); err != nil {
		return err
	}
	for _, item := range []struct {
		name string
		v    any
	}{
		{"environment.json", f.Environment},
		{"shards.json", f.Shards},
		{"adapters.json", f.Adapters},
		{"validity.json", f.Validity},
		{"objectives.json", f.Objectives},
	} {
		if err := t.addJSON(item.name, item.v); err != nil {
			return err
		}
	}
	if err := t.add("samples.jsonl", jsonlBytes(f.Samples)); err != nil {
		return err
	}
	return t.add("ambiguous.jsonl", jsonlBytes(f.Ambiguous))
}

// addHistograms writes one histograms/<series>.pb per series, in series
// order.
func (t *tree) addHistograms(hists map[string]*hdr.Histogram, encoded map[string]*evidencev0.Histogram) error {
	series := make([]string, 0, len(hists)+len(encoded))
	for k := range hists {
		series = append(series, k)
	}
	for k := range encoded {
		if _, dup := hists[k]; dup {
			return fmt.Errorf("bundle: histogram series %q given twice", k)
		}
		series = append(series, k)
	}
	slices.Sort(series)
	for _, k := range series {
		if stringsHasPath(k) {
			return fmt.Errorf("bundle: invalid histogram series %q", k)
		}
		msg := encoded[k]
		if h, ok := hists[k]; ok {
			if h == nil {
				return fmt.Errorf("bundle: nil histogram %q", k)
			}
			var err error
			if msg, err = iev.ToProto(k, h); err != nil {
				return err
			}
		} else if msg == nil {
			return fmt.Errorf("bundle: nil histogram %q", k)
		}
		if err := t.addProto("histograms/"+k+".pb", msg); err != nil {
			return err
		}
	}
	return nil
}

// addIntervals writes intervals/NNN.pb for each snapshot: those in files
// first, read one at a time, then those in memory.
func (t *tree) addIntervals(files []string, intervals []*evidencev0.IntervalSnapshot) error {
	n := 0
	err := eachFileInterval(files, func(snap *evidencev0.IntervalSnapshot) error {
		err := t.addProto(fmt.Sprintf("intervals/%03d.pb", n), snap)
		n++
		return err
	})
	if err != nil {
		return err
	}
	for i, snap := range intervals {
		if snap == nil {
			return fmt.Errorf("bundle: nil interval %d", i)
		}
		if err := t.addProto(fmt.Sprintf("intervals/%03d.pb", n), snap); err != nil {
			return err
		}
		n++
	}
	return nil
}

// eachFileInterval reads each interval snapshot file in turn and calls fn
// with it.
func eachFileInterval(files []string, fn func(*evidencev0.IntervalSnapshot) error) error {
	for _, path := range files {
		raw, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("bundle: interval snapshot: %w", err)
		}
		var snap evidencev0.IntervalSnapshot
		if err := proto.Unmarshal(raw, &snap); err != nil {
			return fmt.Errorf("bundle: interval snapshot %s: %w", path, err)
		}
		if err := fn(&snap); err != nil {
			return err
		}
	}
	return nil
}

// writeManifest writes manifest.json over every member added so far.
func (t *tree) writeManifest(f Files) error {
	planDigest, err := planDigestHex(f.Plan)
	if err != nil {
		return err
	}
	files := t.files
	slices.SortFunc(files, func(a, b writtenFile) int { return strings.Compare(a.path, b.path) })
	memberDigests := make(map[string][]byte, len(files))
	manifestFiles := make([]bundleFile, 0, len(files))
	for i := range files {
		memberDigests[files[i].path] = files[i].digest
		manifestFiles = append(manifestFiles, bundleFile{
			Path:          files[i].path,
			MediaType:     mediaType,
			ContentDigest: hex.EncodeToString(files[i].digest),
			SizeBytes:     files[i].size,
		})
	}
	manifest := manifestJSON{
		ContractVersion:         contracts.Version,
		RunID:                   f.RunID,
		PlanContentDigest:       planDigest,
		CollectionStartUnixNano: f.StartUnixNano,
		CollectionEndUnixNano:   f.EndUnixNano,
		WorkerIDs:               f.WorkerIDs,
		Files:                   manifestFiles,
		BundleDigest:            hex.EncodeToString(iev.BundleDigest(memberDigests)),
	}
	mb, err := encodeJSON(manifest)
	if err != nil {
		return err
	}
	return writeDisk(t.root, "manifest.json", mb)
}

func planDigestHex(p *planv0.Plan) (string, error) {
	if p == nil {
		p = &planv0.Plan{}
	}
	if h := p.GetHeader(); h != nil && len(h.GetContentDigest()) > 0 {
		return hex.EncodeToString(h.GetContentDigest()), nil
	}
	sum, err := canonical.Digest(p)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(sum[:]), nil
}

func intervalSumsMatch(totals map[string]uint64, files []string, intervals []*evidencev0.IntervalSnapshot) error {
	sum := map[string]uint64{}
	add := func(snap *evidencev0.IntervalSnapshot) error {
		if snap == nil {
			return fmt.Errorf("bundle: nil interval snapshot")
		}
		for k, v := range snap.GetCounters().GetValues() {
			if !iev.IntervalOnly(k) {
				sum[k] += v
			}
		}
		return nil
	}
	if err := eachFileInterval(files, add); err != nil {
		return err
	}
	for _, snap := range intervals {
		if err := add(snap); err != nil {
			return err
		}
	}
	for k, v := range totals {
		if iev.IntervalOnly(k) {
			continue
		}
		if sum[k] != v {
			return fmt.Errorf("bundle: counter %s interval sum %d != total %d", k, sum[k], v)
		}
	}
	for k, v := range sum {
		if totals[k] != v {
			return fmt.Errorf("bundle: counter %s interval sum %d != total %d", k, v, totals[k])
		}
	}
	return nil
}

func copyU64(m map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(m))
	maps.Copy(out, m)
	return out
}

func encodeJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func jsonlBytes(lines []string) []byte {
	if len(lines) == 0 {
		return []byte{}
	}
	var buf bytes.Buffer
	for _, line := range lines {
		buf.WriteString(line)
		if len(line) == 0 || line[len(line)-1] != '\n' {
			buf.WriteByte('\n')
		}
	}
	return buf.Bytes()
}

func writeDisk(root, rel string, data []byte) error {
	path := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

func stringsHasPath(series string) bool {
	if series == "" || series == "." || series == ".." {
		return true
	}
	for i := 0; i < len(series); i++ {
		if series[i] == '/' || series[i] == '\\' {
			return true
		}
	}
	return false
}

func scanForbidden(root string, forbidden []string) error {
	var needles [][]byte
	for _, s := range forbidden {
		if s != "" {
			needles = append(needles, []byte(s))
		}
	}
	if len(needles) == 0 {
		return nil
	}
	return filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, n := range needles {
			if bytes.Contains(b, n) {
				rel, _ := filepath.Rel(root, path)
				return fmt.Errorf("bundle: forbidden content in %s", filepath.ToSlash(rel))
			}
		}
		return nil
	})
}

func writeTar(w io.Writer, root string) error {
	tw := tar.NewWriter(w)
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		return addTarFile(tw, root, path, info)
	})
	if err != nil {
		tw.Close()
		return err
	}
	return tw.Close()
}

func addTarFile(tw *tar.Writer, root, path string, info os.FileInfo) error {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return err
	}
	hdr, err := tar.FileInfoHeader(info, "")
	if err != nil {
		return err
	}
	hdr.Name = filepath.ToSlash(rel)
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(tw, f)
	return err
}
