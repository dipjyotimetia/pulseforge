package bundle

import (
	"archive/tar"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	ce "github.com/dipjyotimetia/pulseforge/conformance/evidence"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"github.com/dipjyotimetia/pulseforge/internal/engine/record"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
	"github.com/klauspost/compress/zstd"
)

func TestWriteValidates(t *testing.T) {
	files, rep := tinyFiles(t)
	if rep.ExitCode != 0 {
		t.Fatalf("exit %d", rep.ExitCode)
	}
	dir := filepath.Join(t.TempDir(), "bundle")
	if err := Write(dir, files); err != nil {
		t.Fatal(err)
	}
	if err := ce.ValidateBundleDir(dir); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var man ce.ManifestJSON
	if err := json.Unmarshal(raw, &man); err != nil {
		t.Fatal(err)
	}
	if man.ContractVersion != "0.1.0" {
		t.Fatalf("contract %s", man.ContractVersion)
	}
	wantDigest, err := canonical.DigestHex(files.Plan)
	if err != nil {
		t.Fatal(err)
	}
	if man.PlanContentDigest != wantDigest {
		t.Fatalf("plan digest %s != %s", man.PlanContentDigest, wantDigest)
	}
	if len(man.Files) == 0 {
		t.Fatal("no files")
	}
	for i := range man.Files {
		if man.Files[i].Path == "manifest.json" {
			t.Fatal("manifest listed itself")
		}
		if man.Files[i].MediaType != "application/octet-stream" {
			t.Fatalf("media type %s", man.Files[i].MediaType)
		}
		if i > 0 && man.Files[i].Path < man.Files[i-1].Path {
			t.Fatal("files not sorted")
		}
	}

	stamped := files
	stamped.Plan = &planv0.Plan{
		Header:     &planv0.Header{ContentDigest: bytes.Repeat([]byte{0xab}, 32)},
		Metrics:    files.Plan.Metrics,
		Thresholds: files.Plan.Thresholds,
	}
	dir2 := filepath.Join(t.TempDir(), "stamped")
	if err := Write(dir2, stamped); err != nil {
		t.Fatal(err)
	}
	raw, err = os.ReadFile(filepath.Join(dir2, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &man); err != nil {
		t.Fatal(err)
	}
	want := hex.EncodeToString(bytes.Repeat([]byte{0xab}, 32))
	if man.PlanContentDigest != want {
		t.Fatalf("header digest %s", man.PlanContentDigest)
	}
}

func TestIntervalMismatchRejected(t *testing.T) {
	files, _ := tinyFiles(t)
	files.Intervals = []*evidencev0.IntervalSnapshot{{
		StartUnixNano: files.StartUnixNano,
		EndUnixNano:   files.EndUnixNano,
		Counters:      &evidencev0.Counters{Values: map[string]uint64{"browse.fetch.latency_nano": 1}},
	}}
	dir := filepath.Join(t.TempDir(), "bad")
	if err := Write(dir, files); err == nil {
		t.Fatal("expected interval sum error")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("dir left in place: %v", err)
	}
}

func TestForbiddenRejected(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "secret-bundle")
	err := Write(dir, Files{
		RunID:       "r",
		Environment: map[string]any{"token": "super-secret-value"},
		Forbidden:   []string{"super-secret-value"},
	})
	if err == nil {
		t.Fatal("expected forbidden error")
	}
	if _, statErr := os.Stat(dir); !os.IsNotExist(statErr) {
		t.Fatalf("dir left in place: %v", statErr)
	}

	tarPath := filepath.Join(t.TempDir(), "secret.tar.zst")
	err = WriteTarZst(tarPath, Files{
		RunID:       "r",
		Environment: map[string]any{"token": "super-secret-value"},
		Forbidden:   []string{"super-secret-value"},
	})
	if err == nil {
		t.Fatal("expected tar forbidden error")
	}
	if _, statErr := os.Stat(tarPath); !os.IsNotExist(statErr) {
		t.Fatalf("tar left in place: %v", statErr)
	}
}

func TestWriteTarZst(t *testing.T) {
	files, _ := tinyFiles(t)
	path := filepath.Join(t.TempDir(), "bundle.tar.zst")
	if err := WriteTarZst(path, files); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	magic := make([]byte, 4)
	if _, err := io.ReadFull(f, magic); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(magic, []byte{0x28, 0xB5, 0x2F, 0xFD}) {
		t.Fatalf("not a zstd frame: %x", magic)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	dec, err := zstd.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()
	tr := tar.NewReader(dec)
	found := false
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if hdr.Name == "manifest.json" {
			found = true
			var man ce.ManifestJSON
			if err := json.NewDecoder(tr).Decode(&man); err != nil {
				t.Fatal(err)
			}
			if man.ContractVersion != "0.1.0" || man.BundleDigest == "" {
				t.Fatalf("manifest %+v", man)
			}
		}
	}
	if !found {
		t.Fatal("tar missing manifest.json")
	}
}

func tinyFiles(t *testing.T) (Files, verdict.Report) {
	t.Helper()
	const (
		key = "browse.fetch.latency_nano"
		n   = 32
		lat = int64(5_000_000)
	)
	rec := record.New()
	for i := 0; i < n; i++ {
		rec.Observe(key, lat)
		rec.Add(key, 1)
	}
	h := rec.Histograms()[key]
	p99 := float64(iev.Percentile(h, 99))
	plan := &planv0.Plan{
		Header: &planv0.Header{ContractVersion: "0.1.0", Name: "tiny"},
		Metrics: []*planv0.MetricDef{{
			Scenario: "browse", Step: "fetch", Measure: "latency_nano",
		}},
		Thresholds: []*planv0.Threshold{
			{MetricId: 0, Statistic: "count", Comparison: "gte", Limit: 1},
			{MetricId: 0, Statistic: "p99", Comparison: "lte", Limit: p99},
		},
	}
	rep := verdict.Evaluate(verdict.Input{
		Plan:       plan,
		Counters:   rec.Counters(),
		Histograms: rec.Histograms(),
		Gates:      map[string]verdict.Gate{"missed_arrival": {Comparison: "lte", Limit: 0}},
	})
	files := Files{
		RunID:         "run-tiny",
		Plan:          plan,
		StartUnixNano: 1_700_000_000_000_000_000,
		EndUnixNano:   1_700_000_001_000_000_000,
		WorkerIDs:     []string{"w0"},
		Counters:      rec.Counters(),
		Histograms:    rec.Histograms(),
		Journeys:      &evidencev0.JourneyOutcomes{JourneysStarted: n, JourneysCompleted: n},
		Validity:      rep.Validity,
		Objectives:    rep.Objectives,
		Environment:   map[string]any{"hostname": "test"},
		Shards:        map[string]any{"count": 1},
		Adapters:      map[string]any{"echo": "builtin"},
		Samples:       []string{`{"op_id":1,"redacted":true}`},
		Ambiguous:     []string{"{}"},
	}
	return files, rep
}

// Writing over a directory that is not a bundle must not delete it; an
// earlier bundle or an empty directory is replaced.
func TestWriteRefusesForeignDirectory(t *testing.T) {
	files, _ := tinyFiles(t)
	project := t.TempDir()
	precious := filepath.Join(project, "main.go")
	if err := os.WriteFile(precious, []byte("package main"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := Write(project, files); err == nil {
		t.Fatal("wrote over a directory with no bundle in it")
	}
	if _, err := os.Stat(precious); err != nil {
		t.Fatalf("user file gone: %v", err)
	}

	dir := filepath.Join(t.TempDir(), "out")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := Write(dir, files); err != nil {
		t.Fatalf("empty dir: %v", err)
	}
	stale := filepath.Join(dir, "stale.txt")
	if err := os.WriteFile(stale, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := Write(dir, files); err == nil {
		t.Fatal("replaced unrelated file")
	}
	if err := os.Remove(stale); err != nil {
		t.Fatal(err)
	}
	if err := Write(dir, files); err != nil {
		t.Fatalf("over an old bundle: %v", err)
	}
	if err := ce.ValidateBundleDir(dir); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir(filepath.Dir(dir))
	if len(entries) != 1 {
		t.Fatalf("leftovers next to the bundle: %v", entries)
	}
	file := filepath.Join(t.TempDir(), "plain")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := Write(file, files); err == nil {
		t.Fatal("wrote over a plain file")
	}
}
