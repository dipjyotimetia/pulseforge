package bundle

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
)

func TestWriteRejectsBadMembers(t *testing.T) {
	h := hdr.New(1, 1e9, 3)
	tests := []struct {
		name string
		f    Files
		want string
	}{
		{"nil histogram", Files{Histograms: map[string]*hdr.Histogram{"op": nil}}, `bundle: nil histogram "op"`},
		{"series with slash", Files{Histograms: map[string]*hdr.Histogram{"a/b": h}}, `bundle: invalid histogram series "a/b"`},
		{"series with backslash", Files{Histograms: map[string]*hdr.Histogram{`a\b`: h}}, "bundle: invalid histogram series"},
		{"dot series", Files{Histograms: map[string]*hdr.Histogram{"..": h}}, "bundle: invalid histogram series"},
		{"nil interval", Files{Intervals: []*evidencev0.IntervalSnapshot{nil}}, "bundle: nil interval snapshot"},
		{"total without interval", Files{
			Counters:  map[string]uint64{"x": 1},
			Intervals: []*evidencev0.IntervalSnapshot{{}},
		}, "bundle: counter x interval sum 0 != total 1"},
		{"interval without total", Files{
			Intervals: []*evidencev0.IntervalSnapshot{{Counters: &evidencev0.Counters{Values: map[string]uint64{"y": 2}}}},
		}, "bundle: counter y interval sum 2 != total 0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parent := t.TempDir()
			dir := filepath.Join(parent, "out")
			err := Write(dir, tt.f)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want %q", err, tt.want)
			}
			if entries, _ := os.ReadDir(parent); len(entries) != 0 {
				t.Fatalf("left %d entries behind", len(entries))
			}
			tarPath := filepath.Join(parent, "out.tar.zst")
			if err := WriteTarZst(tarPath, tt.f); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("tar: got %v, want %q", err, tt.want)
			}
			if entries, _ := os.ReadDir(parent); len(entries) != 0 {
				t.Fatalf("tar left %d entries behind", len(entries))
			}
		})
	}
}

func TestPlanDigestHex(t *testing.T) {
	stamped := &planv0.Plan{Header: &planv0.Header{Name: "p", ContentDigest: []byte{0xab, 0xcd}}}
	if got, err := planDigestHex(stamped); err != nil || got != "abcd" {
		t.Fatalf("stamped: %q %v", got, err)
	}
	unstamped := &planv0.Plan{Header: &planv0.Header{Name: "p"}}
	want, err := canonical.Digest(unstamped)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := planDigestHex(unstamped); err != nil || got != hex.EncodeToString(want[:]) {
		t.Fatalf("unstamped: %q %v", got, err)
	}
	empty, _ := canonical.Digest(&planv0.Plan{})
	if got, err := planDigestHex(nil); err != nil || got != hex.EncodeToString(empty[:]) {
		t.Fatalf("nil: %q %v", got, err)
	}
}

func TestJSONLBytes(t *testing.T) {
	tests := []struct {
		in   []string
		want string
	}{
		{nil, ""},
		{[]string{"a"}, "a\n"},
		{[]string{"a\n", "b"}, "a\nb\n"},
		{[]string{""}, "\n"},
	}
	for _, tt := range tests {
		if got := string(jsonlBytes(tt.in)); got != tt.want {
			t.Errorf("jsonlBytes(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestReplaceable(t *testing.T) {
	root := t.TempDir()
	bundleDir := filepath.Join(root, "bundle")
	if err := os.MkdirAll(bundleDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bundleDir, "manifest.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, dir, want string
	}{
		{"missing", filepath.Join(root, "missing"), ""},
		{"empty manifest", bundleDir, "holds no evidence bundle"},
		{"plain file", filepath.Join(root, "file"), "exists and is not a directory"},
		{"foreign directory", root, "holds no evidence bundle"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := replaceable(tt.dir)
			if tt.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) || !strings.HasPrefix(err.Error(), "bundle: ") {
				t.Fatalf("got %v, want %q", err, tt.want)
			}
		})
	}
}
