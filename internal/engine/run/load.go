package run

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// Bundle is what a comparison reads back from an evidence directory.
type Bundle struct {
	Report     verdict.Report
	Counters   map[string]uint64
	Histograms map[string]*hdr.Histogram
	// Duration is the run's send window (run.json send_window_nano), or
	// for bundles that predate it the collection window (start to end).
	Duration time.Duration
	// SendWindow is set when Duration is the send window; Collection is
	// the collection window (start to end) either way, so a comparison
	// with an older bundle can put both runs over the same kind of window.
	SendWindow bool
	Collection time.Duration
}

// LoadBundle reads an evidence directory's verdict, counters and run-total
// histograms.
func LoadBundle(dir string) (Bundle, error) {
	rep, err := LoadSummary(dir)
	if err != nil {
		return Bundle{}, err
	}
	b := Bundle{Report: rep, Counters: map[string]uint64{}, Histograms: map[string]*hdr.Histogram{}}
	raw, err := os.ReadFile(filepath.Join(dir, "counters.pb"))
	if err != nil {
		return Bundle{}, err
	}
	var c evidencev0.Counters
	if err := proto.Unmarshal(raw, &c); err != nil {
		return Bundle{}, fmt.Errorf("counters.pb: %w", err)
	}
	maps.Copy(b.Counters, c.GetValues())
	if raw, err := os.ReadFile(filepath.Join(dir, "run.json")); err == nil {
		var info struct {
			Start      int64 `json:"start_unix_nano"`
			End        int64 `json:"end_unix_nano"`
			SendWindow int64 `json:"send_window_nano"`
		}
		if json.Unmarshal(raw, &info) == nil {
			if info.End > info.Start {
				b.Collection = time.Duration(info.End - info.Start)
			}
			b.Duration = b.Collection
			if info.SendWindow > 0 {
				b.Duration, b.SendWindow = time.Duration(info.SendWindow), true
			}
		}
	}
	entries, err := os.ReadDir(filepath.Join(dir, "histograms"))
	if err != nil && !os.IsNotExist(err) {
		return Bundle{}, err
	}
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), ".pb")
		if !ok || e.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, "histograms", e.Name()))
		if err != nil {
			return Bundle{}, err
		}
		var msg evidencev0.Histogram
		if err := proto.Unmarshal(raw, &msg); err != nil {
			return Bundle{}, fmt.Errorf("%s: %w", e.Name(), err)
		}
		h, err := iev.Decompress(msg.GetHdrCompressed())
		if err != nil {
			return Bundle{}, fmt.Errorf("%s: %w", e.Name(), err)
		}
		b.Histograms[name] = h
	}
	return b, nil
}
