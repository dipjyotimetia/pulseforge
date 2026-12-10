package controller

import (
	"archive/zip"
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/engine/bundle"
	"github.com/dipjyotimetia/pulseforge/engine/verdict"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// mergeEvidence sums uploaded worker bundles into evidence/<run>/merged.
// Zips that are not evidence bundles are skipped. No uploads is a no-op.
func (m *Manager) mergeEvidence() error {
	m.mergeMu.Lock()
	defer m.mergeMu.Unlock()
	m.mu.Lock()
	dir, runID, plan := m.dir, m.runID, m.plan
	m.mu.Unlock()
	if dir == "" || runID == "" {
		return nil
	}
	return writeMerged(dir, runID, plan)
}

func writeMerged(dir, runID string, plan *planv0.Plan) error {
	root := filepath.Join(dir, runID, "workers")
	entries, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("controller: read workers: %w", err)
	}
	counters := map[string]uint64{}
	hists := map[string]*hdr.Histogram{}
	journeys := &evidencev0.JourneyOutcomes{}
	var workers []string
	loaded := 0
	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		body, err := os.ReadFile(filepath.Join(root, ent.Name(), "bundle.bin"))
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return fmt.Errorf("controller: read bundle: %w", err)
		}
		ok, err := absorbZip(body, counters, hists, journeys)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		loaded++
		workers = append(workers, ent.Name())
	}
	if loaded == 0 {
		return nil
	}
	sort.Strings(workers)
	if plan == nil {
		plan = &planv0.Plan{}
	}
	report := verdict.Evaluate(verdict.Input{
		Plan:       plan,
		Counters:   counters,
		Histograms: hists,
	})
	dest := filepath.Join(dir, runID, "merged")
	if err := os.RemoveAll(dest); err != nil {
		return fmt.Errorf("controller: clear merged bundle: %w", err)
	}
	now := time.Now()
	if err := bundle.Write(dest, bundle.Files{
		RunID:         runID,
		Plan:          plan,
		StartUnixNano: now.Add(-time.Second).UnixNano(),
		EndUnixNano:   now.UnixNano(),
		WorkerIDs:     workers,
		Counters:      counters,
		Histograms:    hists,
		Journeys:      journeys,
		Validity:      report.Validity,
		Objectives:    report.Objectives,
		Environment:   map[string]any{"merged": true},
		Shards:        map[string]any{"workers": len(workers)},
		Adapters:      map[string]any{},
		Samples:       []string{},
		Ambiguous:     []string{},
	}); err != nil {
		return fmt.Errorf("controller: write merged bundle: %w", err)
	}
	return nil
}

// absorbZip merges one worker zip. ok is false when the zip has no counters file.
func absorbZip(body []byte, counters map[string]uint64, hists map[string]*hdr.Histogram, journeys *evidencev0.JourneyOutcomes) (bool, error) {
	zr, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
	if err != nil {
		return false, nil
	}
	found := false
	for _, f := range zr.File {
		name := filepath.ToSlash(f.Name)
		if strings.Contains(name, "..") {
			continue
		}
		switch {
		case name == "counters.pb":
			var msg evidencev0.Counters
			if err := readProto(f, &msg); err != nil {
				return false, fmt.Errorf("controller: counters: %w", err)
			}
			for k, v := range msg.GetValues() {
				counters[k] += v
			}
			found = true
		case name == "journeys.pb":
			var msg evidencev0.JourneyOutcomes
			if err := readProto(f, &msg); err != nil {
				return false, fmt.Errorf("controller: journeys: %w", err)
			}
			journeys.JourneysStarted += msg.GetJourneysStarted()
			journeys.JourneysCompleted += msg.GetJourneysCompleted()
			journeys.JourneysFailed += msg.GetJourneysFailed()
			journeys.JourneysAborted += msg.GetJourneysAborted()
		case strings.HasPrefix(name, "histograms/") && strings.HasSuffix(name, ".pb"):
			var msg evidencev0.Histogram
			if err := readProto(f, &msg); err != nil {
				return false, fmt.Errorf("controller: histogram: %w", err)
			}
			series := msg.GetSeriesKey()
			if series == "" {
				series = strings.TrimSuffix(strings.TrimPrefix(name, "histograms/"), ".pb")
			}
			h, err := iev.Decompress(msg.GetHdrCompressed())
			if err != nil {
				return false, fmt.Errorf("controller: histogram %s: %w", series, err)
			}
			if prev := hists[series]; prev == nil {
				hists[series] = h
			} else {
				prev.Merge(h)
			}
		}
	}
	return found, nil
}

func readProto(f *zip.File, msg proto.Message) error {
	rc, err := f.Open()
	if err != nil {
		return err
	}
	defer rc.Close()
	body, err := io.ReadAll(rc)
	if err != nil {
		return err
	}
	return proto.Unmarshal(body, msg)
}
