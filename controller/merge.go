package controller

import (
	"archive/tar"
	"bytes"
	"fmt"
	"io"
	"path"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/engine/bundle"
	"github.com/dipjyotimetia/pulseforge/engine/verdict"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
	"google.golang.org/protobuf/proto"
)

func mergeBundles(dir string, plan *planv0.Plan, runID string, parts [][]byte, partial bool) error {
	counters := map[string]uint64{}
	hists := map[string]*hdr.Histogram{}
	workers := make([]string, 0, len(parts))
	for i, part := range parts {
		workers = append(workers, fmt.Sprintf("worker-%d", i))
		tr := tar.NewReader(bytes.NewReader(part))
		for {
			hdrEnt, err := tr.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				return fmt.Errorf("controller: read bundle tar: %w", err)
			}
			body, err := io.ReadAll(tr)
			if err != nil {
				return err
			}
			name := path.Clean(hdrEnt.Name)
			switch {
			case name == "counters.pb":
				var msg evidencev0.Counters
				if err := proto.Unmarshal(body, &msg); err != nil {
					return err
				}
				for k, v := range msg.GetValues() {
					counters[k] += v
				}
			case len(name) > 12 && name[:11] == "histograms/" && name[len(name)-3:] == ".pb":
				var msg evidencev0.Histogram
				if err := proto.Unmarshal(body, &msg); err != nil {
					return err
				}
				h, err := iev.Decompress(msg.GetHdrCompressed())
				if err != nil {
					return err
				}
				key := msg.GetSeriesKey()
				if key == "" {
					key = path.Base(name)
					key = key[:len(key)-3]
				}
				if cur := hists[key]; cur == nil {
					hists[key] = h
				} else {
					cur.Merge(h)
				}
			}
		}
	}
	report := verdict.Evaluate(verdict.Input{
		Plan:       plan,
		Counters:   counters,
		Histograms: hists,
		Gates:      verdict.DefaultGates(),
	})
	env := map[string]any{"go": "distributed", "partial": partial}
	start := time.Now()
	return bundle.Write(dir, bundle.Files{
		RunID:         runID,
		Plan:          plan,
		StartUnixNano: start.UnixNano(),
		EndUnixNano:   start.Add(time.Millisecond).UnixNano(),
		WorkerIDs:     workers,
		Counters:      counters,
		Histograms:    hists,
		Validity:      report.Validity,
		Objectives:    report.Objectives,
		Environment:   env,
		Shards:        map[string]any{"uploads": len(parts), "partial": partial},
		Adapters:      map[string]any{"http": "builtin"},
	})
}
