// Command genbundle writes conformance/evidence/sample_bundle with finalized digests.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
	"google.golang.org/protobuf/proto"
)

func main() {
	root := filepath.Clean(filepath.Join("conformance", "evidence", "sample_bundle"))
	if err := os.MkdirAll(filepath.Join(root, "histograms"), 0o755); err != nil {
		panic(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "intervals"), 0o755); err != nil {
		panic(err)
	}

	write(root, "plan.pb", []byte("pulseforge-sample-plan-v0"))
	writeJSON(root, "environment.json", map[string]any{
		"contract_version": "0.1.0",
		"hostname":         "sample-worker",
		"go_version":       "go1.23",
	})
	writeJSON(root, "shards.json", []any{
		map[string]any{"shard_id": "0", "worker_id": "worker-a"},
	})
	writeJSON(root, "adapters.json", []any{
		map[string]any{"name": "pulseforge-echo", "kind": "echo"},
	})
	write(root, "ambiguous.jsonl", []byte("{}\n"))
	write(root, "samples.jsonl", []byte(`{"op_id":1,"redacted":true}`+"\n"))

	planDigest, _, _ := iev.FileDigest(filepath.Join(root, "plan.pb"))

	h := iev.NewLatencyHistogram()
	_ = h.RecordValue(50_000)
	_ = h.RecordValue(120_000)
	_ = h.RecordValue(250_000)
	histProto, err := iev.ToProto("op.latency_nano", h)
	if err != nil {
		panic(err)
	}
	histBytes, _ := proto.Marshal(histProto)
	write(root, filepath.Join("histograms", "op.latency_nano.pb"), histBytes)

	counters := map[string]uint64{
		"ops.completed": 100,
		"ops.errors":    1,
	}
	intervalCounters := map[string]uint64{
		"ops.completed": 60,
		"ops.errors":    1,
	}
	interval2Counters := map[string]uint64{
		"ops.completed": 40,
	}
	snap1 := &evidencev0.IntervalSnapshot{
		StartUnixNano: 1_700_000_000_000_000_000,
		EndUnixNano:   1_700_000_001_000_000_000,
		Counters:      &evidencev0.Counters{Values: intervalCounters},
	}
	snap2 := &evidencev0.IntervalSnapshot{
		StartUnixNano: 1_700_000_001_000_000_000,
		EndUnixNano:   1_700_000_002_000_000_000,
		Counters:      &evidencev0.Counters{Values: interval2Counters},
	}
	b1, _ := proto.Marshal(snap1)
	b2, _ := proto.Marshal(snap2)
	write(root, filepath.Join("intervals", "000.pb"), b1)
	write(root, filepath.Join("intervals", "001.pb"), b2)

	journeys := &evidencev0.JourneyOutcomes{
		JourneysStarted: 10, JourneysCompleted: 9, JourneysFailed: 1,
	}
	jb, _ := proto.Marshal(journeys)
	write(root, "journeys.pb", jb)

	cb, _ := proto.Marshal(&evidencev0.Counters{Values: counters})
	write(root, "counters.pb", cb)

	p99 := float64(h.ValueAtPercentile(99))

	validity := []evidencev0.ValidityRecord{
		{Signal: "ops.completed", Observed: 100, Limit: 50, Comparison: "gte", Passed: true},
		{Signal: "ops.errors", Observed: 1, Limit: 5, Comparison: "lte", Passed: true},
	}
	objectives := []evidencev0.ObjectiveRecord{
		{ThresholdId: 1, MetricKey: "ops.completed", Statistic: "count", Observed: 100, Limit: 50, Comparison: "gte", Passed: true},
		{ThresholdId: 2, MetricKey: "op.latency_nano", Statistic: "p99", Observed: p99, Limit: 500_000, Comparison: "lte", Passed: p99 <= 500_000},
	}
	writeJSON(root, "validity.json", validity)
	writeJSON(root, "objectives.json", objectives)

	files := []string{
		"plan.pb", "environment.json", "shards.json", "adapters.json",
		"ambiguous.jsonl", "samples.jsonl", "counters.pb", "journeys.pb",
		"histograms/op.latency_nano.pb", "intervals/000.pb", "intervals/001.pb",
		"validity.json", "objectives.json",
	}
	type bundleFile struct {
		Path          string `json:"path"`
		MediaType     string `json:"media_type"`
		ContentDigest string `json:"content_digest"`
		SizeBytes     int64  `json:"size_bytes"`
	}
	var manifestFiles []bundleFile
	memberDigests := map[string][]byte{}
	for _, rel := range files {
		digest, size, err := iev.FileDigest(filepath.Join(root, rel))
		if err != nil {
			panic(err)
		}
		memberDigests[rel] = digest
		manifestFiles = append(manifestFiles, bundleFile{
			Path: rel, MediaType: "application/octet-stream",
			ContentDigest: iev.HexDigest(digest), SizeBytes: size,
		})
	}
	bundleDigest := iev.BundleDigest(memberDigests)
	manifest := map[string]any{
		"contract_version":           "0.1.0",
		"run_id":                     "sample-run-0001",
		"plan_content_digest":        iev.HexDigest(planDigest),
		"collection_start_unix_nano": snap1.StartUnixNano,
		"collection_end_unix_nano":   snap2.EndUnixNano,
		"worker_ids":                 []string{"worker-a"},
		"files":                      manifestFiles,
		"bundle_digest":              iev.HexDigest(bundleDigest),
	}
	data, _ := json.MarshalIndent(manifest, "", "  ")
	write(root, "manifest.json", data)
	fmt.Println("wrote", root)
}

func write(root, rel string, data []byte) {
	path := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		panic(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		panic(err)
	}
}

func writeJSON(root, rel string, v any) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		panic(err)
	}
	write(root, rel, append(b, '\n'))
}
