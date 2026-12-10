package run_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/engine/run"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
	"google.golang.org/protobuf/proto"
)

func TestOpenLoopDropAndIntendedLatency(t *testing.T) {
	plan := &planv0.Plan{
		Header: &planv0.Header{Name: "lag"},
		Scenarios: []*planv0.Scenario{{
			WorkloadModel:  "constant:400/s",
			OverloadPolicy: "Drop",
		}},
		Steps: []*planv0.Step{
			{Opcode: planv0.Opcode_PAUSE, TimeoutNano: int64(40 * time.Millisecond)},
			{Opcode: planv0.Opcode_END},
		},
		Metrics: []*planv0.MetricDef{{
			Scenario: "s",
			Step:     "pause",
			Measure:  "latency",
		}},
	}
	dir := filepath.Join(t.TempDir(), "evidence")
	summary, err := run.Execute(context.Background(), run.Config{
		Plan:          plan,
		Executors:     1,
		QueueCap:      1,
		MaxArrivals:   40,
		HardEnd:       180 * time.Millisecond,
		OutDir:        dir,
		AllowHighLoad: true,
		RunID:         "lag",
	})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Misses == 0 {
		t.Fatal("expected overload drops")
	}
	counters := readCounters(t, filepath.Join(dir, "counters.pb"))
	if counters["ops.scheduled"] <= counters["ops.completed"] {
		t.Fatalf("scheduled %d completed %d", counters["ops.scheduled"], counters["ops.completed"])
	}
	h := readHist(t, filepath.Join(dir, "histograms", "s.pause.latency.pb"))
	if h.Max() < int64(20*time.Millisecond) {
		t.Fatalf("latency max %d", h.Max())
	}
}

func readCounters(t *testing.T, path string) map[string]uint64 {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var msg evidencev0.Counters
	if err := proto.Unmarshal(body, &msg); err != nil {
		t.Fatal(err)
	}
	return msg.GetValues()
}

func readHist(t *testing.T, path string) *hdr.Histogram {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var msg evidencev0.Histogram
	if err := proto.Unmarshal(body, &msg); err != nil {
		t.Fatal(err)
	}
	h, err := iev.Decompress(msg.GetHdrCompressed())
	if err != nil {
		t.Fatal(err)
	}
	return h
}
