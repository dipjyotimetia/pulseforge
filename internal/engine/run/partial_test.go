package run

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// While a run is going, its interval snapshots are on disk beside the
// evidence directory, readable in the bundle's own format; once the run
// has written its bundle they are gone.
func TestRunStreamsIntervalsWhileRunning(t *testing.T) {
	plan := compileYAML(t, phasePlan)
	plan.GetHeader().HardEndUnixNano = int64(3 * time.Second)
	out := filepath.Join(t.TempDir(), "evidence")
	var seen atomic.Int64
	sum, err := Execute(context.Background(), Config{
		Plan:         plan,
		OutDir:       out,
		RunID:        "partial",
		Gates:        map[string]verdict.Gate{},
		NoProgress:   true,
		Interval:     500 * time.Millisecond,
		replacePorts: func(p map[string]port.AdapterPort) { p["http"] = &phaseAdapter{} },
		OnProgress: func(p Progress) {
			if p.Elapsed < 2*time.Second || seen.Load() > 0 {
				return
			}
			files, _ := filepath.Glob(filepath.Join(PartialDir(out), "intervals", "*.pb"))
			for _, f := range files {
				b, err := os.ReadFile(f)
				if err != nil {
					continue
				}
				var snap evidencev0.IntervalSnapshot
				if proto.Unmarshal(b, &snap) == nil && snap.GetEndUnixNano() > snap.GetStartUnixNano() {
					seen.Add(1)
				}
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if seen.Load() < 2 {
		t.Fatalf("%d interval snapshots on disk two seconds into the run, want at least 2", seen.Load())
	}
	if _, err := os.Stat(PartialDir(out)); !os.IsNotExist(err) {
		t.Fatalf("partial directory left after the run: %v", err)
	}
	if _, err := os.Stat(filepath.Join(out, "manifest.json")); err != nil {
		t.Fatal(err)
	}
	// The bundle's intervals were read back from the streamed files (the
	// run keeps none in memory): all of them, in order, summing to the
	// totals.
	ivs, err := iev.ReadIntervals(filepath.Join(out, "intervals"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(ivs) < 5 {
		t.Fatalf("%d intervals in the bundle, want one per 500 ms", len(ivs))
	}
	var ops uint64
	for i, iv := range ivs {
		ops += iv.Counters["ops.total"]
		if i > 0 && iv.Start.Before(ivs[i-1].End.Add(-time.Millisecond)) {
			t.Fatalf("interval %d starts before %d ends", i, i-1)
		}
	}
	if ops != sum.Counters["ops.total"] {
		t.Fatalf("intervals sum to %d ops, total %d", ops, sum.Counters["ops.total"])
	}
}

// A run whose partial directory cannot be written keeps its snapshots in
// memory and still writes them all.
func TestPartialWriteFailureKeepsIntervalsInMemory(t *testing.T) {
	plan := compileYAML(t, phasePlan)
	plan.GetHeader().HardEndUnixNano = int64(2 * time.Second)
	dir := t.TempDir()
	out := filepath.Join(dir, "evidence")
	// A file where the partial directory would go: every write fails.
	if err := os.WriteFile(PartialDir(out), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	sum, err := Execute(context.Background(), Config{
		Plan: plan, OutDir: out, RunID: "partial", Gates: map[string]verdict.Gate{}, NoProgress: true,
		Interval:     300 * time.Millisecond,
		replacePorts: func(p map[string]port.AdapterPort) { p["http"] = &phaseAdapter{} },
	})
	if err != nil {
		t.Fatal(err)
	}
	ivs, err := iev.ReadIntervals(filepath.Join(out, "intervals"), nil)
	if err != nil {
		t.Fatal(err)
	}
	var ops uint64
	for _, iv := range ivs {
		ops += iv.Counters["ops.total"]
	}
	if len(ivs) < 4 || ops != sum.Counters["ops.total"] {
		t.Fatalf("%d intervals with %d ops, total %d", len(ivs), ops, sum.Counters["ops.total"])
	}
}

// A partial directory an earlier, unfinished run left is kept as .prev.
func TestPartialWriterKeepsEarlierUnfinishedRun(t *testing.T) {
	out := filepath.Join(t.TempDir(), "evidence")
	old := filepath.Join(PartialDir(out), "intervals")
	if err := os.MkdirAll(old, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(old, "000.pb"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	p := newPartialWriter(out, nil)
	if _, err := os.Stat(filepath.Join(PartialDir(out)+".prev", "intervals", "000.pb")); err != nil {
		t.Fatalf("earlier partial not kept: %v", err)
	}
	p.add(&evidencev0.IntervalSnapshot{StartUnixNano: 1, EndUnixNano: 2})
	if _, err := os.Stat(filepath.Join(PartialDir(out), "intervals", "000.pb")); err != nil {
		t.Fatal(err)
	}
}
