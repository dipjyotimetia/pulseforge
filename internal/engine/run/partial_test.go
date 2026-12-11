package run

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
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
	_, err := Execute(context.Background(), Config{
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
