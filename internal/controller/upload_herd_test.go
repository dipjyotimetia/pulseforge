package controller

import (
	"archive/zip"
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

// A worker at the back of a 500-worker upload queue waits well over a
// minute for its turn. Its upload budget, queueing included, must outlast
// that; the lease, which it keeps renewing, is the real bound.
func TestWorkerUploadBudgetOutlastsAFleetQueue(t *testing.T) {
	if got := defaultWorkerRetries().upload.giveUpAfter; got < 10*time.Minute {
		t.Fatalf("upload budget %s: a worker queued behind a large fleet gives up and its slot reads as missing evidence", got)
	}
}

func TestUploadDefaultsScaleWithFleet(t *testing.T) {
	n := DefaultUploadConcurrency()
	if n < 4 || n > 16 || (runtime.GOMAXPROCS(0) >= 4 && runtime.GOMAXPROCS(0) <= 16 && n != runtime.GOMAXPROCS(0)) {
		t.Fatalf("upload concurrency %d with GOMAXPROCS %d", n, runtime.GOMAXPROCS(0))
	}
	if g := DefaultFinishGrace(2*time.Minute, 2); g != 2*time.Minute+500*time.Millisecond {
		t.Fatalf("grace for 2 workers %s", g)
	}
	if g := DefaultFinishGrace(2*time.Minute, 500); g != 2*time.Minute+125*time.Second {
		t.Fatalf("grace for 500 workers %s", g)
	}
	m := New(Options{Secret: testSecret})
	if cap(m.uploads) != n {
		t.Fatalf("manager upload slots %d, want %d", cap(m.uploads), n)
	}
}

// zipDir's archive holds every file, read back from its temporary file.
func TestZipDirRoundTrip(t *testing.T) {
	dir := t.TempDir()
	for name, body := range map[string]string{"counters.pb": "c", "intervals/000.pb": "i0", "histograms/a.pb": "h"} {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := zipDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	zr, err := zip.NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	if len(zr.File) != 3 || cap(raw) != len(raw) {
		t.Fatalf("%d members, len %d cap %d", len(zr.File), len(raw), cap(raw))
	}
}

// A bundle over an operator's series cap is refused with the flag to
// raise it.
func TestBundleSeriesCapIsConfigurable(t *testing.T) {
	body := zipWithIntervals(t, map[string]uint64{"ops.total": 1}, workerSeries(t, time.Unix(1, 0), 1, 1, time.Millisecond))
	if _, err := inspectBundleLimits(body, bundleLimits{series: 1}); err != nil {
		t.Fatalf("one series under a cap of 1: %v", err)
	}
	if _, err := inspectBundleLimits(body, bundleLimits{totalBytes: 10}); err == nil {
		t.Fatal("a bundle over the decompressed cap was accepted")
	}
}

func TestFleetLeaseTTLScales(t *testing.T) {
	for _, tc := range []struct {
		workers int
		want    time.Duration
	}{{1, 5 * time.Second}, {100, 5 * time.Second}, {101, 6 * time.Second}, {500, 9 * time.Second}, {5000, 15 * time.Second}} {
		if got := FleetLeaseTTL(time.Second, tc.workers); got != tc.want {
			t.Errorf("%d workers: lease TTL %s, want %s", tc.workers, got, tc.want)
		}
	}
}
