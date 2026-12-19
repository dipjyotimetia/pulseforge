package controller

import (
	"archive/zip"
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"google.golang.org/protobuf/proto"
)

// writeBundle writes snapshots as a bundle zip and returns its interval
// index as inspectBundle builds it.
func writeBundle(t *testing.T, dir, name string, snaps []*evidencev0.IntervalSnapshot) IntervalPart {
	t.Helper()
	body := zipWithIntervals(t, map[string]uint64{"ops.total": 1}, snaps)
	path := filepath.Join(dir, name+".zip")
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	ev, err := inspectBundle(body)
	if err != nil {
		t.Fatal(err)
	}
	return IntervalPart{Worker: name, bundle: path, refs: ev.intervals}
}

// Merging from bundles on disk, a window of buckets at a time, gives the
// same series as merging the snapshots in memory, whatever the window.
func TestMergeIntervalsFromDiskMatchesMemory(t *testing.T) {
	dir := t.TempDir()
	origin := time.Unix(1_700_000_000, 0)
	var mem, disk []IntervalPart
	for w := range 4 {
		snaps := workerSeries(t, origin.Add(time.Duration(w*230)*time.Millisecond), 12, uint64(10+w), time.Duration(w+1)*time.Millisecond)
		mem = append(mem, IntervalPart{Snapshots: snaps, Worker: fmt.Sprint(w)})
		disk = append(disk, writeBundle(t, dir, fmt.Sprint(w), snaps))
	}
	want, err := MergeIntervals(mem, origin.UnixNano())
	if err != nil {
		t.Fatal(err)
	}
	defer func(v int64) { intervalWindowBytes = v }(intervalWindowBytes)
	for _, window := range []int64{1, 2000, 1 << 30} {
		intervalWindowBytes = window
		got, err := MergeIntervals(disk, origin.UnixNano())
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) {
			t.Fatalf("window %d: %d buckets, want %d", window, len(got), len(want))
		}
		for i := range want {
			if !proto.Equal(got[i], want[i]) {
				t.Fatalf("window %d: bucket %d differs", window, i)
			}
		}
	}
}

// A bundle replaced on disk under the index is refused, not misread.
func TestMergeIntervalsRefusesChangedBundle(t *testing.T) {
	dir := t.TempDir()
	origin := time.Unix(1_700_000_000, 0)
	p := writeBundle(t, dir, "a", workerSeries(t, origin, 3, 1, time.Millisecond))
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	_, _ = zw.Create("counters.pb")
	_ = zw.Close()
	if err := os.WriteFile(p.bundle, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := MergeIntervals([]IntervalPart{p}, origin.UnixNano()); err == nil {
		t.Fatal("merged intervals from a bundle that no longer has them")
	}
}
