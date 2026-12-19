package controller

import (
	"archive/zip"
	"bytes"
	"fmt"
	"runtime"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

func heapInuse() int64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// An accepted upload keeps an index of its intervals, not the parsed
// snapshots: those stay in the bundle on disk until the merge. Holding
// them took ~500 bytes per interval histogram from upload to finish.
func TestUploadKeepsIntervalIndexOnly(t *testing.T) {
	const intervals, series = 120, 46
	h := iev.NewLatencyHistogram()
	for i := range 300 {
		_ = h.RecordValue(int64(1_000_000 + i*997_000))
	}
	var snaps []*evidencev0.IntervalSnapshot
	for i := range intervals {
		s := &evidencev0.IntervalSnapshot{
			StartUnixNano: int64(i) * int64(time.Second), EndUnixNano: int64(i+1) * int64(time.Second),
			Counters: &evidencev0.Counters{Values: map[string]uint64{"ops.total": 300}},
		}
		for k := range series {
			m, _ := iev.ToProto(fmt.Sprintf("s%02d.latency_nano", k), h)
			s.Histograms = append(s.Histograms, m)
		}
		snaps = append(snaps, s)
	}
	body := zipWithIntervals(t, map[string]uint64{"ops.total": 1}, snaps)
	snaps = nil

	// What the controller used to hold: every snapshot parsed.
	before := heapInuse()
	var parsed []*evidencev0.IntervalSnapshot
	for _, s := range mustSnapshots(t, body) {
		parsed = append(parsed, s)
	}
	old := heapInuse() - before
	runtime.KeepAlive(parsed)
	parsed = nil

	before = heapInuse()
	ev, err := inspectBundle(body)
	if err != nil {
		t.Fatal(err)
	}
	now := max(heapInuse()-before, 0)
	runtime.KeepAlive(ev)
	t.Logf("retained per bundle (%d intervals x %d series): parsed snapshots %d KB, index %d KB", intervals, series, old>>10, now>>10)
	if len(ev.intervals) != intervals {
		t.Fatalf("index has %d intervals", len(ev.intervals))
	}
	if now*10 > old {
		t.Fatalf("upload retains %d bytes; the parsed snapshots were %d", now, old)
	}
}

func mustSnapshots(t *testing.T, body []byte) []*evidencev0.IntervalSnapshot {
	t.Helper()
	zr := mustZip(t, body)
	var out []*evidencev0.IntervalSnapshot
	for _, f := range zr.File {
		if !isIntervalMember(f.Name) {
			continue
		}
		b, err := readZipEntry(f)
		if err != nil {
			t.Fatal(err)
		}
		var s evidencev0.IntervalSnapshot
		if err := proto.Unmarshal(b, &s); err != nil {
			t.Fatal(err)
		}
		out = append(out, &s)
	}
	return out
}

func mustZip(t *testing.T, body []byte) *zip.Reader {
	t.Helper()
	zr, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	return zr
}
