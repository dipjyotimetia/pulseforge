package export

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
)

// RawColumns are the per-request output's columns, in CSV order: the
// request columns, then one <phase>_ms column per canonical phase
// (opmeta.Phases order), empty when the adapter did not report the phase.
var RawColumns = append([]string{"ts", "scenario", "step", "vu", "status", "error_class", "latency_ms", "bytes_sent", "bytes_recv", "worker"}, rawPhaseColumns...)

// rawPhaseColumns are the phase columns: blocked_ms, dns_ms, ... receiving_ms.
var rawPhaseColumns = func() []string {
	out := make([]string, len(opmeta.Phases))
	for i, p := range opmeta.Phases {
		out[i] = p + "_ms"
	}
	return out
}()

// rawFixed is the number of columns before the phase columns.
const rawFixed = 10

// RawRecord is one row of the per-request output.
type RawRecord struct {
	TS         time.Time
	Scenario   string
	Step       string
	VU         int64
	Status     string
	ErrorClass string
	LatencyMs  float64 // negative: the op has no latency
	BytesSent  int64
	BytesRecv  int64
	Worker     string
	// Phases are the op's canonical phase durations; extras are not
	// written. Only the phases set in Phases.Mask have a value.
	Phases opmeta.PhaseSet
}

// RawWriter streams per-request rows to a CSV or JSONL file off the hot path:
// Write never blocks; when the buffer is full the row is dropped and counted.
type RawWriter struct {
	ch      chan RawRecord
	done    chan struct{}
	f       *os.File
	sample  float64
	once    sync.Once
	closed  atomic.Bool
	mu      sync.RWMutex // guards ch against send-after-close
	dropped atomic.Uint64
	written atomic.Uint64
	err     error
}

// RawBuffer is the per-request channel capacity.
const RawBuffer = 1 << 16

// OpenRaw creates path; the format follows the extension (.csv, or .jsonl /
// .ndjson). sampleRate in (0,1] keeps that fraction of requests at random;
// 0 or 1 keeps all of them.
func OpenRaw(path string, sampleRate float64) (*RawWriter, error) {
	ext := strings.ToLower(filepath.Ext(path))
	jsonl := false
	switch ext {
	case ".csv":
	case ".jsonl", ".ndjson":
		jsonl = true
	default:
		return nil, fmt.Errorf("--out-requests %s: the file must end in .csv or .jsonl", path)
	}
	if sampleRate < 0 || sampleRate > 1 {
		return nil, fmt.Errorf("--sample-rate %g: must be between 0 and 1", sampleRate)
	}
	if sampleRate == 0 {
		sampleRate = 1
	}
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	w := &RawWriter{ch: make(chan RawRecord, RawBuffer), done: make(chan struct{}), f: f, sample: sampleRate}
	go w.loop(jsonl)
	return w, nil
}

// Write queues rec, or drops it when the writer is behind. It never blocks.
func (w *RawWriter) Write(rec RawRecord) {
	if w == nil {
		return
	}
	if w.sample < 1 && rand.Float64() >= w.sample {
		return
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed.Load() {
		w.dropped.Add(1)
		return
	}
	select {
	case w.ch <- rec:
	default:
		w.dropped.Add(1)
	}
}

// Dropped is how many rows were lost because the writer fell behind.
func (w *RawWriter) Dropped() uint64 {
	if w == nil {
		return 0
	}
	return w.dropped.Load()
}

// Written is how many rows reached the file.
func (w *RawWriter) Written() uint64 {
	if w == nil {
		return 0
	}
	return w.written.Load()
}

// Close drains the queue, flushes and closes the file.
func (w *RawWriter) Close() error {
	if w == nil {
		return nil
	}
	w.once.Do(func() {
		w.mu.Lock()
		w.closed.Store(true)
		close(w.ch)
		w.mu.Unlock()
		<-w.done
		if err := w.f.Close(); err != nil && w.err == nil {
			w.err = err
		}
	})
	return w.err
}

func (w *RawWriter) loop(jsonl bool) {
	defer close(w.done)
	bw := bufio.NewWriterSize(w.f, 64<<10)
	var cw *csv.Writer
	if !jsonl {
		cw = csv.NewWriter(bw)
		_ = cw.Write(RawColumns)
	}
	enc := json.NewEncoder(bw)
	enc.SetEscapeHTML(false)
	row := make([]string, len(RawColumns))
	for rec := range w.ch {
		var err error
		if jsonl {
			j := rawJSON{
				TS: rec.TS.UTC().Format(time.RFC3339Nano), Scenario: rec.Scenario, Step: rec.Step, VU: rec.VU,
				Status: rec.Status, ErrorClass: rec.ErrorClass, LatencyMs: latencyOrNil(rec.LatencyMs),
				BytesSent: rec.BytesSent, BytesRecv: rec.BytesRecv, Worker: rec.Worker,
			}
			var ms [opmeta.NumPhases]float64
			ptrs := [opmeta.NumPhases]**float64{&j.BlockedMs, &j.DNSMs, &j.ConnectMs, &j.TLSMs, &j.SendingMs, &j.WaitingMs, &j.ReceivingMs}
			for i := range opmeta.NumPhases {
				if rec.Phases.Has(i) {
					ms[i] = phaseMs(rec.Phases.Nanos[i])
					*ptrs[i] = &ms[i]
				}
			}
			err = enc.Encode(j)
		} else {
			row[0] = rec.TS.UTC().Format(time.RFC3339Nano)
			row[1] = rec.Scenario
			row[2] = rec.Step
			row[3] = strconv.FormatInt(rec.VU, 10)
			row[4] = rec.Status
			row[5] = rec.ErrorClass
			row[6] = ""
			if rec.LatencyMs >= 0 {
				row[6] = strconv.FormatFloat(rec.LatencyMs, 'f', 3, 64)
			}
			row[7] = strconv.FormatInt(rec.BytesSent, 10)
			row[8] = strconv.FormatInt(rec.BytesRecv, 10)
			row[9] = rec.Worker
			for i := range opmeta.NumPhases {
				row[rawFixed+i] = ""
				if rec.Phases.Has(i) {
					row[rawFixed+i] = strconv.FormatFloat(phaseMs(rec.Phases.Nanos[i]), 'f', 3, 64)
				}
			}
			err = cw.Write(row)
		}
		if err != nil && w.err == nil {
			w.err = err
		}
		w.written.Add(1)
	}
	if cw != nil {
		cw.Flush()
		if err := cw.Error(); err != nil && w.err == nil {
			w.err = err
		}
	}
	if err := bw.Flush(); err != nil && w.err == nil {
		w.err = err
	}
}

type rawJSON struct {
	TS         string   `json:"ts"`
	Scenario   string   `json:"scenario"`
	Step       string   `json:"step"`
	VU         int64    `json:"vu"`
	Status     string   `json:"status"`
	ErrorClass string   `json:"error_class"`
	LatencyMs  *float64 `json:"latency_ms"`
	BytesSent  int64    `json:"bytes_sent"`
	BytesRecv  int64    `json:"bytes_recv"`
	Worker     string   `json:"worker"`
	// Phase durations in ms; omitted when the adapter did not report them.
	BlockedMs   *float64 `json:"blocked_ms,omitempty"`
	DNSMs       *float64 `json:"dns_ms,omitempty"`
	ConnectMs   *float64 `json:"connect_ms,omitempty"`
	TLSMs       *float64 `json:"tls_ms,omitempty"`
	SendingMs   *float64 `json:"sending_ms,omitempty"`
	WaitingMs   *float64 `json:"waiting_ms,omitempty"`
	ReceivingMs *float64 `json:"receiving_ms,omitempty"`
}

// phaseMs is a phase duration in milliseconds, rounded to the microsecond.
func phaseMs(nanos int64) float64 {
	return float64((max(nanos, 0)+500)/1000) / 1000
}

func latencyOrNil(ms float64) *float64 {
	if ms < 0 {
		return nil
	}
	v := float64(int64(ms*1000+0.5)) / 1000
	return &v
}
