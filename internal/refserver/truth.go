package refserver

import (
	"encoding/json"
	"os"
	"sync"
	"time"
)

// TruthRecord is one ground-truth service-time sample.
type TruthRecord struct {
	WallTime      time.Time `json:"wall_time"`
	Transport     string    `json:"transport"`
	Method        string    `json:"method,omitempty"`
	ServiceTimeNS int64     `json:"service_time_ns"`
	StatusCode    int       `json:"status_code,omitempty"`
	GRPCCode      string    `json:"grpc_code,omitempty"`
	RequestID     string    `json:"request_id,omitempty"`
}

type truthLog struct {
	mu   sync.Mutex
	ring []TruthRecord
	cap  int
	path string
	file *os.File
	enc  *json.Encoder
}

func newTruthLog(path string, ringCap int) (*truthLog, error) {
	t := &truthLog{cap: ringCap, path: path, ring: make([]TruthRecord, 0, ringCap)}
	if path != "" {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, err
		}
		t.file = f
		t.enc = json.NewEncoder(f)
	}
	return t, nil
}

func (t *truthLog) append(rec TruthRecord) {
	if rec.WallTime.IsZero() {
		rec.WallTime = time.Now().UTC()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.ring) < t.cap {
		t.ring = append(t.ring, rec)
	} else {
		copy(t.ring, t.ring[1:])
		t.ring[len(t.ring)-1] = rec
	}
	if t.enc != nil {
		_ = t.enc.Encode(rec)
	}
}

func (t *truthLog) query(limit int) []TruthRecord {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := len(t.ring)
	if limit <= 0 || limit > n {
		limit = n
	}
	out := make([]TruthRecord, limit)
	copy(out, t.ring[n-limit:])
	return out
}

func (t *truthLog) close() error {
	if t.file != nil {
		return t.file.Close()
	}
	return nil
}
