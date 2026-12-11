package export

import (
	"runtime"
	"sync"
	"time"
)

// CPUSampler reports process CPU utilisation between successive calls, as
// a fraction of all cores (0..1). Where process CPU time is not available
// (non-unix builds) it reports 0.
type CPUSampler struct {
	mu       sync.Mutex
	lastCPU  time.Duration
	lastWall time.Time
	now      func() time.Time
	cpu      func() (time.Duration, bool)
	cores    int
}

// NewCPUSampler starts measuring from now.
func NewCPUSampler() *CPUSampler {
	s := &CPUSampler{now: time.Now, cpu: processCPU, cores: runtime.NumCPU()}
	s.lastWall = s.now()
	s.lastCPU, _ = s.cpu()
	return s
}

// Utilization is the CPU used since the previous call (or construction)
// divided by wall time and core count. It is 0 on the first call within a
// millisecond, or where CPU time cannot be read.
func (s *CPUSampler) Utilization() float64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cpu, ok := s.cpu()
	if !ok {
		return 0
	}
	wall := s.now()
	dw := wall.Sub(s.lastWall)
	dc := cpu - s.lastCPU
	if dw < time.Millisecond {
		return 0
	}
	s.lastWall, s.lastCPU = wall, cpu
	if dc <= 0 || s.cores <= 0 {
		return 0
	}
	u := float64(dc) / (float64(dw) * float64(s.cores))
	if u > 1 {
		u = 1
	}
	return u
}
