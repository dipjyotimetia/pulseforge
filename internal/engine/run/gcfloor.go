package run

import (
	"os"
	"runtime"
	"strings"

	"github.com/dipjyotimetia/typhon/internal/sysres"
)

// gcFloorBytes is the heap reserve a run holds so the garbage collector
// paces from a floor rather than from a small live heap. A run's live
// heap is small (sparse histograms, streamed data), while encoding each
// interval's histograms allocates tens of megabytes a second: with GOGC
// at 100 and a 12 MB heap, a worker collected about 2.5 times a second
// and its scheduler lag tail grew with the pauses and mark work. With the
// reserve the heap goal is at least twice it, so the collector runs about
// six times less often there; on a large heap it changes little.
const gcFloorBytes = 32 << 20

// gcFloorMinLimit is the smallest Go memory limit under which the
// reserve is held: the runtime counts it against the limit even though
// it is never written, so a small container keeps its whole limit.
const gcFloorMinLimit = 1 << 30

// holdGCFloor allocates the reserve and returns the func that lets it go.
// The slice is never written, so its pages are not touched and add no
// resident memory. Nothing is held when GOGC is set (the operator chose
// the pacing) or the memory limit is under gcFloorMinLimit.
func holdGCFloor() (release func()) {
	if strings.TrimSpace(os.Getenv("GOGC")) != "" {
		return func() {}
	}
	if lim, ok := sysres.MemoryLimit(); ok && lim < gcFloorMinLimit {
		return func() {}
	}
	reserve := make([]byte, gcFloorBytes)
	return func() { runtime.KeepAlive(reserve) }
}
