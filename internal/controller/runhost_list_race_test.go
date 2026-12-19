package controller

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// list sorts on finished, which drive writes under h.mu when a run ends:
// it must read it under the lock too (go test -race).
func TestHostListDoesNotRaceRunEnd(t *testing.T) {
	h := &Host{now: time.Now, runs: map[string]*hostedRun{}}
	for i := range 32 {
		id := fmt.Sprintf("r%02d", i)
		h.runs[id] = &hostedRun{id: id, mgr: &Manager{}, created: time.Unix(int64(i%4), 0)}
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for _, r := range h.runs {
			h.mu.Lock()
			r.finished = h.now()
			h.mu.Unlock()
		}
	})
	for range 50 {
		if got := len(h.list()); got != 32 {
			t.Fatalf("list has %d runs", got)
		}
	}
	wg.Wait()
	out := h.list()
	for i := 1; i < len(out); i++ {
		if out[i-1].created.Before(out[i].created) {
			t.Fatalf("finished runs not newest first at %d", i)
		}
	}
}
