package run

import (
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/record"
)

// A retire token that races a hand-over must not strand the arrival: the
// idle executor that grow counted on takes the token, grow spawned none,
// and the only other executor is busy. The arrival must still start at
// once (M4).
func TestElasticPoolRetireRacingHandOver(t *testing.T) {
	for iter := range 500 {
		jobs := make(chan queuedArrival, 8)
		r := &runner{jobs: jobs}
		p := newExecutorPool(r, 1, 4)
		release := make(chan struct{})
		ran := make(chan struct{}, 8)
		busy := make(chan struct{})
		first := true
		p.run = func(_ *record.Recorder, _ queuedArrival) {
			if first {
				first = false
				close(busy)
				<-release // keep one executor busy for the whole iteration
				return
			}
			ran <- struct{}{}
		}
		// Two executors: one goes busy, the other waits idle.
		p.spawn()
		jobs <- queuedArrival{}
		<-busy
		p.spawn()
		for p.idle.Load() != 1 {
			time.Sleep(time.Microsecond)
		}
		// The reaper's token and a hand-over, at once.
		go func() {
			select {
			case p.retire <- struct{}{}:
			case <-time.After(time.Second):
			}
		}()
		jobs <- queuedArrival{}
		p.grow()
		select {
		case <-ran:
		case <-time.After(2 * time.Second):
			close(release)
			t.Fatalf("iteration %d: a queued arrival was stranded behind a busy executor (live %d, idle %d)", iter, p.live.Load(), p.idle.Load())
		}
		close(release)
		close(jobs)
		p.wg.Wait()
	}
}
