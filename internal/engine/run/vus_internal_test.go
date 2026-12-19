package run

import (
	"context"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// The schedule context is cancelled by a timer that can fire late; a user
// must not start another iteration in that gap, so the clock alone ends
// the schedule.
func TestScheduleEndedByClockBeforeContext(t *testing.T) {
	clock := port.NewSystem()
	live, cancel := context.WithCancel(context.Background())
	defer cancel()

	r := &runner{clock: clock, schedCtx: live, endMono: clock.Mono() - 1}
	if !r.scheduleEnded() {
		t.Fatal("end on the clock has passed but the live context kept the schedule open")
	}

	r.endMono = clock.Mono() + int64(time.Hour)
	if r.scheduleEnded() {
		t.Fatal("schedule reported ended an hour before its end")
	}

	done, stop := context.WithCancel(context.Background())
	stop()
	r.schedCtx = done
	if !r.scheduleEnded() {
		t.Fatal("a cancelled schedule context did not end the schedule")
	}
}
