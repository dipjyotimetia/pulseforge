package run

import (
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"golang.org/x/term"
)

// Progress is a live view of a running test, reported about once a second
// through Config.OnProgress and printed on the console.
type Progress struct {
	Elapsed, Total time.Duration
	// Requests and Errors are operations sent and failed so far.
	Requests, Errors uint64
	// Missed counts arrivals the generator could not send on time.
	Missed uint64
	// InFlight is journeys running now; VUs is closed-loop users active now.
	InFlight, VUs int64
	// WindowRequests and WindowErrors are operations completed in the last
	// window (about a second), and WindowP95 their p95 latency, from when
	// each op was due.
	WindowRequests, WindowErrors uint64
	Window                       time.Duration
	WindowP95                    time.Duration
	// WindowLatency is the window's latency as counts in iev.LiveBucket
	// buckets, for a fleet worker to send so the controller can merge
	// fleet percentiles. Set only on OnProgress, and nil when the window
	// had no ops. It is kept sparse as ops are observed, so taking it is a
	// map swap: no histogram copy or scan on the status goroutine, and no
	// work under the lock every op takes beyond the swap.
	WindowLatency map[int]uint64
	// StepLatency is the window's latency per step, by the step's plan
	// metric id, as counts in iev.LiveBucket buckets. Set only on
	// OnProgress with Config.LiveStepLatency, and nil when the window had
	// no ops of a step with a metric id.
	StepLatency map[uint32]map[int]uint64
}

// IntervalFor is the default evidence interval for a run of length hard:
// about 120 points across the run, at least 1s and at most 10s apart, so a
// short run still gets a usable time series. Past four hours the interval
// widens again so a run keeps at most maxIntervals of them: every interval
// stays in memory until the run ends, and a worker uploads them all, so a
// 24-hour run at 10s (8,640 intervals of every series) outgrew the upload
// limit and the controller's memory.
func IntervalFor(hard time.Duration) time.Duration {
	every := hard / 120
	switch {
	case every < time.Second:
		return time.Second
	case every > defaultInterval:
		every = max(defaultInterval, hard/maxIntervals)
		// Round up so the run still fits in maxIntervals.
		if r := every.Round(time.Second); r < every {
			every = r + time.Second
		} else {
			every = r
		}
		return every
	}
	return every.Round(time.Second)
}

// maxIntervals bounds the default interval count of one run.
const maxIntervals = 1440

// liveWindow is op latency since the last read, for the live p95. Two
// windows are kept: one read every second for OnProgress, one read when
// the console prints.
type liveWindow struct {
	mu   sync.Mutex
	hs   [2]*hdr.Histogram
	errs [2]uint64
	ops  [2]uint64
	// spare holds each window's other histogram: take swaps it in under
	// the lock and reads and resets the one taken out after releasing
	// it. Only the status goroutine takes windows, so spare needs no
	// lock.
	spare [2]*hdr.Histogram
	// win, when not nil (OnProgress is set), is the OnProgress window's
	// latency in live buckets (Progress.WindowLatency).
	win map[int]uint64
	// active journeys and active closed-loop users.
	inFlight, vus atomic.Int64
	// inFlightPeak and vusPeak are their high-water marks since the last
	// interval snapshot (sampleGauges resets them).
	inFlightPeak, vusPeak atomic.Int64
	// steps, when not nil (Config.LiveStepLatency), is the OnProgress
	// window's latency per step metric id, as sparse live-bucket counts:
	// at most a few hundred buckets per step, not an HDR histogram each.
	steps map[uint32]map[int]uint64
}

// enter adds one to a live gauge and raises its high-water mark.
func enter(gauge, peak *atomic.Int64) {
	raise(peak, gauge.Add(1))
}

// raise lifts peak to at least n.
func raise(peak *atomic.Int64, n int64) {
	for {
		cur := peak.Load()
		if n <= cur || peak.CompareAndSwap(cur, n) {
			return
		}
	}
}

// takePeak reads a gauge's high-water mark for the interval just ended
// and starts the next interval's at the gauge's current level. A journey
// that enters between reading the gauge and resetting the mark raised the
// old mark, not the new one: the second raise gives the new interval that
// unit back.
func takePeak(gauge, peak *atomic.Int64) uint64 {
	cur := gauge.Load()
	p := peak.Swap(cur)
	raise(peak, gauge.Load())
	return uint64(max(p, cur, 0))
}

const (
	winTick  = 0
	winPrint = 1
)

func newLiveWindow() *liveWindow {
	return &liveWindow{
		hs:    [2]*hdr.Histogram{iev.NewLatencyHistogram(), iev.NewLatencyHistogram()},
		spare: [2]*hdr.Histogram{iev.NewLatencyHistogram(), iev.NewLatencyHistogram()},
	}
}

func (l *liveWindow) observe(nanos int64, ok bool, metricID uint32) {
	if nanos < iev.LowestTrackableNano {
		nanos = iev.LowestTrackableNano
	} else if nanos > iev.HighestTrackableNano {
		nanos = iev.HighestTrackableNano
	}
	l.mu.Lock()
	if l.win != nil {
		l.win[iev.LiveBucket(nanos)]++
	}
	if l.steps != nil && metricID != 0 {
		b := l.steps[metricID]
		if b == nil {
			b = make(map[int]uint64)
			l.steps[metricID] = b
		}
		b[iev.LiveBucket(nanos)]++
	}
	for i := range l.hs {
		_ = l.hs[i].RecordValue(nanos)
		l.ops[i]++
		if !ok {
			l.errs[i]++
		}
	}
	l.mu.Unlock()
}

// take returns window i's op count, errors and p95, and resets it. Only
// the swap happens under the lock; the p95 is read, and the histogram
// reset, after it.
func (l *liveWindow) take(i int) (ops, errs uint64, p95 time.Duration) {
	next := l.spare[i]
	l.mu.Lock()
	h := l.hs[i]
	l.hs[i] = next
	ops, errs = l.ops[i], l.errs[i]
	l.ops[i], l.errs[i] = 0, 0
	l.mu.Unlock()
	if h.TotalCount() > 0 {
		p95 = time.Duration(h.ValueAtPercentile(95))
	}
	h.Reset()
	l.spare[i] = h
	return ops, errs, p95
}

// takeWindow returns the OnProgress window's live-bucket latency and
// starts a new one; nil when it is off or the window had no ops.
func (l *liveWindow) takeWindow() map[int]uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.win) == 0 {
		return nil
	}
	out := l.win
	l.win = make(map[int]uint64, len(out))
	return out
}

// takeSteps returns the per-step window and starts a new one; nil when
// per-step latency is off or no step had ops.
func (l *liveWindow) takeSteps() map[uint32]map[int]uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.steps) == 0 {
		return nil
	}
	out := l.steps
	l.steps = make(map[uint32]map[int]uint64, len(out))
	return out
}

// console prints the live progress line: one refreshed line on a
// terminal, a line every 5 seconds otherwise.
type console struct {
	w        io.Writer
	tty      bool
	every    time.Duration
	last     time.Time
	lastPrev time.Time
	width    int
}

func newConsole(w io.Writer, start time.Time) *console {
	if w == nil {
		return nil
	}
	c := &console{w: w, every: 5 * time.Second, last: start, lastPrev: start}
	if f, ok := w.(*os.File); ok && term.IsTerminal(int(f.Fd())) {
		c.tty = true
		c.every = time.Second
	}
	return c
}

// due reports whether a line should be printed at now.
func (c *console) due(now time.Time) bool {
	return c != nil && now.Sub(c.last) >= c.every-50*time.Millisecond
}

func (c *console) print(now time.Time, p Progress, final bool) {
	if c == nil {
		return
	}
	c.last = now
	line := progressLine(p)
	if c.tty {
		pad := ""
		if n := c.width - len(line); n > 0 {
			pad = strings.Repeat(" ", n)
		}
		c.width = len(line)
		end := ""
		if final {
			end = "\n"
		}
		fmt.Fprintf(c.w, "\r%s%s\x1b[K%s", line, pad, end)
		return
	}
	fmt.Fprintln(c.w, line)
}

// progressLine formats one progress line, such as
//
//	[ 0:12 / 0:40 ] 142.0 req/s | errors 12 (2.1%) | p95 108 ms | in-flight 14 | missed 0
func progressLine(p Progress) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[ %s / %s ]", clock(p.Elapsed), clock(p.Total))
	rps := 0.0
	if p.Window > 0 {
		rps = float64(p.WindowRequests) / p.Window.Seconds()
	}
	fmt.Fprintf(&b, " %.1f req/s", rps)
	pct := 0.0
	if p.Requests > 0 {
		pct = 100 * float64(p.Errors) / float64(p.Requests)
	}
	fmt.Fprintf(&b, " | errors %d (%.1f%%)", p.Errors, pct)
	if p.WindowP95 > 0 {
		fmt.Fprintf(&b, " | p95 %s", ms(p.WindowP95))
	} else {
		b.WriteString(" | p95 -")
	}
	fmt.Fprintf(&b, " | in-flight %d", p.InFlight)
	if p.VUs > 0 {
		fmt.Fprintf(&b, " | VUs %d", p.VUs)
	}
	fmt.Fprintf(&b, " | missed %d", p.Missed)
	return b.String()
}

func clock(d time.Duration) string {
	s := max(int(d.Round(time.Second)/time.Second), 0)
	if s >= 3600 {
		return fmt.Sprintf("%d:%02d:%02d", s/3600, s%3600/60, s%60)
	}
	return fmt.Sprintf("%d:%02d", s/60, s%60)
}

func ms(d time.Duration) string {
	v := float64(d) / 1e6
	switch {
	case v < 10:
		return fmt.Sprintf("%.2f ms", v)
	case v < 100:
		return fmt.Sprintf("%.1f ms", v)
	}
	return fmt.Sprintf("%.0f ms", v)
}
