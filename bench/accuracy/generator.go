package accuracy

import (
	"context"
	"io"
	"net/http"
	"sync"
	"time"
)

// Generator schedules open-loop HTTP GETs at intended arrival times.
type Generator struct {
	URL      string
	Interval time.Duration
	Count    int
	Client   *http.Client

	// DropStalled omits latencies for requests scheduled during an active stall window (broken mode).
	DropStalled    bool
	stallBeginMono int64
	stallEndMono   int64
}

// Run executes the arrival process and returns arrival latencies in nanoseconds.
func (g *Generator) Run(ctx context.Context, startAt ...time.Time) ([]int64, error) {
	if g.Client == nil {
		g.Client = &http.Client{Timeout: 2 * time.Minute}
	}
	if g.Count <= 0 {
		g.Count = 50
	}
	if g.Interval <= 0 {
		g.Interval = 10 * time.Millisecond
	}

	var (
		mu  sync.Mutex
		lat []int64
		wg  sync.WaitGroup
	)
	start := time.Now()
	if len(startAt) > 0 && !startAt[0].IsZero() {
		start = startAt[0]
	}

	for i := 0; i < g.Count; i++ {
		intended := start.Add(time.Duration(i) * g.Interval)
		delay := time.Until(intended)
		if delay > 0 {
			select {
			case <-ctx.Done():
				// In-flight requests share ctx, so they end promptly;
				// wait for them so none outlives the call or races on lat.
				wg.Wait()
				return lat, ctx.Err()
			case <-time.After(delay):
			}
		}
		wg.Add(1)
		go func(intended time.Time, intendedMono int64) {
			defer wg.Done()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.URL, nil)
			if err != nil {
				return
			}
			resp, err := g.Client.Do(req)
			completed := time.Now()
			if err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if g.DropStalled && g.stallEndMono > g.stallBeginMono &&
				intendedMono >= g.stallBeginMono && intendedMono <= g.stallEndMono {
				return
			}
			arr := completed.Sub(intended).Nanoseconds()
			mu.Lock()
			lat = append(lat, arr)
			mu.Unlock()
		}(intended, intended.UnixNano())
	}
	wg.Wait()
	return lat, nil
}

// SetStallWindow marks the intended-time range omitted when DropStalled is set.
func (g *Generator) SetStallWindow(beginMono, endMono int64) {
	g.stallBeginMono = beginMono
	g.stallEndMono = endMono
}
