package scheduler

import (
	"bytes"
	"context"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/dipjyotimetia/pulseforge/internal/evidence"
	"github.com/dipjyotimetia/pulseforge/prototypes/go/internal/unixecho"
)

// Config drives an open-loop load generator.
type Config struct {
	Rate        float64
	Duration    time.Duration
	Workers     int
	MaxInflight int
	Arrival     string // constant|poisson
	Mode        string // http|sidecar
	URL         string
	Socket      string
	Deadline    time.Duration
}

// WorkerHistograms holds per-worker latency series.
type WorkerHistograms struct {
	SchedulerLag *hdr.Histogram
	ArrivalLat   *hdr.Histogram
}

// Report is JSON-serializable bench output.
type Report struct {
	Language           string  `json:"language"`
	Mode               string  `json:"mode"`
	Arrival            string  `json:"arrival"`
	TargetRate         float64 `json:"target_rate_ops"`
	AchievedRate       float64 `json:"achieved_rate_ops"`
	Workers            int     `json:"workers"`
	MaxInflight        int     `json:"max_inflight"`
	Attempted          uint64  `json:"attempted"`
	Completed          uint64  `json:"completed"`
	Dropped            uint64  `json:"dropped"`
	Cancelled          uint64  `json:"cancelled"`
	SchedulerLagP50Ns  int64   `json:"scheduler_lag_p50_ns"`
	SchedulerLagP99Ns  int64   `json:"scheduler_lag_p99_ns"`
	SchedulerLagP999Ns int64   `json:"scheduler_lag_p999_ns"`
	ArrivalLatP50Ns    int64   `json:"arrival_latency_p50_ns"`
	ArrivalLatP99Ns    int64   `json:"arrival_latency_p99_ns"`
	ArrivalLatP999Ns   int64   `json:"arrival_latency_p999_ns"`
	MemoryRSSBytes     uint64  `json:"memory_rss_bytes"`
	DurationMs         int64   `json:"duration_ms"`
}

type job struct {
	scheduled time.Time
	seq       uint64
}

// Run executes the scheduler until duration elapses.
func Run(ctx context.Context, cfg Config) (Report, error) {
	if cfg.Workers < 1 {
		cfg.Workers = 1
	}
	if cfg.MaxInflight < 1 {
		cfg.MaxInflight = cfg.Workers * 4
	}
	client := &http.Client{
		Transport: &http.Transport{
			MaxIdleConnsPerHost: cfg.MaxInflight + cfg.Workers,
			DisableCompression:  true,
			ForceAttemptHTTP2:   false,
		},
		Timeout: 30 * time.Second,
	}

	var (
		attempted, completed, dropped, cancelled uint64
		inFlight                                 int64
	)

	perWorker := make([]WorkerHistograms, cfg.Workers)
	for i := range perWorker {
		perWorker[i] = WorkerHistograms{
			SchedulerLag: evidence.NewLatencyHistogram(),
			ArrivalLat:   evidence.NewLatencyHistogram(),
		}
	}

	jobs := make(chan job, cfg.MaxInflight*2)
	var wg sync.WaitGroup
	runCtx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()

	for w := 0; w < cfg.Workers; w++ {
		wg.Add(1)
		workerID := w
		go func() {
			defer wg.Done()
			h := &perWorker[workerID]
			for {
				select {
				case <-runCtx.Done():
					return
				case j, ok := <-jobs:
					if !ok {
						return
					}
					started := time.Now()
					lagNs := started.Sub(j.scheduled).Nanoseconds()
					if lagNs < 0 {
						lagNs = 0
					}
					_ = h.SchedulerLag.RecordValue(lagNs)

					opCtx := runCtx
					var opCancel context.CancelFunc
					if cfg.Deadline > 0 {
						opCtx, opCancel = context.WithDeadline(runCtx, j.scheduled.Add(cfg.Deadline))
					}

					err := executeOp(opCtx, cfg, client)
					if opCancel != nil {
						opCancel()
					}
					finished := time.Now()
					atomic.AddInt64(&inFlight, -1)

					if err != nil {
						if opCtx.Err() != nil {
							atomic.AddUint64(&cancelled, 1)
						}
						continue
					}
					atomic.AddUint64(&completed, 1)
					latNs := finished.Sub(j.scheduled).Nanoseconds()
					if latNs < 0 {
						latNs = 0
					}
					_ = h.ArrivalLat.RecordValue(latNs)
				}
			}
		}()
	}

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	start := time.Now()
	deadline := start.Add(cfg.Duration)

	next := start
arrivals:
	for time.Now().Before(deadline) {
		select {
		case <-runCtx.Done():
			break arrivals
		default:
		}
		now := time.Now()
		if cfg.Arrival == "poisson" {
			if cfg.Rate <= 0 {
				break
			}
			u := rng.Float64()
			if u < 1e-12 {
				u = 1e-12
			}
			interval := time.Duration(float64(time.Second) * (-math.Log(u) / cfg.Rate))
			next = next.Add(interval)
		} else {
			if cfg.Rate <= 0 {
				break
			}
			next = next.Add(time.Duration(float64(time.Second) / cfg.Rate))
		}
		if next.After(deadline) {
			break
		}
		sleep := next.Sub(now)
		if sleep > 0 {
			timer := time.NewTimer(sleep)
			select {
			case <-runCtx.Done():
				timer.Stop()
				break arrivals
			case <-timer.C:
			}
		}

		atomic.AddUint64(&attempted, 1)
		if atomic.LoadInt64(&inFlight) >= int64(cfg.MaxInflight) {
			atomic.AddUint64(&dropped, 1)
			continue
		}
		atomic.AddInt64(&inFlight, 1)
		select {
		case jobs <- job{scheduled: next, seq: attempted}:
		case <-runCtx.Done():
			atomic.AddInt64(&inFlight, -1)
		default:
			atomic.AddUint64(&dropped, 1)
			atomic.AddInt64(&inFlight, -1)
		}
	}

	close(jobs)
	wg.Wait()

	elapsed := time.Since(start)
	achieved := float64(completed) / elapsed.Seconds()

	lagH := evidence.NewLatencyHistogram()
	latH := evidence.NewLatencyHistogram()
	for _, wh := range perWorker {
		_ = lagH.Merge(wh.SchedulerLag)
		_ = latH.Merge(wh.ArrivalLat)
	}

	var mem uint64
	if st := readRSS(); st > 0 {
		mem = uint64(st)
	} else {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		mem = m.Alloc
	}

	return Report{
		Language:           "go",
		Mode:               cfg.Mode,
		Arrival:            cfg.Arrival,
		TargetRate:         cfg.Rate,
		AchievedRate:       achieved,
		Workers:            cfg.Workers,
		MaxInflight:        cfg.MaxInflight,
		Attempted:          attempted,
		Completed:          completed,
		Dropped:            dropped,
		Cancelled:          cancelled,
		SchedulerLagP50Ns:  lagH.ValueAtQuantile(50),
		SchedulerLagP99Ns:  lagH.ValueAtQuantile(99),
		SchedulerLagP999Ns: lagH.ValueAtQuantile(99.9),
		ArrivalLatP50Ns:    latH.ValueAtQuantile(50),
		ArrivalLatP99Ns:    latH.ValueAtQuantile(99),
		ArrivalLatP999Ns:   latH.ValueAtQuantile(99.9),
		MemoryRSSBytes:     mem,
		DurationMs:         elapsed.Milliseconds(),
	}, nil
}

func executeOp(ctx context.Context, cfg Config, client *http.Client) error {
	switch cfg.Mode {
	case "sidecar":
		done := make(chan error, 1)
		go func() { done <- unixecho.RoundTrip(cfg.Socket) }()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-done:
			return err
		}
	default:
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.URL, bytes.NewReader([]byte("x")))
		if err != nil {
			return err
		}
		req.Header.Set("Connection", "keep-alive")
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return nil
	}
}

func readRSS() int64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				v, _ := strconv.ParseInt(fields[1], 10, 64)
				return v * 1024
			}
		}
	}
	return 0
}
