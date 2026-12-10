package gate

// Report mirrors prototype JSON output from Go and Rust binaries.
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

func (r Report) RatePerCore(cores int) float64 {
	if cores < 1 {
		cores = 1
	}
	return r.AchievedRate / float64(cores)
}
