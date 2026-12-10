package gate

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/dipjyotimetia/pulseforge/prototypes/echolib"
)

// Config controls the measurement harness.
type Config struct {
	RepoRoot   string
	ResultsDir string
	Runs       int
	Duration   time.Duration
	Workers    int
	Inflight   int
	Rates      []float64
	LoadFrac   float64
}

// Criterion records one ADR-018 gate comparison.
type Criterion struct {
	Name      string  `json:"name"`
	RustWins  bool    `json:"rust_wins"`
	GoValue   float64 `json:"go_value"`
	RustValue float64 `json:"rust_value"`
	Threshold string  `json:"threshold"`
}

// SidecarOverhead summarizes http vs sidecar delta.
type SidecarOverhead struct {
	GoP50AddedNs   int64  `json:"go_p50_added_ns"`
	GoP99AddedNs   int64  `json:"go_p99_added_ns"`
	RustP50AddedNs int64  `json:"rust_p50_added_ns"`
	RustP99AddedNs int64  `json:"rust_p99_added_ns"`
	Note           string `json:"note"`
}

// Decision is written to results/decision.json.
type Decision struct {
	EngineLanguage string          `json:"engine_language"`
	Confidence     string          `json:"confidence"`
	HostClass      string          `json:"host_class"`
	RustWins       int             `json:"rust_wins_count"`
	Criteria       []Criterion     `json:"criteria"`
	Sidecar        SidecarOverhead `json:"sidecar"`
	Summary        map[string]any  `json:"summary"`
	GeneratedAt    string          `json:"generated_at"`
}

// Run builds prototypes, benches, and returns a decision.
func Run(ctx context.Context, cfg Config) (Decision, error) {
	if cfg.Runs < 1 {
		cfg.Runs = 1
	}
	if cfg.Workers == 0 {
		cfg.Workers = 4
	}
	if cfg.Inflight == 0 {
		cfg.Inflight = 256
	}
	if len(cfg.Rates) == 0 {
		cfg.Rates = []float64{1000, 5000}
	}
	if cfg.LoadFrac == 0 {
		cfg.LoadFrac = 0.8
	}
	if cfg.Duration == 0 {
		cfg.Duration = 3 * time.Second
	}

	if err := os.MkdirAll(cfg.ResultsDir, 0o755); err != nil {
		return Decision{}, err
	}
	if err := buildBinaries(ctx, cfg.RepoRoot); err != nil {
		return Decision{}, err
	}

	cores := runtime.NumCPU()
	goBin := filepath.Join(cfg.RepoRoot, "prototypes", "bin", "pfproto-go")
	rustBin := filepath.Join(cfg.RepoRoot, "prototypes", "bin", "pfproto-rust")

	echo, url, err := echolib.StartHTTPEcho()
	if err != nil {
		return Decision{}, err
	}
	defer echo.Close()

	sockPath := filepath.Join(os.TempDir(), "pulseforge-gate-echo.sock")
	sockSrv, err := echolib.StartUnixEcho(sockPath)
	if err != nil {
		return Decision{}, err
	}
	defer sockSrv.Close()

	avg := func(lang, mode string, rate float64) (Report, error) {
		reports := make([]Report, 0, cfg.Runs)
		for i := 0; i < cfg.Runs; i++ {
			out := filepath.Join(cfg.ResultsDir, fmt.Sprintf("%s_%s_%.0f_run%d.json", lang, mode, rate, i))
			rep, err := execProto(ctx, lang, goBin, rustBin, mode, url, sockPath, rate, cfg, out)
			if err != nil {
				return Report{}, err
			}
			reports = append(reports, rep)
		}
		return averageReports(reports), nil
	}

	var goPeak, rustPeak Report
	for _, rate := range cfg.Rates {
		g, err := avg("go", "http", rate)
		if err != nil {
			return Decision{}, err
		}
		r, err := avg("rust", "http", rate)
		if err != nil {
			return Decision{}, err
		}
		if g.AchievedRate > goPeak.AchievedRate {
			goPeak = g
		}
		if r.AchievedRate > rustPeak.AchievedRate {
			rustPeak = r
		}
		_ = writeJSON(filepath.Join(cfg.ResultsDir, fmt.Sprintf("avg_go_http_%.0f.json", rate)), g)
		_ = writeJSON(filepath.Join(cfg.ResultsDir, fmt.Sprintf("avg_rust_http_%.0f.json", rate)), r)
	}

	lagRate := cfg.Rates[len(cfg.Rates)-1] * cfg.LoadFrac
	goLag, err := avg("go", "http", lagRate)
	if err != nil {
		return Decision{}, err
	}
	rustLag, err := avg("rust", "http", lagRate)
	if err != nil {
		return Decision{}, err
	}

	memInflight := cfg.Inflight
	if memInflight < 1024 {
		memInflight = 1024
	}
	memConclusive := memInflight >= 10000
	goMem, err := runOnce(ctx, goBin, protoArgs("http", url, "", 2000, cfg, memInflight))
	if err != nil {
		return Decision{}, err
	}
	rustMem, err := runOnce(ctx, rustBin, rustArgs("http", url, "", 2000, cfg, memInflight))
	if err != nil {
		return Decision{}, err
	}

	goHTTP, _ := avg("go", "http", 1000)
	goSide, _ := avg("go", "sidecar", 1000)
	rustHTTP, _ := avg("rust", "http", 1000)
	rustSide, _ := avg("rust", "sidecar", 1000)

	criteria := []Criterion{
		{
			Name:      "sustainable_ops_per_core",
			RustWins:  rustPeak.RatePerCore(cores) >= 1.25*goPeak.RatePerCore(cores),
			GoValue:   goPeak.RatePerCore(cores),
			RustValue: rustPeak.RatePerCore(cores),
			Threshold: "rust >= 1.25 * go",
		},
		{
			Name:      "scheduler_lag_p999_at_80pct_load",
			RustWins:  float64(rustLag.SchedulerLagP999Ns) <= 0.5*float64(goLag.SchedulerLagP999Ns),
			GoValue:   float64(goLag.SchedulerLagP999Ns),
			RustValue: float64(rustLag.SchedulerLagP999Ns),
			Threshold: "rust <= 0.5 * go",
		},
		{
			Name: "memory_rss_high_inflight_proxy",
			RustWins: memConclusive && goMem.MemoryRSSBytes > 0 && rustMem.MemoryRSSBytes > 0 &&
				float64(rustMem.MemoryRSSBytes) <= 0.6*float64(goMem.MemoryRSSBytes),
			GoValue:   float64(goMem.MemoryRSSBytes),
			RustValue: float64(rustMem.MemoryRSSBytes),
			Threshold: func() string {
				if memConclusive {
					return "rust <= 0.6 * go at high inflight"
				}
				return "inconclusive on smoke (inflight < 10k; not 100k sessions)"
			}(),
		},
	}

	wins := 0
	for _, c := range criteria {
		if c.RustWins {
			wins++
		}
	}
	engine := "go"
	if wins >= 2 {
		engine = "rust"
	}

	side := SidecarOverhead{
		GoP50AddedNs:   goSide.ArrivalLatP50Ns - goHTTP.ArrivalLatP50Ns,
		GoP99AddedNs:   goSide.ArrivalLatP99Ns - goHTTP.ArrivalLatP99Ns,
		RustP50AddedNs: rustSide.ArrivalLatP50Ns - rustHTTP.ArrivalLatP50Ns,
		RustP99AddedNs: rustSide.ArrivalLatP99Ns - rustHTTP.ArrivalLatP99Ns,
		Note:           "smoke comparison at 1k ops/s; formal gate uses 1k/10k/50k on dedicated 8-vCPU hosts",
	}

	decision := Decision{
		EngineLanguage: engine,
		Confidence:     "provisional_smoke_ci_vm",
		HostClass:      hostClass(),
		RustWins:       wins,
		Criteria:       criteria,
		Sidecar:        side,
		Summary: map[string]any{
			"go_peak_achieved_rate":   goPeak.AchievedRate,
			"rust_peak_achieved_rate": rustPeak.AchievedRate,
			"cpu_cores":               cores,
			"runs_per_point":          cfg.Runs,
			"rates_ops":               cfg.Rates,
			"lag_compare_rate":        lagRate,
		},
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
	}

	if err := writeJSON(filepath.Join(cfg.ResultsDir, "decision.json"), decision); err != nil {
		return Decision{}, err
	}
	return decision, nil
}

func hostClass() string {
	data, _ := os.ReadFile("/proc/cpuinfo")
	lines := strings.Count(string(data), "processor")
	return fmt.Sprintf("cloud_ci_vm linux amd64 cores=%d (SPEC-07 formal: 2x 8-vCPU dedicated, pinned)", lines)
}

func buildBinaries(ctx context.Context, root string) error {
	goBuild := exec.CommandContext(ctx, "go", "build", "-o", filepath.Join(root, "prototypes", "bin", "pfproto-go"), "./prototypes/go/cmd/pfproto")
	goBuild.Dir = root
	if out, err := goBuild.CombinedOutput(); err != nil {
		return fmt.Errorf("go build: %w: %s", err, out)
	}
	rustDir := filepath.Join(root, "prototypes", "rust")
	rustBuild := exec.CommandContext(ctx, "cargo", "build", "--release")
	rustBuild.Dir = rustDir
	if out, err := rustBuild.CombinedOutput(); err != nil {
		return fmt.Errorf("cargo build: %w: %s", err, out)
	}
	dst := filepath.Join(root, "prototypes", "bin", "pfproto-rust")
	src := filepath.Join(rustDir, "target", "release", "pfproto-rust")
	data, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	return os.WriteFile(dst, data, 0o755)
}

func execProto(ctx context.Context, lang, goBin, rustBin, mode, url, sock string, rate float64, cfg Config, jsonOut string) (Report, error) {
	var bin string
	var args []string
	if lang == "rust" {
		bin = rustBin
		args = rustArgs(mode, url, sock, rate, cfg, cfg.Inflight)
	} else {
		bin = goBin
		args = protoArgs(mode, url, sock, rate, cfg, cfg.Inflight)
	}
	args = append(args, "-json", jsonOut)
	rep, err := runOnce(ctx, bin, args)
	if err != nil {
		return Report{}, err
	}
	return rep, writeJSON(jsonOut, rep)
}

func protoArgs(mode, url, sock string, rate float64, cfg Config, inflight int) []string {
	args := []string{
		"-rate", fmt.Sprintf("%.0f", rate),
		"-duration", cfg.Duration.String(),
		"-workers", fmt.Sprintf("%d", cfg.Workers),
		"-mode", mode,
		"-arrival", "constant",
		"-inflight", fmt.Sprintf("%d", inflight),
		"-deadline", "50ms",
	}
	if mode == "sidecar" {
		args = append(args, "-socket", sock)
	} else {
		args = append(args, "-url", url)
	}
	return args
}

func rustArgs(mode, url, sock string, rate float64, cfg Config, inflight int) []string {
	return protoArgs(mode, url, sock, rate, cfg, inflight)
}

func runOnce(ctx context.Context, bin string, args []string) (Report, error) {
	cmd := exec.CommandContext(ctx, bin, args...)
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	if err := cmd.Run(); err != nil {
		return Report{}, fmt.Errorf("%s %v: %w: %s", bin, args, err, buf.Bytes())
	}
	// Binary prints JSON to stdout.
	trim := bytes.TrimSpace(buf.Bytes())
	start := bytes.IndexByte(trim, '{')
	if start < 0 {
		return Report{}, fmt.Errorf("no json in output: %s", trim)
	}
	var rep Report
	if err := json.Unmarshal(trim[start:], &rep); err != nil {
		return Report{}, err
	}
	return rep, nil
}

func averageReports(in []Report) Report {
	if len(in) == 0 {
		return Report{}
	}
	out := in[0]
	for i := 1; i < len(in); i++ {
		r := in[i]
		out.TargetRate = mean(out.TargetRate, r.TargetRate)
		out.AchievedRate = mean(out.AchievedRate, r.AchievedRate)
		out.SchedulerLagP50Ns = int64(mean(float64(out.SchedulerLagP50Ns), float64(r.SchedulerLagP50Ns)))
		out.SchedulerLagP99Ns = int64(mean(float64(out.SchedulerLagP99Ns), float64(r.SchedulerLagP99Ns)))
		out.SchedulerLagP999Ns = int64(mean(float64(out.SchedulerLagP999Ns), float64(r.SchedulerLagP999Ns)))
		out.ArrivalLatP50Ns = int64(mean(float64(out.ArrivalLatP50Ns), float64(r.ArrivalLatP50Ns)))
		out.ArrivalLatP99Ns = int64(mean(float64(out.ArrivalLatP99Ns), float64(r.ArrivalLatP99Ns)))
		out.ArrivalLatP999Ns = int64(mean(float64(out.ArrivalLatP999Ns), float64(r.ArrivalLatP999Ns)))
		out.MemoryRSSBytes = uint64(mean(float64(out.MemoryRSSBytes), float64(r.MemoryRSSBytes)))
	}
	return out
}

func mean(a, b float64) float64 {
	return (a + b) / 2
}

func writeJSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}
