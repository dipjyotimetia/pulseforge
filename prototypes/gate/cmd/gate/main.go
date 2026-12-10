package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/dipjyotimetia/pulseforge/prototypes/gate"
)

func main() {
	runs := flag.Int("runs", 3, "repeats per benchmark point (SPEC-07 formal: 5)")
	duration := flag.Duration("duration", 3*time.Second, "per-run duration")
	workers := flag.Int("workers", 4, "scheduler workers")
	inflight := flag.Int("inflight", 256, "max in-flight")
	smoke := flag.Bool("smoke", false, "CI smoke: 1 run, 2s duration, rates 1k only")
	flag.Parse()

	root, err := findRepoRoot()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	cfg := gate.Config{
		RepoRoot:   root,
		ResultsDir: filepath.Join(root, "prototypes", "gate", "results"),
		Runs:       *runs,
		Duration:   *duration,
		Workers:    *workers,
		Inflight:   *inflight,
		Rates:      []float64{1000, 5000},
		LoadFrac:   0.8,
	}
	if *smoke {
		cfg.Runs = 1
		cfg.Duration = 2 * time.Second
		cfg.Rates = []float64{1000, 5000}
	}

	decision, err := gate.Run(context.Background(), cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(decision)
}

func findRepoRoot() (string, error) {
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	dir := wd
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return "", fmt.Errorf("go.mod not found from %s", wd)
}
