package evidence

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// ManifestJSON is the on-disk manifest representation.
type ManifestJSON struct {
	ContractVersion         string           `json:"contract_version"`
	RunID                   string           `json:"run_id"`
	PlanContentDigest       string           `json:"plan_content_digest"`
	CollectionStartUnixNano int64            `json:"collection_start_unix_nano"`
	CollectionEndUnixNano   int64            `json:"collection_end_unix_nano"`
	WorkerIDs               []string         `json:"worker_ids"`
	Files                   []BundleFileJSON `json:"files"`
	BundleDigest            string           `json:"bundle_digest"`
}

type BundleFileJSON struct {
	Path          string `json:"path"`
	MediaType     string `json:"media_type"`
	ContentDigest string `json:"content_digest"`
	SizeBytes     int64  `json:"size_bytes"`
}

// ValidationError collects bundle validation failures.
type ValidationError struct {
	Reasons []string
}

func (e *ValidationError) Error() string {
	return strings.Join(e.Reasons, "; ")
}

func (e *ValidationError) add(msg string, args ...any) {
	e.Reasons = append(e.Reasons, fmt.Sprintf(msg, args...))
}

// ValidateBundleDir checks digests, counters, and re-derived verdicts.
func ValidateBundleDir(dir string) error {
	ve := &ValidationError{}

	manifestPath := filepath.Join(dir, "manifest.json")
	manifestBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		return err
	}
	var manifest ManifestJSON
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return err
	}
	if manifest.ContractVersion == "" {
		ve.add("missing contract_version")
	}

	memberDigests := make(map[string][]byte)
	for _, f := range manifest.Files {
		if f.Path == "manifest.json" {
			continue
		}
		fp := filepath.Join(dir, filepath.FromSlash(f.Path))
		digest, size, err := iev.FileDigest(fp)
		if err != nil {
			ve.add("read %s: %v", f.Path, err)
			continue
		}
		if size != f.SizeBytes {
			ve.add("size mismatch %s", f.Path)
		}
		expected, err := iev.ParseHexDigest(f.ContentDigest)
		if err != nil {
			ve.add("bad digest in manifest for %s", f.Path)
			continue
		}
		if string(digest) != string(expected) {
			ve.add("digest mismatch %s", f.Path)
		}
		memberDigests[f.Path] = digest
	}

	computedBundle := iev.BundleDigest(memberDigests)
	if manifest.BundleDigest != "" {
		expected, err := iev.ParseHexDigest(manifest.BundleDigest)
		if err != nil {
			ve.add("bad bundle_digest in manifest")
		} else if string(computedBundle) != string(expected) {
			ve.add("bundle_digest mismatch")
		}
	}

	counters, err := loadCounters(dir)
	if err != nil {
		ve.add("counters: %v", err)
	} else if err := checkCountersFromIntervals(dir, counters); err != nil {
		ve.add("%v", err)
	}

	validity, err := loadValidity(dir)
	if err != nil {
		ve.add("validity: %v", err)
	} else if err := rederviveValidity(dir, counters, validity); err != nil {
		ve.add("%v", err)
	}

	objectives, err := loadObjectives(dir)
	if err != nil {
		ve.add("objectives: %v", err)
	} else if err := rederiveObjectives(dir, counters, objectives); err != nil {
		ve.add("%v", err)
	}

	if len(ve.Reasons) > 0 {
		return ve
	}
	return nil
}

func loadCounters(dir string) (map[string]uint64, error) {
	pbPath := filepath.Join(dir, "counters.pb")
	if data, err := os.ReadFile(pbPath); err == nil {
		var c evidencev0.Counters
		if err := proto.Unmarshal(data, &c); err != nil {
			return nil, err
		}
		return c.Values, nil
	}
	jsonPath := filepath.Join(dir, "counters.json")
	data, err := os.ReadFile(jsonPath)
	if err != nil {
		return nil, err
	}
	var values map[string]uint64
	if err := json.Unmarshal(data, &values); err != nil {
		return nil, err
	}
	return values, nil
}

func checkCountersFromIntervals(dir string, totals map[string]uint64) error {
	intervalDir := filepath.Join(dir, "intervals")
	entries, err := os.ReadDir(intervalDir)
	if err != nil {
		return fmt.Errorf("intervals: %w", err)
	}
	agg := make(map[string]uint64)
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".pb") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(intervalDir, e.Name()))
		if err != nil {
			return err
		}
		var snap evidencev0.IntervalSnapshot
		if err := proto.Unmarshal(data, &snap); err != nil {
			return err
		}
		for k, v := range snap.GetCounters().GetValues() {
			if !iev.IntervalOnly(k) {
				agg[k] += v
			}
		}
	}
	for k, v := range agg {
		if totals[k] != v {
			return fmt.Errorf("counter %s interval sum %d != counters.pb %d", k, v, totals[k])
		}
	}
	return nil
}

func loadValidity(dir string) ([]evidencev0.ValidityRecord, error) {
	data, err := os.ReadFile(filepath.Join(dir, "validity.json"))
	if err != nil {
		return nil, err
	}
	var records []evidencev0.ValidityRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return nil, err
	}
	return records, nil
}

func loadObjectives(dir string) ([]evidencev0.ObjectiveRecord, error) {
	data, err := os.ReadFile(filepath.Join(dir, "objectives.json"))
	if err != nil {
		return nil, err
	}
	var records []evidencev0.ObjectiveRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return nil, err
	}
	return records, nil
}

func rederviveValidity(dir string, counters map[string]uint64, records []evidencev0.ValidityRecord) error {
	for i := range records {
		r := &records[i]
		observed, err := validityObserved(dir, r.Signal, counters)
		if err != nil {
			return err
		}
		if r.Observed != observed {
			return fmt.Errorf("validity %s observed %.4f != recomputed %.4f", r.Signal, r.Observed, observed)
		}
		pass := compare(r.Comparison, observed, r.Limit)
		if pass != r.Passed {
			return fmt.Errorf("validity %s passed %v != recomputed %v", r.Signal, r.Passed, pass)
		}
	}
	return nil
}

func validityObserved(dir, signal string, counters map[string]uint64) (float64, error) {
	switch signal {
	case "missed_arrival_rate":
		sched := counters["scheduled"]
		if sched == 0 {
			return 0, nil
		}
		return float64(counters["missed"]) / float64(sched), nil
	case "p99_scheduler_lag":
		h, err := loadHistogram(dir, "scheduler_lag_nano")
		if err != nil {
			if os.IsNotExist(err) {
				return 0, nil
			}
			return 0, err
		}
		return float64(iev.Percentile(h, 99)), nil
	case "adapter_backpressure_time_fraction":
		if elapsed := counters["credit_window_nano"]; elapsed > 0 {
			return float64(counters["credit_wait_nano"]) / float64(elapsed), nil
		}
		sched := counters["scheduled"]
		if sched == 0 {
			return 0, nil
		}
		return float64(counters["credit_starvation"]) / float64(sched), nil
	default:
		return float64(counters[signal]), nil
	}
}

func rederiveObjectives(dir string, counters map[string]uint64, records []evidencev0.ObjectiveRecord) error {
	for i := range records {
		r := &records[i]
		var observed float64
		switch r.Statistic {
		case "count":
			observed = float64(counters[r.MetricKey])
			if r.MetricKey == "checks" || strings.HasPrefix(r.MetricKey, "checks.") || (strings.HasPrefix(r.MetricKey, "window.") && strings.Contains(r.MetricKey, ".checks")) {
				observed = float64(counters[r.MetricKey+".total"])
			}
		case "rate":
			total := counters[r.MetricKey+".total"]
			if total == 0 {
				if r.Passed || r.Observed != 0 {
					return fmt.Errorf("empty check rate %s", r.MetricKey)
				}
				continue
			}
			observed = float64(counters[r.MetricKey+".pass"]) / float64(total)
		case "p99":
			h, err := loadHistogram(dir, r.MetricKey)
			if err != nil {
				return err
			}
			observed = float64(iev.Percentile(h, 99))
		default:
			return fmt.Errorf("unsupported statistic %s", r.Statistic)
		}
		if r.Observed != observed {
			return fmt.Errorf("objective %s observed %.4f != recomputed %.4f", r.MetricKey, r.Observed, observed)
		}
		pass := compare(r.Comparison, observed, r.Limit)
		if pass != r.Passed {
			return fmt.Errorf("objective %s passed %v != recomputed %v", r.MetricKey, r.Passed, pass)
		}
	}
	return nil
}

func loadHistogram(dir, seriesKey string) (*hdr.Histogram, error) {
	path := filepath.Join(dir, "histograms", seriesKey+".pb")
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var msg evidencev0.Histogram
	if err := proto.Unmarshal(data, &msg); err != nil {
		return nil, err
	}
	return iev.Decompress(msg.GetHdrCompressed())
}

func compare(op string, observed, limit float64) bool {
	switch op {
	case "lte":
		return observed <= limit
	case "lt":
		return observed < limit
	case "gte":
		return observed >= limit
	case "gt":
		return observed > limit
	default:
		return false
	}
}

// IsTampered reports whether validation failed due to digest or counter mismatch.
func IsTampered(err error) bool {
	ve, ok := errors.AsType[*ValidationError](err)
	if !ok {
		return false
	}
	for _, r := range ve.Reasons {
		if strings.Contains(r, "digest") || strings.Contains(r, "counter") {
			return true
		}
	}
	return false
}
