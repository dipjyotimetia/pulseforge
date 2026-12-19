package cli

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/controller"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
)

// profileCutWarnings lists a warning for each scenario of plan whose
// stages or user ramp last longer than the run. Fleet workers do not print
// these (each sees only its shard), so the command that coordinates the
// fleet does, once. byFlag says the run length came from --duration.
func profileCutWarnings(plan *planv0.Plan, byFlag bool) ([]string, error) {
	source := run.PlanRunLengthSource(plan)
	if byFlag {
		source = "--duration"
	}
	return run.ProfileWarnings(plan, run.PlanRunLength(plan, time.Now()), nil, source)
}

// warnProfileCuts prints profileCutWarnings to w.
func warnProfileCuts(w io.Writer, plan *planv0.Plan, byFlag bool) error {
	cuts, err := profileCutWarnings(plan, byFlag)
	if err != nil {
		return err
	}
	for _, c := range cuts {
		fmt.Fprintf(w, "warning: %s\n", c)
	}
	return nil
}

// applyDuration overrides the plan's hard end with d, as `run --duration`
// does. In a fleet every worker must apply the same override, since the
// plan digest covers the hard end: `local` passes --duration on to its
// workers and prints it in the remote command.
func applyDuration(plan *planv0.Plan, d time.Duration) {
	if d <= 0 || plan == nil {
		return
	}
	if plan.Header == nil {
		plan.Header = &planv0.Header{}
	}
	plan.Header.HardEndUnixNano = int64(d)
	plan.Header.ContentDigest = nil
}

// warnPlaintext prints a loud warning when the controller accepts
// connections from other machines without TLS: bearer tokens, commands and
// evidence then cross the network in the clear.
func warnPlaintext(w io.Writer, who, addr string) {
	fmt.Fprintf(w, "WARNING: %s listens on %s WITHOUT TLS. Join and worker tokens, commands and evidence cross the network in plaintext; anyone on the path can read them or replay a token. Pass --tls-cert and --tls-key (and --tls-client-ca for mutual TLS), or listen on a loopback address.\n", who, addr)
}

// checkLeaseTTL validates --lease-ttl; zero selects the default.
func checkLeaseTTL(ttl time.Duration) error {
	if ttl == 0 {
		return nil
	}
	return controller.CheckLeaseTTL(ttl, time.Second)
}

// fleetOutputs writes what `run` writes for a single run, for a fleet's
// merged evidence: a copy of it under out, the HTML report, and a history
// record. Failures are reported but do not change the verdict. As with
// `run`, out must be empty or new, or with force hold an earlier run's
// evidence, which the copy then replaces whole; callers check that with
// checkFleetOutDir before the run starts, and it is checked again here.
func fleetOutputs(errOut io.Writer, mgr *controller.Manager, plan *planv0.Plan, sum run.Summary, out string, force bool, htmlPath, histDir string, apdexT time.Duration) error {
	merged := mgr.MergedDir()
	if out != "" && merged != "" {
		if err := checkFleetOutDir(out, force); err != nil {
			return err
		}
		if err := replaceDir(merged, out); err != nil {
			return fmt.Errorf("--out: %w", err)
		}
		fmt.Fprintf(errOut, "merged evidence copied to %s\n", out)
	}
	if htmlPath != "" {
		if merged == "" {
			return errors.New("--html: the run has no merged evidence directory")
		}
		if err := writeHTMLReport(merged, htmlPath, apdexT); err != nil {
			return err
		}
	}
	if histDir != "" {
		if err := appendHistory(histDir, plan, sum); err != nil {
			fmt.Fprintf(errOut, "history: %v\n", err)
		}
	}
	return nil
}

// fleetSummary is the merged run as a run.Summary, for the readable
// summary and history.
func fleetSummary(mgr *controller.Manager, runID string) (run.Summary, bool) {
	rep, ok := mgr.Report()
	if !ok {
		return run.Summary{}, false
	}
	started, completed, failedJ, interrupted, span := mgr.MergedJourneys()
	return run.Summary{
		ExitCode:    rep.ExitCode,
		Report:      rep,
		Dispatched:  started,
		Completed:   completed,
		Failed:      failedJ,
		Interrupted: interrupted,
		Counters:    mgr.MergedCounters(),
		Histograms:  mgr.MergedHistograms(),
		// Rates read the send window, as a standalone run's do.
		Duration:         cmp.Or(mgr.MergedSendWindow(), span),
		CollectionWindow: mgr.MergedSendWindow() <= 0,
		// The evidence id, unique per run; runID (the plan name) is
		// shared by every run of the plan.
		RunID:     cmp.Or(mgr.EvidenceID(), runID),
		BundleDir: mgr.MergedDir(),
	}, true
}

// checkFleetOutDir is checkOutDir for a fleet's --out. Merged evidence has
// no manifest.json, so --force also recognizes a previous merged output.
func checkFleetOutDir(dir string, force bool) error {
	err := checkOutDir(dir, force)
	if err == nil || !force {
		return err
	}
	if fleetOutput(dir) {
		return nil
	}
	return err
}

// Merged output predates manifests. Require matching run identifiers and
// the merged layout before allowing replacement.
func fleetOutput(dir string) bool {
	var runID string
	for _, name := range []string{"fleet.json", "run.json"} {
		var meta struct {
			ID string `json:"run_id"`
		}
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || json.Unmarshal(b, &meta) != nil || meta.ID == "" || (runID != "" && meta.ID != runID) {
			return false
		}
		runID = meta.ID
	}
	return fs.WalkDir(os.DirFS(dir), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if name == "." || name == "histograms" || name == "intervals" {
				return nil
			}
			return fs.ErrInvalid
		}
		if !d.Type().IsRegular() {
			return fs.ErrInvalid
		}
		switch name {
		case "fleet.json", "run.json", "counters.pb", "counters.json", "latency.json", "validity.json", "objectives.json", "summary.json", "worker_intervals.json":
			return nil
		}
		if (strings.HasPrefix(name, "intervals/") || strings.HasPrefix(name, "histograms/")) && strings.HasSuffix(name, ".pb") {
			return nil
		}
		return fs.ErrInvalid
	}) == nil
}

// replaceDir makes dst a copy of src: it copies src into a new directory
// beside dst and then swaps it in, so nothing dst held before stays.
func replaceDir(src, dst string) error {
	parent := filepath.Dir(dst)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(parent, ".pf-out-*")
	if err != nil {
		return err
	}
	if err := copyDir(src, tmp); err != nil {
		_ = os.RemoveAll(tmp)
		return err
	}
	var aside string
	if _, err := os.Lstat(dst); err == nil {
		aside = tmp + ".old"
		if err := os.Rename(dst, aside); err != nil {
			_ = os.RemoveAll(tmp)
			return err
		}
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.RemoveAll(tmp)
		if aside != "" {
			_ = os.Rename(aside, dst)
		}
		return err
	}
	if aside != "" {
		_ = os.RemoveAll(aside)
	}
	return nil
}

// copyDir copies the regular files under src to dst, keeping the layout.
func copyDir(src, dst string) error {
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, raw, 0o644)
	})
}

// writeFileAtomic writes data to a temporary file with mode in path's
// directory and renames it over path, so an existing file never keeps its
// old (perhaps wider) permissions and a reader never sees half a file.
func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}
