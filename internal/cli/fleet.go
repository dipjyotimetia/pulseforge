package cli

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/controller"
	"github.com/dipjyotimetia/pulseforge/internal/engine/report"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
)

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
// record. Failures are reported but do not change the verdict.
func fleetOutputs(errOut io.Writer, mgr *controller.Manager, plan *planv0.Plan, sum run.Summary, out, htmlPath, histDir string) error {
	merged := mgr.MergedDir()
	if out != "" && merged != "" {
		if err := copyDir(merged, out); err != nil {
			return fmt.Errorf("--out: %w", err)
		}
		fmt.Fprintf(errOut, "merged evidence copied to %s\n", out)
	}
	if htmlPath != "" {
		if merged == "" {
			return errors.New("--html: the run has no merged evidence directory")
		}
		if err := writeHTMLReport(merged, htmlPath, report.DefaultApdexT); err != nil {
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
		Duration:    span,
		RunID:       runID,
		BundleDir:   mgr.MergedDir(),
	}, true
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
