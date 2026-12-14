package cli

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/dipjyotimetia/typhon/internal/controller"
	"github.com/dipjyotimetia/typhon/internal/execid"
	"github.com/spf13/cobra"
)

// collectErrorCode is collect's exit code when the evidence could not be
// read or exported. It is not a verdict: the evidence may still be there,
// so it never justifies running the execution again or purging its volume.
const collectErrorCode = 4

func newCollect() *cobra.Command {
	var out, expectID string
	var asTar, asJSON bool
	var hold time.Duration
	cmd := &cobra.Command{
		Use:   "collect <execution-dir>",
		Short: "Verify a strict execution's evidence and export it",
		Long: `Verify a strict execution's evidence directory (<evidence-dir>/<execution id>
on the controller's volume, or an exported copy) and exit with the code the
committed evidence supports:

  0 pass, 1 objective fail   only from a verified final.json whose merged
                             files, receipts and bundles all match and whose
                             coverage is complete
  2 invalid                  a committed invalid result, or a run that may
                             have sent load (it has a start intent) without a
                             verified commit: no final.json, a checksum that
                             does not match, missing or corrupt records
  3 setup failure            proven pre-start: no admission record or no
                             start intent, so no worker was told to start
  4 collection error         the directory could not be read or exported;
                             not a verdict, never a reason to rerun or purge

Do not read a verdict from the Kubernetes Job's condition: exits 1 and 2
fail the Job alike, and a controller killed after its commit fails it too.

--out copies the execution directory to a new or empty directory; --tar
writes it to stdout as a tar stream (the result line then goes to stderr),
so a helper pod running the distroless image can export it through
` + "`kubectl exec`" + `. --hold keeps the process alive afterwards (until SIGTERM
or the duration) so such a helper pod stays up for the exec. See
docs/strict-execution.md.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if out != "" && asTar {
				return &ExitError{Code: 3, Err: errors.New("collect: --out and --tar are exclusive")}
			}
			if out != "" {
				if err := checkOutDir(out, false); err != nil {
					return err
				}
			}
			if expectID != "" {
				if err := execid.Check(expectID); err != nil {
					return &ExitError{Code: collectErrorCode, Err: err}
				}
			}
			dir := args[0]
			res, err := controller.VerifyExecution(dir)
			if err != nil {
				return &ExitError{Code: collectErrorCode, Err: err}
			}
			// A half-admitted volume has no stored identity. The caller must
			// still collect the exact named claim, never another run's result.
			if expectID != "" && (res.ExecutionID != "" || res.ExitCode != 3) && res.ExecutionID != expectID {
				return &ExitError{Code: collectErrorCode, Err: fmt.Errorf("collect: expected execution %q, evidence names %q", expectID, res.ExecutionID)}
			}
			report := cmd.OutOrStdout()
			if asTar {
				report = cmd.ErrOrStderr()
			}
			if asJSON {
				raw, err := json.Marshal(res)
				if err != nil {
					return &ExitError{Code: collectErrorCode, Err: err}
				}
				fmt.Fprintln(report, string(raw))
			} else {
				fmt.Fprintf(report, "execution %s: %s (exit %d): %s\n", res.ExecutionID, res.Verdict, res.ExitCode, res.Reason)
			}
			switch {
			case out != "":
				err = exportDir(dir, out)
			case asTar:
				err = tarDir(cmd.OutOrStdout(), dir)
			}
			if err != nil {
				return &ExitError{Code: collectErrorCode, Err: fmt.Errorf("collect: export: %w", err)}
			}
			holdOn(cmd.Context(), cmd.ErrOrStderr(), hold)
			if res.ExitCode != 0 {
				return &ExitError{Code: res.ExitCode}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&expectID, "expect-execution-id", "", "refuse evidence for any other execution")
	cmd.Flags().StringVar(&out, "out", "", "copy the execution directory here (must be new or empty)")
	cmd.Flags().BoolVar(&asTar, "tar", false, "write the execution directory to stdout as a tar stream")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print the result as JSON")
	cmd.Flags().DurationVar(&hold, "hold", 0, "stay up this long after the result (a helper pod for kubectl exec); SIGTERM ends it")
	return cmd
}

// holdOn waits for d, a signal or the end of ctx.
func holdOn(ctx context.Context, w io.Writer, d time.Duration) {
	if d <= 0 {
		return
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	fmt.Fprintf(w, "holding for %s; SIGTERM ends it\n", d)
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// exportFiles walks an execution directory's regular files, skipping
// staging files a crash may have left, and calls fn with each one's path
// relative to dir.
func exportFiles(dir string, fn func(rel string, d fs.DirEntry) error) error {
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		if strings.HasPrefix(d.Name(), ".stage-") {
			return nil
		}
		if !d.IsDir() && !d.Type().IsRegular() {
			return fmt.Errorf("%s is not a regular file", p)
		}
		return fn(rel, d)
	})
}

// exportDir copies dir to out, which must be new or empty.
func exportDir(dir, out string) error {
	if err := checkOutDir(out, false); err != nil {
		return err
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	return exportFiles(dir, func(rel string, d fs.DirEntry) error {
		dst := filepath.Join(out, rel)
		if d.IsDir() {
			return os.MkdirAll(dst, 0o755)
		}
		return copyFile(filepath.Join(dir, rel), dst)
	})
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	f, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, in); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// tarDir writes dir as a tar stream whose entries sit under dir's base name.
func tarDir(w io.Writer, dir string) error {
	tw := tar.NewWriter(w)
	base := filepath.Base(filepath.Clean(dir))
	err := exportFiles(dir, func(rel string, d fs.DirEntry) error {
		info, err := d.Info()
		if err != nil {
			return err
		}
		hdr, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		hdr.Name = base + "/" + filepath.ToSlash(rel)
		if d.IsDir() {
			hdr.Name += "/"
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		f, err := os.Open(filepath.Join(dir, rel))
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.Copy(tw, f)
		return err
	})
	if err != nil {
		return err
	}
	return tw.Close()
}
