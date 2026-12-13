package run

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/host"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/envvar"
	"github.com/dipjyotimetia/typhon/internal/extadapter"
)

// sidecarSet is the plan's declared adapters once they are running.
type sidecarSet struct {
	// byID routes ops by Step.adapter_id.
	byID map[uint32]port.AdapterPort
	// ports are by adapter name, for Prepare.
	ports map[string]port.AdapterPort
	// evidence describes each one for adapters.json.
	evidence map[string]any
	// cleanup removes the sockets' directory; call it after the host has
	// shut the sidecars down.
	cleanup func()
}

// startSidecars starts (or dials) every adapter the plan declares, checks
// each offers the kinds its ops use, and returns their ports. A command is
// started only when its binary is pinned in adapters.lock next to the plan
// (a --lab run may start an unpinned one, with a warning): the binary runs
// with the run's secrets, so it must be the one that was reviewed.
func startSidecars(ctx context.Context, cfg Config, h *host.Host) (*sidecarSet, error) {
	decl, err := extadapter.FromPlan(cfg.Plan)
	if err != nil {
		return nil, fmt.Errorf("run: %w", err)
	}
	set := &sidecarSet{cleanup: func() {}}
	if len(decl) == 0 {
		return set, nil
	}
	set.byID = map[uint32]port.AdapterPort{}
	set.ports = map[string]port.AdapterPort{}
	set.evidence = map[string]any{}
	var sockDir string
	set.cleanup = func() {
		if sockDir != "" {
			_ = os.RemoveAll(sockDir)
		}
	}
	for _, sc := range decl {
		info := map[string]any{"sidecar": true}
		if sc.Socket != "" {
			sock := sc.Socket
			if !filepath.IsAbs(sock) {
				sock = filepath.Join(cfg.BaseDir, sock)
			}
			if err := h.Dial(ctx, sc.Name, sock); err != nil {
				set.cleanup()
				return nil, fmt.Errorf("run: adapter %s: connect %s: %w", sc.Name, sock, err)
			}
			info["socket"] = sock
		} else {
			if sockDir == "" {
				// Private (0700) and short: a unix socket path is limited
				// to about 104 bytes.
				var err error
				sockDir, err = os.MkdirTemp("", "pf-ad-")
				if err != nil {
					return nil, fmt.Errorf("run: adapter sockets: %w", err)
				}
			}
			bin, run, digest, err := pinnedBinary(cfg, sc.Name, sc.Command[0], sockDir)
			if err != nil {
				set.cleanup()
				return nil, err
			}
			sock := filepath.Join(sockDir, sc.Name+".sock")
			if err := h.Spawn(ctx, sc.Name, sock, run, sc.Command[1:]...); err != nil {
				set.cleanup()
				return nil, fmt.Errorf("run: adapter %s: start %s: %w", sc.Name, bin, err)
			}
			info["binary"] = bin
			info["digest"] = digest
		}
		offered, _ := h.Kinds(sc.Name)
		info["kinds"] = offered
		if err := checkSidecarKinds(cfg.Plan, sc, offered); err != nil {
			set.cleanup()
			return nil, err
		}
		p, err := h.Port(sc.Name)
		if err != nil {
			set.cleanup()
			return nil, err
		}
		set.byID[sc.ID] = p
		set.ports[sc.Name] = p
		set.evidence[sc.Name] = info
	}
	return set, nil
}

// pinnedBinary resolves a sidecar's program, copies it into dir (private
// to this run) and checks the copy against adapters.lock in the plan's
// directory. It returns the program's path, the copy to run and its
// digest. The run starts the copy, and a restart re-runs the same copy, so
// replacing the file at the program's path after the check changes
// nothing.
func pinnedBinary(cfg Config, name, program, dir string) (bin, run, digest string, err error) {
	bin = program
	if strings.ContainsRune(program, '/') || strings.ContainsRune(program, filepath.Separator) {
		if !filepath.IsAbs(bin) {
			bin = filepath.Join(cfg.BaseDir, bin)
		}
	} else {
		p, err := exec.LookPath(program)
		if err != nil {
			return "", "", "", fmt.Errorf("run: adapter %s: %w", name, err)
		}
		bin = p
	}
	if abs, err := filepath.Abs(bin); err == nil {
		bin = abs
	}
	run = filepath.Join(dir, name+".bin")
	if err := copyExecutable(bin, run); err != nil {
		return "", "", "", fmt.Errorf("run: adapter %s: %w", name, err)
	}
	digest, err = extadapter.FileDigest(run)
	if err != nil {
		return "", "", "", fmt.Errorf("run: adapter %s: %w", name, err)
	}
	lockPath := filepath.Join(cfg.BaseDir, extadapter.LockFile)
	lock, err := extadapter.ReadLock(lockPath)
	if err == nil {
		err = lock.Verify(name, digest)
	}
	switch {
	case err == nil:
		return bin, run, digest, nil
	case errors.Is(err, fs.ErrNotExist) || errors.Is(err, extadapter.ErrNotLocked):
		if cfg.Lab {
			warnf(cfg.Status, "warning: adapter %s runs %s, which %s does not pin (allowed in --lab only)\n", name, bin, lockPath)
			return bin, run, digest, nil
		}
		return "", "", "", fmt.Errorf("run: adapter %s: %s is not pinned; pin it with `typhon adapters add --lock %s %s %s`", name, bin, lockPath, name, bin)
	default:
		return "", "", "", fmt.Errorf("run: %w", err)
	}
}

// copyExecutable copies src to dst (created, mode 0700).
func copyExecutable(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o700)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// sidecarEnv is the environment sidecars start with: this process's,
// without the engine's own TYPHON_ (and legacy PULSEFORGE_) variables (a
// worker's join secret or token among them). Everything else stays, so a cloud SDK's default
// credentials (GOOGLE_APPLICATION_CREDENTIALS, AWS_*, AZURE_*) and
// emulator settings reach it.
func sidecarEnv() []string {
	var out []string
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); !envvar.Owned(name) {
			out = append(out, kv)
		}
	}
	return out
}

func warnf(w io.Writer, format string, args ...any) {
	if w != nil {
		fmt.Fprintf(w, format, args...)
	}
}

// checkSidecarKinds refuses a plan whose ops (or declared kinds) on sc use
// a kind its Describe did not offer: each such op would fail at run time.
func checkSidecarKinds(plan *planv0.Plan, sc extadapter.Sidecar, offered []string) error {
	want := append([]string(nil), sc.Kinds...)
	for _, st := range plan.GetSteps() {
		if st.GetOpcode() == planv0.Opcode_OP && st.GetAdapterId() == sc.ID && !slices.Contains(want, st.GetKind()) {
			want = append(want, st.GetKind())
		}
	}
	for _, k := range want {
		if !slices.Contains(offered, k) {
			return fmt.Errorf("run: adapter %s does not offer kind %q (it offers %s)", sc.Name, k, strings.Join(offered, ", "))
		}
	}
	return nil
}
