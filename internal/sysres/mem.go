package sysres

import (
	"bufio"
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
)

// noLimit is the cgroup v1 value for "no limit" rounded down: any limit at
// or above it is treated as none.
const noLimit = int64(1) << 60

// cgroupRoot is where cgroup file systems are mounted. Tests replace it.
var cgroupRoot = "/sys/fs/cgroup"

// procSelfCgroup lists this process's cgroups. Tests replace it.
var procSelfCgroup = "/proc/self/cgroup"

// CgroupMemoryLimit is the memory limit of this process's cgroup (v2, then
// v1) in bytes, and whether there is one. Under cgroup v2 a group's
// effective limit is the smallest memory.max of it and its ancestors (a
// pod's limit sits on the pod's group, above the container's own "max"),
// so every level up to the root is read.
func CgroupMemoryLimit() (int64, bool) {
	var best int64
	v2 := false
	for _, dir := range v2Dirs() {
		raw, err := os.ReadFile(filepath.Join(dir, "memory.max"))
		if err != nil {
			continue
		}
		v2 = true
		s := strings.TrimSpace(string(raw))
		if n, err := strconv.ParseInt(s, 10, 64); err == nil && n > 0 && n < noLimit && (best == 0 || n < best) {
			best = n
		}
	}
	if v2 {
		return best, best > 0
	}
	raw, err := os.ReadFile(filepath.Join(cgroupRoot, "memory", "memory.limit_in_bytes"))
	if err != nil {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil || n <= 0 || n >= noLimit {
		return 0, false
	}
	return n, true
}

// v2Dirs are the cgroup v2 directories whose memory.max bounds this
// process: its own group, then each ancestor up to the mount root.
func v2Dirs() []string {
	var dirs []string
	if f, err := os.Open(procSelfCgroup); err == nil {
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			// cgroup v2 is the "0::/path" line.
			if rest, ok := strings.CutPrefix(sc.Text(), "0::"); ok {
				for p := filepath.Clean("/" + rest); p != "/"; p = filepath.Dir(p) {
					dirs = append(dirs, filepath.Join(cgroupRoot, p))
				}
			}
		}
		_ = f.Close()
	}
	return append(dirs, cgroupRoot)
}

// memoryLimitShare is the share of a cgroup memory limit given to the Go
// runtime as its soft limit: the rest is headroom for memory the runtime
// does not count (thread stacks, cgo, the kernel's socket buffers).
const memoryLimitShare = 0.9

// ApplyMemoryLimit sets the Go runtime's soft memory limit to 90% of the
// cgroup memory limit, unless GOMEMLIMIT is set (the runtime already
// applied it) or there is no cgroup limit. Without it the GC paces by
// GOGC alone and a container at its limit is OOM-killed, with no evidence,
// instead of collecting harder. It returns the limit it set, if any.
func ApplyMemoryLimit() (int64, bool) {
	if strings.TrimSpace(os.Getenv("GOMEMLIMIT")) != "" {
		return 0, false
	}
	lim, ok := CgroupMemoryLimit()
	if !ok {
		return 0, false
	}
	soft := int64(float64(lim) * memoryLimitShare)
	debug.SetMemoryLimit(soft)
	return soft, true
}

// MemoryLimit is the Go runtime's current soft memory limit (GOMEMLIMIT or
// what ApplyMemoryLimit set), and whether there is one.
func MemoryLimit() (int64, bool) {
	n := debug.SetMemoryLimit(-1)
	if n <= 0 || n == math.MaxInt64 {
		return 0, false
	}
	return n, true
}
