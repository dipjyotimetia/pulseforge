package sysres

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime/debug"
	"syscall"
	"testing"
)

func TestCgroupMemoryLimit(t *testing.T) {
	root := t.TempDir()
	oldRoot, oldSelf := cgroupRoot, procSelfCgroup
	t.Cleanup(func() { cgroupRoot, procSelfCgroup = oldRoot, oldSelf })
	cgroupRoot = root
	procSelfCgroup = filepath.Join(root, "self")
	write := func(p, s string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := CgroupMemoryLimit(); ok {
		t.Fatal("limit found with no cgroup files")
	}
	// v1
	write(filepath.Join(root, "memory", "memory.limit_in_bytes"), "9223372036854771712\n")
	if _, ok := CgroupMemoryLimit(); ok {
		t.Fatal("v1 unlimited read as a limit")
	}
	write(filepath.Join(root, "memory", "memory.limit_in_bytes"), "2147483648\n")
	if n, ok := CgroupMemoryLimit(); !ok || n != 2<<30 {
		t.Fatalf("v1 = %d %v, want 2 GiB", n, ok)
	}
	// v2, the process's own group wins.
	write(procSelfCgroup, "0::/kubepods/pod1\n")
	write(filepath.Join(root, "memory.max"), "max\n")
	write(filepath.Join(root, "kubepods", "pod1", "memory.max"), "1073741824\n")
	if n, ok := CgroupMemoryLimit(); !ok || n != 1<<30 {
		t.Fatalf("v2 = %d %v, want 1 GiB", n, ok)
	}
	write(filepath.Join(root, "kubepods", "pod1", "memory.max"), "max\n")
	if _, ok := CgroupMemoryLimit(); ok {
		t.Fatal("v2 max read as a limit")
	}
	// The process's group is "max" but an ancestor (the pod) has a
	// limit: that limit applies.
	write(procSelfCgroup, "0::/kubepods/pod1/ctr\n")
	write(filepath.Join(root, "kubepods", "pod1", "ctr", "memory.max"), "max\n")
	write(filepath.Join(root, "kubepods", "pod1", "memory.max"), "536870912\n")
	if n, ok := CgroupMemoryLimit(); !ok || n != 512<<20 {
		t.Fatalf("ancestor limit = %d %v, want 512 MiB", n, ok)
	}
	// The smallest level wins.
	write(filepath.Join(root, "kubepods", "pod1", "ctr", "memory.max"), "1073741824\n")
	if n, ok := CgroupMemoryLimit(); !ok || n != 512<<20 {
		t.Fatalf("nested limits = %d %v, want the smaller 512 MiB", n, ok)
	}
}

func TestApplyMemoryLimit(t *testing.T) {
	root := t.TempDir()
	oldRoot, oldSelf := cgroupRoot, procSelfCgroup
	prev := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { cgroupRoot, procSelfCgroup = oldRoot, oldSelf; debug.SetMemoryLimit(prev) })
	cgroupRoot, procSelfCgroup = root, filepath.Join(root, "none")
	if err := os.WriteFile(filepath.Join(root, "memory.max"), []byte("1000000000\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOMEMLIMIT", "")
	got, ok := ApplyMemoryLimit()
	if !ok || got != 900_000_000 {
		t.Fatalf("applied %d %v, want 90%% of 1e9", got, ok)
	}
	if n, ok := MemoryLimit(); !ok || n != 900_000_000 {
		t.Fatalf("runtime limit %d %v", n, ok)
	}
	t.Setenv("GOMEMLIMIT", "512MiB")
	if _, ok := ApplyMemoryLimit(); ok {
		t.Fatal("GOMEMLIMIT set: the cgroup limit must not override it")
	}
}

func TestEphemeralPorts(t *testing.T) {
	old := portRangeFile
	t.Cleanup(func() { portRangeFile = old })
	portRangeFile = filepath.Join(t.TempDir(), "range")
	if err := os.WriteFile(portRangeFile, []byte("32768\t60999\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if n, ok := EphemeralPorts(); !ok || n != 28232 {
		t.Fatalf("ports %d %v, want 28232", n, ok)
	}
}

func TestIsResourceExhausted(t *testing.T) {
	dial := func(errno syscall.Errno) error {
		return &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", errno)}
	}
	for _, err := range []error{
		syscall.EMFILE, syscall.ENFILE, syscall.EADDRNOTAVAIL, syscall.EADDRINUSE,
		fmt.Errorf("dial tcp: %w", syscall.EMFILE),
		dial(syscall.EADDRNOTAVAIL),
		&net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("socket", syscall.EMFILE)},
		fmt.Errorf("Get x: %w", dial(syscall.EADDRINUSE)),
		&os.PathError{Op: "open", Path: "body.bin", Err: syscall.EMFILE},
	} {
		if !IsResourceExhausted(err) {
			t.Errorf("%v: want resource exhausted", err)
		}
	}
	for _, err := range []error{
		nil, syscall.ECONNREFUSED, errors.New("connection reset by peer"),
		dial(syscall.ECONNREFUSED),
		// Text from the target (a status message, error page or close
		// reason) is the target's failure, whatever it says.
		errors.New("open x: too many open files"),
		errors.New("rpc error: code = Unavailable desc = cannot assign requested address"),
		errors.New("failed to read: received close frame: status = StatusInternalError and reason = \"address already in use\""),
		// A read on an established connection is not a dial.
		&net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.EMFILE)},
	} {
		if IsResourceExhausted(err) {
			t.Errorf("%v: not a generator resource error", err)
		}
	}
}

func TestDialWatch(t *testing.T) {
	var w DialWatch
	if w.Faulted() {
		t.Fatal("zero value faulted")
	}
	w.Observe(&net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("socket", syscall.EMFILE)})
	if !w.Faulted() {
		t.Fatal("EMFILE dial not recorded")
	}
	w.Observe(nil)
	if w.Faulted() {
		t.Fatal("a successful dial must clear the fault")
	}
	w.Observe(errors.New("dial tcp: too many open files"))
	if w.Faulted() {
		t.Fatal("text without errno must not count")
	}
}

func TestOpenFilesCounts(t *testing.T) {
	before := OpenFiles()
	if before < 0 {
		t.Skip("open files cannot be counted here")
	}
	f, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if after := OpenFiles(); after != before+1 {
		t.Fatalf("open files %d after opening one more, was %d", after, before)
	}
}
