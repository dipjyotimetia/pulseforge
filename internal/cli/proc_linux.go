//go:build linux

package cli

import (
	"os"
	"syscall"
)

// workerSysProcAttr puts a local worker process in its own process group
// (so the terminal's Ctrl-C reaches only the parent, which stops the run
// in order) and has the kernel send it SIGTERM if the parent dies, so a
// killed `local` never leaves workers sending load.
func workerSysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGTERM}
}

// signalGroup sends sig to the worker's whole process group.
func signalGroup(p *os.Process, sig syscall.Signal) error {
	return syscall.Kill(-p.Pid, sig)
}
