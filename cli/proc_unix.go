//go:build unix && !linux

package cli

import (
	"os"
	"syscall"
)

// workerSysProcAttr puts a local worker process in its own process group.
// There is no parent-death signal here; a worker whose parent died loses
// its controller and stops once its lease runs out.
func workerSysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}

// signalGroup sends sig to the worker's whole process group.
func signalGroup(p *os.Process, sig syscall.Signal) error {
	return syscall.Kill(-p.Pid, sig)
}
