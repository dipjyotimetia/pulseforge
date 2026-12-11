//go:build !unix

package cli

import (
	"os"
	"syscall"
)

func workerSysProcAttr() *syscall.SysProcAttr { return nil }

// signalGroup has no process groups to signal here: SIGKILL kills the
// process, and any other signal is a no-op that lets the grace period run.
func signalGroup(p *os.Process, sig syscall.Signal) error {
	if sig == syscall.SIGKILL {
		return p.Kill()
	}
	return nil
}
