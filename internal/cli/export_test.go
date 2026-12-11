package cli

// SetWorkerExecutable points `local` at a built pulseforge binary, since
// the test binary cannot run in worker mode.
func SetWorkerExecutable(path string) func() {
	old := workerExecutable
	workerExecutable = func() (string, error) { return path, nil }
	return func() { workerExecutable = old }
}

var ScrubEnv = scrubEnv
