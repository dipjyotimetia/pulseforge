package run

import (
	"fmt"
	"io"
	"os"
	"path/filepath"

	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	"google.golang.org/protobuf/proto"
)

// partialSuffix names the directory beside the evidence directory that
// holds the run's interval snapshots while it runs.
const partialSuffix = ".partial"

// PartialDir is where a run with evidence directory out streams its
// interval snapshots (intervals/NNN.pb, the bundle's own format) as they
// are cut. The bundle itself is written only when the run ends, so a
// process that dies in hour 47 of a 48-hour soak run would otherwise leave
// nothing. A run that finishes removes it.
func PartialDir(out string) string {
	return filepath.Clean(out) + partialSuffix
}

// partialWriter appends interval snapshots to PartialDir. It is used from
// the status goroutine only. The first write error is reported once and
// streaming stops; the run goes on.
type partialWriter struct {
	dir    string
	n      int
	failed bool
	warn   io.Writer
}

func newPartialWriter(out string, warn io.Writer) *partialWriter {
	dir := PartialDir(out)
	// One left by an earlier run that did not finish is kept, once, as
	// .prev rather than deleted: it may be all that run left behind.
	if _, err := os.Stat(dir); err == nil {
		prev := dir + ".prev"
		_ = os.RemoveAll(prev)
		if err := os.Rename(dir, prev); err == nil && warn != nil {
			fmt.Fprintf(warn, "warning: an earlier run did not finish; its interval snapshots were moved to %s\n", prev)
		}
		_ = os.RemoveAll(dir)
	}
	return &partialWriter{dir: dir, warn: warn}
}

// add writes one snapshot as intervals/NNN.pb, through a temporary file
// and a rename so a crash mid-write leaves no torn file.
func (p *partialWriter) add(snap *evidencev0.IntervalSnapshot) {
	if p == nil || p.failed {
		return
	}
	err := p.write(snap)
	if err != nil {
		p.failed = true
		if p.warn != nil {
			fmt.Fprintf(p.warn, "warning: interval snapshots are not being saved during the run (%v); they are still written to the evidence when it ends\n", err)
		}
		return
	}
	p.n++
}

func (p *partialWriter) write(snap *evidencev0.IntervalSnapshot) error {
	dir := filepath.Join(p.dir, "intervals")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(snap)
	if err != nil {
		return err
	}
	name := filepath.Join(dir, fmt.Sprintf("%03d.pb", p.n))
	tmp := name + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, name)
}

// done removes the partial directory once the bundle is written.
func (p *partialWriter) done() {
	if p != nil {
		_ = os.RemoveAll(p.dir)
	}
}
