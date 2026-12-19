package run

import (
	"strings"
	"sync"

	"github.com/dipjyotimetia/typhon/internal/engine/interp"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// Bounds on the per-op label values an adapter reports. An adapter out of
// process (a sidecar in another language) can report any error class or
// native code; each distinct value becomes an evidence counter and a
// Prometheus series, so a sidecar that put, say, a request id in its error
// class would grow both without bound.
const (
	// maxErrorClasses is how many distinct error classes beyond the
	// engine's own (verdict.KnownSignal) a run keeps.
	maxErrorClasses = 64
	// maxNativeCodes is how many distinct native codes outside the HTTP
	// (100-599) and gRPC (0-16) ranges a run keeps.
	maxNativeCodes = 32
	// maxClassLen is the longest error class kept; longer ones are cut.
	maxClassLen = 64
	// OtherErrorClass is the class of failures past maxErrorClasses.
	OtherErrorClass = "other"
	// OtherStatusKey counts ops whose native code was past maxNativeCodes.
	OtherStatusKey = "ops.status.other"
)

// labelBounds admits the first distinct error classes and native codes of
// a run and folds the rest into OtherErrorClass and OtherStatusKey.
type labelBounds struct {
	classes boundedSet[string]
	codes   boundedSet[int32]
}

func newLabelBounds() *labelBounds {
	return &labelBounds{classes: boundedSet[string]{limit: maxErrorClasses}, codes: boundedSet[int32]{limit: maxNativeCodes}}
}

// bound rewrites op's error class and native code to bounded values. It
// reports whether the native code was dropped for being past the bound.
func (b *labelBounds) bound(op *interp.OpSample) (codeDropped bool) {
	if b == nil {
		return false
	}
	if c := op.ErrorClass; c != "" {
		op.ErrorClass = b.class(c)
	}
	if code := op.NativeCode; code != 0 && !(code >= 100 && code <= 599) && !(code > 0 && code <= 16) {
		if !b.codes.admit(code) {
			op.NativeCode = 0
			return true
		}
	}
	return false
}

func (b *labelBounds) class(c string) string {
	if verdict.KnownSignal("ops.failed." + c) {
		return c
	}
	if b.classes.has(c) {
		return c
	}
	clean := sanitizeClass(c)
	if verdict.KnownSignal("ops.failed."+clean) || b.classes.admit(clean) {
		return clean
	}
	return OtherErrorClass
}

// sanitizeClass keeps letters, digits, '_', '-' and '.', replaces anything
// else with '_' and cuts the class at maxClassLen.
func sanitizeClass(c string) string {
	if len(c) > maxClassLen {
		c = c[:maxClassLen]
	}
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-', r == '.':
			return r
		}
		return '_'
	}, c)
}

// boundedSet admits up to limit distinct keys; once full it refuses new
// ones. Admitted keys are read without the lock.
type boundedSet[K comparable] struct {
	m     sync.Map
	mu    sync.Mutex
	n     int
	limit int
}

func (s *boundedSet[K]) has(k K) bool {
	_, ok := s.m.Load(k)
	return ok
}

func (s *boundedSet[K]) admit(k K) bool {
	if s.has(k) {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.has(k) {
		return true
	}
	if s.n >= s.limit {
		return false
	}
	s.n++
	s.m.Store(k, struct{}{})
	return true
}
