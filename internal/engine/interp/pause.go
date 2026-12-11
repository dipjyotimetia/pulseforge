package interp

import (
	"strconv"
	"strings"
	"time"
)

// PauseRangePrefix marks a PAUSE step whose length is drawn uniformly from
// a range, like Locust's between(a, b): the step's timeout_nano is the
// lower bound and its kind is "uniform:<upper bound in nanoseconds>". An
// engine that ignores the kind pauses for the lower bound.
const PauseRangePrefix = "uniform:"

// PauseRangeMax reads the upper bound of a ranged PAUSE step's kind.
func PauseRangeMax(kind string) (time.Duration, bool) {
	raw, ok := strings.CutPrefix(kind, PauseRangePrefix)
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return time.Duration(n), true
}

// PauseRangeKind is the kind a compiler writes for a pause with upper bound hi.
func PauseRangeKind(hi time.Duration) string {
	return PauseRangePrefix + strconv.FormatInt(int64(hi), 10)
}

// UniformDuration is a deterministic draw from [lo, hi]: the same keys
// always give the same duration, so a seeded run pauses the same way every
// time, while different journeys, steps and iterations spread across the
// range.
func UniformDuration(lo, hi time.Duration, keys ...uint64) time.Duration {
	if hi <= lo {
		return lo
	}
	h := uint64(0x9e3779b97f4a7c15)
	for _, k := range keys {
		h = mix64(h ^ k)
	}
	span := uint64(hi - lo)
	if span == ^uint64(0) {
		return lo + time.Duration(h>>1)
	}
	return lo + time.Duration(h%(span+1))
}

// mix64 is the splitmix64 finalizer.
func mix64(z uint64) uint64 {
	z += 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}
