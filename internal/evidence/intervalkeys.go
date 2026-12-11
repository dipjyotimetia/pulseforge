package evidence

import "strings"

// IntervalOnly reports whether an interval counter has no run total, so
// interval sums are not checked against counters.pb for it: the sampled
// gauges (in_flight, vus, active.<scenario>), which hold a value at the
// end of each interval, and a fleet merge's per-worker copies
// (worker:<id>:<counter>).
func IntervalOnly(key string) bool {
	return key == "in_flight" || key == "vus" ||
		strings.HasPrefix(key, "active.") || strings.HasPrefix(key, "worker:")
}
