package evidence

import "strings"

// IntervalOnly reports whether an interval counter has no run total, so
// interval sums are not checked against counters.pb for it: the sampled
// gauges (in_flight, vus, active.<scenario>), which hold a value at the
// end of each interval, their high-water marks over the interval
// (in_flight_peak, vus_peak), and a fleet merge's per-worker copies
// (worker:<id>:<counter>).
func IntervalOnly(key string) bool {
	return key == "in_flight" || key == "vus" || IsPeakGauge(key) ||
		strings.HasPrefix(key, "active.") || strings.HasPrefix(key, "worker:")
}

// Interval high-water marks: the most journeys in flight and closed-loop
// users live at any moment of the interval. The in_flight and vus gauges
// are read at the interval's end, so a burst between two readings is
// missed; these are not. Combining intervals takes the largest.
const (
	InFlightPeak = "in_flight_peak"
	VUsPeak      = "vus_peak"
)

// Generator health, sampled when each interval is cut: open file
// descriptors, live heap bytes, and the longest GC stop-the-world pause in
// the interval (nanoseconds, the upper bound of its histogram bucket).
// Interval-only, and combined across intervals by their maximum.
const (
	GenOpenFiles  = "gen_open_files"
	GenHeapBytes  = "gen_heap_bytes"
	GenGCPauseMax = "gen_gc_pause_max_nano"
)

// IsPeakGauge reports whether an interval key is a high-water mark, which
// combines across intervals by its maximum.
func IsPeakGauge(key string) bool {
	switch key {
	case InFlightPeak, VUsPeak, GenOpenFiles, GenHeapBytes, GenGCPauseMax:
		return true
	}
	return false
}

// IsWorkerMax reports whether a peak gauge combines across a fleet's
// workers by its maximum rather than its sum: the longest GC pause is a
// per-process duration (two workers' 3 ms pauses are not a 6 ms pause),
// while open files, heap bytes and the in-flight and user peaks add up
// over the fleet (an upper bound of its peak).
func IsWorkerMax(key string) bool {
	return key == GenGCPauseMax
}

// IsSampledGauge reports whether an interval key is a gauge read at the end
// of the interval (in_flight, vus, active.<scenario>): it holds a level,
// not a count, so combining two workers' intervals sums their latest
// readings, and splitting an interval in time does not divide it.
func IsSampledGauge(key string) bool {
	return key == "in_flight" || key == "vus" || strings.HasPrefix(key, "active.")
}
