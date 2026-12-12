package adaptersdk

import "time"

// monoOrigin anchors MonoNano. One origin per process keeps every stamp an
// adapter takes, in Execute, Sessions and Subscribe, on one timeline.
var monoOrigin = time.Now()

// MonoNano is the adapter's monotonic clock: nanoseconds since the process
// started, at least 1 (a zero outcome stamp means unset). Outcome, pong and
// event stamps may come from it; the host maps them onto its own clock.
func MonoNano() int64 {
	if n := time.Since(monoOrigin).Nanoseconds(); n > 0 {
		return n
	}
	return 1
}
