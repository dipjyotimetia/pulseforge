// Package humanize formats run numbers for people: milliseconds, rates,
// percentages, byte sizes and verdict labels. No raw nanoseconds and no
// scientific notation reach a report.
package humanize

import (
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/slo"
)

// Human formatting. Every number a report shows goes through these: no raw
// nanoseconds, no scientific notation.

// Ms formats nanoseconds as milliseconds ("12.3 ms", "1,234 ms").
func Ms(ns float64) string {
	return MsBare(ns) + " ms"
}

// MsBare is Ms without the unit.
func MsBare(ns float64) string {
	ms := ns / 1e6
	switch a := math.Abs(ms); {
	case a == 0:
		return "0"
	case a < 0.01:
		return "<0.01"
	case a < 10:
		return TrimZeros(strconv.FormatFloat(ms, 'f', 2, 64))
	case a < 100:
		return TrimZeros(strconv.FormatFloat(ms, 'f', 1, 64))
	default:
		return Group(int64(math.Round(ms)))
	}
}

// Dur formats a duration for headers ("40s", "2m 30s", "1h 05m").
func Dur(d time.Duration) string {
	if d <= 0 {
		return "—"
	}
	if d < time.Minute {
		s := d.Seconds()
		if s < 10 {
			return TrimZeros(strconv.FormatFloat(s, 'f', 1, 64)) + "s"
		}
		return strconv.Itoa(int(math.Round(s))) + "s"
	}
	d = d.Round(time.Second)
	h := int(d / time.Hour)
	m := int(d % time.Hour / time.Minute)
	s := int(d % time.Minute / time.Second)
	if h > 0 {
		return strconv.Itoa(h) + "h " + pad2(m) + "m"
	}
	if s == 0 {
		return strconv.Itoa(m) + "m"
	}
	return strconv.Itoa(m) + "m " + pad2(s) + "s"
}

// Clock formats an offset from the run start for an axis ("0:30", "12:05").
func Clock(sec float64) string {
	t := max(int(math.Round(sec)), 0)
	if t < 60 {
		return strconv.Itoa(t) + "s"
	}
	if t >= 3600 {
		return strconv.Itoa(t/3600) + ":" + pad2(t%3600/60) + ":" + pad2(t%60)
	}
	return strconv.Itoa(t/60) + ":" + pad2(t%60)
}

func pad2(n int) string {
	if n < 10 {
		return "0" + strconv.Itoa(n)
	}
	return strconv.Itoa(n)
}

// Count formats an integer count with thousands separators.
func Count(n uint64) string {
	return Group(int64(n))
}

// Rate formats a per-second rate ("142.8/s").
func Rate(r float64) string {
	return Num(r) + "/s"
}

// Num formats a plain number with sensible precision.
func Num(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "—"
	}
	switch a := math.Abs(v); {
	case a == 0:
		return "0"
	case a >= 1000:
		return Group(int64(math.Round(v)))
	case a >= 100:
		return TrimZeros(strconv.FormatFloat(v, 'f', 1, 64))
	case a >= 1:
		return TrimZeros(strconv.FormatFloat(v, 'f', 2, 64))
	case a >= 0.001:
		return TrimZeros(strconv.FormatFloat(v, 'f', 3, 64))
	default:
		return "<0.001"
	}
}

// Pct formats a fraction (0..1) as a percentage. A fraction above 0
// never prints as 0% and one below 1 never prints as 100%.
func Pct(frac float64) string {
	p := frac * 100
	switch a := math.Abs(p); {
	case p == 0:
		return "0%"
	case a < 0.01:
		return "<0.01%"
	case a < 10:
		return TrimZeros(strconv.FormatFloat(p, 'f', 2, 64)) + "%"
	case p < 100 && p >= 99.995:
		// Never round a fraction below 1 up to 100%.
		return ">99.99%"
	case p < 100 && p >= 99.95:
		return TrimZeros(strconv.FormatFloat(p, 'f', 2, 64)) + "%"
	default:
		return TrimZeros(strconv.FormatFloat(p, 'f', 1, 64)) + "%"
	}
}

// TrimZeros drops trailing zeros after a decimal point, and the point
// itself when nothing follows it ("1.50" → "1.5", "2.00" → "2").
func TrimZeros(s string) string {
	if !strings.Contains(s, ".") {
		return s
	}
	s = strings.TrimRight(s, "0")
	return strings.TrimSuffix(s, ".")
}

// Group formats an integer with comma thousands separators.
func Group(n int64) string {
	neg := n < 0
	if neg {
		n = -n
	}
	s := strconv.FormatInt(n, 10)
	var b strings.Builder
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(c)
	}
	if neg {
		return "-" + b.String()
	}
	return b.String()
}

// CmpSymbol maps a verdict comparison to its symbol.
func CmpSymbol(c string) string {
	switch c {
	case "lte":
		return "≤"
	case "lt":
		return "<"
	case "gte":
		return "≥"
	case "gt":
		return ">"
	case "eq":
		return "="
	}
	return c
}

// Unit is how a threshold or validity value is shown.
type Unit int

// Units of threshold and validity values.
const (
	UnitCount Unit = iota
	UnitNanos
	UnitMillis
	UnitSeconds
	UnitFraction
)

// FormatUnit formats v, given in unit u, for a person.
func FormatUnit(u Unit, v float64) string {
	switch u {
	case UnitNanos:
		return Ms(v)
	case UnitMillis:
		return Ms(v * 1e6)
	case UnitSeconds:
		return Num(v) + " s"
	case UnitFraction:
		return Pct(v)
	}
	if v == math.Trunc(v) && math.Abs(v) < 1e15 {
		return Group(int64(v))
	}
	return Num(v)
}

// StatisticUnit is the unit of a threshold statistic.
func StatisticUnit(stat string) Unit {
	if slo.IsStatistic(stat) {
		// An SLO's observed value is its SLI, a fraction of good events.
		return UnitFraction
	}
	switch stat {
	case "count", "errors":
		return UnitCount
	case "error_rate", "rate":
		// rate is a check's pass fraction (the compiler allows it only on
		// checks and checks.<name>).
		return UnitFraction
	}
	return UnitNanos
}

// SignalUnit is the unit of a validity signal's observed value and limit.
func SignalUnit(sig string) Unit {
	sig, _ = splitWorkerSignal(sig)
	switch {
	case sig == "p99_scheduler_lag", sig == "p99_queue_wait":
		return UnitNanos
	case strings.HasSuffix(sig, "_rate"), strings.HasSuffix(sig, "_fraction"):
		return UnitFraction
	case strings.HasSuffix(sig, "_ms"):
		return UnitMillis
	case strings.HasSuffix(sig, "_seconds"):
		return UnitSeconds
	case strings.HasSuffix(sig, "_nano"):
		return UnitNanos
	}
	return UnitCount
}

// splitWorkerSignal splits a fleet's per-worker validity signal,
// worker:<id>:<signal>, into the signal and the worker id; any other
// signal is returned whole with an empty id.
func splitWorkerSignal(sig string) (string, string) {
	rest, ok := strings.CutPrefix(sig, "worker:")
	if !ok {
		return sig, ""
	}
	id, inner, ok := strings.Cut(rest, ":")
	if !ok || id == "" || inner == "" {
		return sig, ""
	}
	return inner, id
}

// signalLabels describe the validity signals a reader meets most.
var signalLabels = map[string]string{
	"missed_arrival_rate":                "Missed arrivals (share of scheduled)",
	"p99_scheduler_lag":                  "Scheduler lag p99",
	"p99_queue_wait":                     "Executor queue wait p99",
	"in_flight_ceiling_hit":              "Arrivals refused at the in-flight ceiling",
	"adapter_backpressure_time_fraction": "Adapter backpressure (share of worker time)",
	"clock_skew_uncertainty_ms":          "Clock skew uncertainty",
	"missing_worker_evidence":            "Worker slots with no evidence",
	"worker_failover":                    "Worker failovers",
	"late_worker_start_seconds":          "Late worker start",
	"overload_abort":                     "Overload abort",
	"no_load_offered":                    "No load offered (nothing was sent)",
	"generator_resource_faults":          "Requests failed for lack of generator resources (files, ports)",
}

// SignalLabel is a validity signal's readable name; unknown signals are
// spelled out from their snake_case key.
func SignalLabel(sig string) string {
	sig, worker := splitWorkerSignal(sig)
	if worker != "" {
		return "Worker " + worker + ": " + SignalLabel(sig)
	}
	if l, ok := signalLabels[sig]; ok {
		return l
	}
	l := strings.ReplaceAll(sig, "_", " ")
	if l != "" {
		l = strings.ToUpper(l[:1]) + l[1:]
	}
	return l
}

var statLabels = map[string]string{
	"count": "count", "errors": "errors", "error_rate": "error rate",
	"min": "min", "max": "max", "mean": "mean",
	"p50": "p50", "p75": "p75", "p90": "p90", "p95": "p95", "p99": "p99", "p999": "p99.9",
}

// StatLabel is a threshold statistic's readable name.
func StatLabel(s string) string {
	if l, ok := statLabels[s]; ok {
		return l
	}
	if spec, ok := slo.Parse(s); ok {
		kind := "SLA"
		if !spec.Enforced {
			kind = "SLO"
		}
		if spec.SLI == slo.Latency {
			return kind + " " + spec.Name + " (good within " + spec.Threshold.String() + ")"
		}
		return kind + " " + spec.Name + " (availability)"
	}
	return s
}

// Bytes formats a byte count in decimal units ("1.2 MB").
func Bytes(n float64) string {
	if math.IsNaN(n) || math.IsInf(n, 0) {
		return "—"
	}
	units := []string{"B", "kB", "MB", "GB", "TB", "PB"}
	i := 0
	for math.Abs(n) >= 1000 && i < len(units)-1 {
		n /= 1000
		i++
	}
	if i == 0 {
		return strconv.Itoa(int(math.Round(n))) + " B"
	}
	prec := 1
	if math.Abs(n) < 10 {
		prec = 2
	}
	return TrimZeros(strconv.FormatFloat(n, 'f', prec, 64)) + " " + units[i]
}

// ByteRate formats bytes per second ("1.2 MB/s").
func ByteRate(n float64) string { return Bytes(n) + "/s" }

// Series renders a metric key such as "browse.list.latency_nano@5s.." as
// "browse / list, from 5s"; journey duration keys ("journey_nano:browse")
// read "browse journey".
func Series(key string) string {
	if key == "" {
		return ""
	}
	if sc, ok := strings.CutPrefix(key, "journey_nano:"); ok {
		return sc + " journey"
	}
	// A check name can contain dots and @. Its window precedes the name.
	if key == "checks" || strings.HasPrefix(key, "checks.") {
		return key
	}
	base, window, _ := strings.Cut(key, "@")
	if rest, ok := strings.CutPrefix(key, "window."); ok {
		if w, name, found := strings.Cut(rest, ".checks"); found && strings.Contains(w, "..") {
			base, window = "checks"+name, w
		}
	}
	s := base
	first := strings.Index(base, ".")
	last := strings.LastIndex(base, ".")
	if first >= 0 && last > first && !strings.HasPrefix(base, "checks.") {
		s = base[:first] + " / " + base[first+1:last]
		if m := base[last+1:]; m != "latency_nano" {
			s += " (" + strings.TrimSuffix(m, "_nano") + ")"
		}
	}
	if window != "" {
		from, to, _ := strings.Cut(window, "..")
		switch {
		case from != "" && to != "":
			s += ", " + from + " to " + to
		case from != "":
			s += ", from " + from
		case to != "":
			s += ", until " + to
		}
	}
	return s
}

// Plural returns "1 journey" or "3 journeys".
func Plural(n uint64, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return Group(int64(n)) + " " + many
}
