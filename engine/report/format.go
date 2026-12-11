package report

import (
	"math"
	"strconv"
	"strings"
	"time"
)

// Human formatting. Every number a report shows goes through these: no raw
// nanoseconds, no scientific notation.

// fmtMs formats nanoseconds as milliseconds ("12.3 ms", "1,234 ms").
func fmtMs(ns float64) string {
	return fmtMsBare(ns) + " ms"
}

// fmtMsBare is fmtMs without the unit.
func fmtMsBare(ns float64) string {
	ms := ns / 1e6
	switch a := math.Abs(ms); {
	case a == 0:
		return "0"
	case a < 0.01:
		return "<0.01"
	case a < 10:
		return trimZeros(strconv.FormatFloat(ms, 'f', 2, 64))
	case a < 100:
		return trimZeros(strconv.FormatFloat(ms, 'f', 1, 64))
	default:
		return group(int64(math.Round(ms)))
	}
}

// fmtDur formats a duration for headers ("40s", "2m 30s", "1h 05m").
func fmtDur(d time.Duration) string {
	if d <= 0 {
		return "—"
	}
	if d < time.Minute {
		s := d.Seconds()
		if s < 10 {
			return trimZeros(strconv.FormatFloat(s, 'f', 1, 64)) + "s"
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

// fmtClock formats an offset from the run start for an axis ("0:30", "12:05").
func fmtClock(sec float64) string {
	t := int(math.Round(sec))
	if t < 0 {
		t = 0
	}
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

// fmtCount formats an integer count with thousands separators.
func fmtCount(n uint64) string {
	return group(int64(n))
}

// fmtRate formats a per-second rate ("142.8/s").
func fmtRate(r float64) string {
	return fmtNum(r) + "/s"
}

// fmtNum formats a plain number with sensible precision.
func fmtNum(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "—"
	}
	switch a := math.Abs(v); {
	case a == 0:
		return "0"
	case a >= 1000:
		return group(int64(math.Round(v)))
	case a >= 100:
		return trimZeros(strconv.FormatFloat(v, 'f', 1, 64))
	case a >= 1:
		return trimZeros(strconv.FormatFloat(v, 'f', 2, 64))
	case a >= 0.001:
		return trimZeros(strconv.FormatFloat(v, 'f', 3, 64))
	default:
		return "<0.001"
	}
}

// fmtPct formats a fraction (0..1) as a percentage.
func fmtPct(frac float64) string {
	p := frac * 100
	switch a := math.Abs(p); {
	case p == 0:
		return "0%"
	case a < 0.01:
		return "<0.01%"
	case a < 10:
		return trimZeros(strconv.FormatFloat(p, 'f', 2, 64)) + "%"
	default:
		return trimZeros(strconv.FormatFloat(p, 'f', 1, 64)) + "%"
	}
}

func trimZeros(s string) string {
	if !strings.Contains(s, ".") {
		return s
	}
	s = strings.TrimRight(s, "0")
	return strings.TrimSuffix(s, ".")
}

func group(n int64) string {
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

// cmpSymbol maps a verdict comparison to its symbol.
func cmpSymbol(c string) string {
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

// unit is how a threshold or validity value is shown.
type unit int

const (
	unitCount unit = iota
	unitNanos
	unitMillis
	unitSeconds
	unitFraction
)

func fmtUnit(u unit, v float64) string {
	switch u {
	case unitNanos:
		return fmtMs(v)
	case unitMillis:
		return fmtMs(v * 1e6)
	case unitSeconds:
		return fmtNum(v) + " s"
	case unitFraction:
		return fmtPct(v)
	}
	if v == math.Trunc(v) && math.Abs(v) < 1e15 {
		return group(int64(v))
	}
	return fmtNum(v)
}

// statisticUnit is the unit of a threshold statistic.
func statisticUnit(stat string) unit {
	switch stat {
	case "count", "errors":
		return unitCount
	case "error_rate":
		return unitFraction
	}
	return unitNanos
}

// signalUnit is the unit of a validity signal's observed value and limit.
func signalUnit(sig string) unit {
	switch {
	case sig == "p99_scheduler_lag":
		return unitNanos
	case strings.HasSuffix(sig, "_rate"), strings.HasSuffix(sig, "_fraction"):
		return unitFraction
	case strings.HasSuffix(sig, "_ms"):
		return unitMillis
	case strings.HasSuffix(sig, "_seconds"):
		return unitSeconds
	case strings.HasSuffix(sig, "_nano"):
		return unitNanos
	}
	return unitCount
}

// signalLabels describe the validity signals a reader meets most.
var signalLabels = map[string]string{
	"missed_arrival_rate":                "Missed arrivals (share of scheduled)",
	"p99_scheduler_lag":                  "Scheduler lag p99",
	"in_flight_ceiling_hit":              "Arrivals refused at the in-flight ceiling",
	"adapter_backpressure_time_fraction": "Adapter backpressure (share of arrivals)",
	"clock_skew_uncertainty_ms":          "Clock skew uncertainty",
	"missing_worker_evidence":            "Worker slots with no evidence",
	"worker_failover":                    "Worker failovers",
	"late_worker_start_seconds":          "Late worker start",
	"overload_abort":                     "Overload abort",
}

func signalLabel(sig string) string {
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

func statLabel(s string) string {
	if l, ok := statLabels[s]; ok {
		return l
	}
	return s
}
