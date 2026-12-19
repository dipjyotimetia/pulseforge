package humanize

import (
	"math"
	"testing"
	"time"
)

func TestFormatters(t *testing.T) {
	tests := []struct{ got, want string }{
		{Ms(2_725_887), "2.73 ms"},
		{Ms(123_600_895), "124 ms"},
		{Ms(1_234_000_000), "1,234 ms"},
		{Pct(0.0666), "6.66%"},
		{Pct(0.415), "41.5%"},
		{Bytes(999), "999 B"},
		{Bytes(1_234_567), "1.23 MB"},
		{Bytes(35_400_000), "35.4 MB"},
		{Rate(369.12), "369.1/s"},
		{Series("browse.list.latency_nano@5s.."), "browse / list, from 5s"},
		{Series("journey_nano:shop"), "shop journey"},
		{Series("a.b.ttfb_nano"), "a / b (ttfb)"},
		{Plural(1, "journey", "journeys"), "1 journey"},
		{Plural(1234, "journey", "journeys"), "1,234 journeys"},
		{FormatUnit(SignalUnit("p99_scheduler_lag"), 3_244_031), "3.24 ms"},
		{FormatUnit(SignalUnit("missed_arrival_rate"), 0.001), "0.1%"},
		{Clock(75), "1:15"},
	}
	for _, tt := range tests {
		if tt.got != tt.want {
			t.Errorf("got %q, want %q", tt.got, tt.want)
		}
	}
}

// strCase is one formatter call and the text it must produce.
type strCase struct {
	name, got, want string
}

func runStr(t *testing.T, tests []strCase) {
	t.Helper()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.got != tt.want {
				t.Errorf("got %q, want %q", tt.got, tt.want)
			}
		})
	}
}

func TestMs(t *testing.T) {
	runStr(t, []strCase{
		{"zero", Ms(0), "0 ms"},
		{"below resolution", Ms(5_000), "<0.01 ms"},
		{"one ms", Ms(1_000_000), "1 ms"},
		{"two decimals under 10", Ms(1_500_000), "1.5 ms"},
		{"one decimal under 100", Ms(55_400_000), "55.4 ms"},
		{"trailing zero trimmed", Ms(10_000_000), "10 ms"},
		{"grouped", Ms(12_345_000_000), "12,345 ms"},
		{"negative", Ms(-2_725_887), "-2.73 ms"},
		{"bare", MsBare(1_500_000), "1.5"},
	})
}

func TestDur(t *testing.T) {
	runStr(t, []strCase{
		{"zero", Dur(0), "—"},
		{"negative", Dur(-time.Second), "—"},
		{"fractional seconds", Dur(2500 * time.Millisecond), "2.5s"},
		{"whole seconds under 10", Dur(5 * time.Second), "5s"},
		{"seconds", Dur(40 * time.Second), "40s"},
		{"minutes and seconds", Dur(90 * time.Second), "1m 30s"},
		{"whole minutes", Dur(2 * time.Minute), "2m"},
		{"padded seconds", Dur(2*time.Minute + 5*time.Second), "2m 05s"},
		{"hours", Dur(time.Hour + 5*time.Minute), "1h 05m"},
		{"whole hours", Dur(3 * time.Hour), "3h 00m"},
		{"rounded to the second", Dur(time.Hour + time.Minute + 29600*time.Millisecond), "1h 01m"},
	})
}

func TestClock(t *testing.T) {
	runStr(t, []strCase{
		{"negative clamps", Clock(-5), "0s"},
		{"zero", Clock(0), "0s"},
		{"seconds", Clock(59.4), "59s"},
		{"minutes", Clock(75), "1:15"},
		{"one hour", Clock(3600), "1:00:00"},
		{"hours", Clock(3725), "1:02:05"},
	})
}

func TestCountAndGroup(t *testing.T) {
	runStr(t, []strCase{
		{"zero", Count(0), "0"},
		{"three digits", Count(999), "999"},
		{"thousand", Count(1000), "1,000"},
		{"millions", Count(1_234_567), "1,234,567"},
		{"six digits", Group(100_000), "100,000"},
		{"negative", Group(-1234), "-1,234"},
	})
}

func TestNumAndRate(t *testing.T) {
	runStr(t, []strCase{
		{"NaN", Num(math.NaN()), "—"},
		{"Inf", Num(math.Inf(1)), "—"},
		{"zero", Num(0), "0"},
		{"thousands grouped", Num(1234.6), "1,235"},
		{"hundreds one decimal", Num(123.4), "123.4"},
		{"hundreds trimmed", Num(150), "150"},
		{"units two decimals", Num(2.5), "2.5"},
		{"one", Num(1), "1"},
		{"small three decimals", Num(0.0123), "0.012"},
		{"below resolution", Num(0.0005), "<0.001"},
		{"negative", Num(-5), "-5"},
		{"rate", Rate(0), "0/s"},
		{"rate NaN", Rate(math.NaN()), "—/s"},
	})
}

func TestPct(t *testing.T) {
	runStr(t, []strCase{
		{"zero", Pct(0), "0%"},
		{"below resolution", Pct(0.00005), "<0.01%"},
		{"whole under 10", Pct(0.05), "5%"},
		{"one decimal from 10", Pct(0.123), "12.3%"},
		{"all", Pct(1), "100%"},
		{"negative", Pct(-0.05), "-5%"},
	})
}

func TestTrimZeros(t *testing.T) {
	runStr(t, []strCase{
		{"trailing", TrimZeros("1.500"), "1.5"},
		{"all decimals", TrimZeros("2.000"), "2"},
		{"no point", TrimZeros("100"), "100"},
		{"zero", TrimZeros("0.0"), "0"},
	})
}

func TestCmpSymbol(t *testing.T) {
	runStr(t, []strCase{
		{"lte", CmpSymbol("lte"), "≤"},
		{"lt", CmpSymbol("lt"), "<"},
		{"gte", CmpSymbol("gte"), "≥"},
		{"gt", CmpSymbol("gt"), ">"},
		{"eq", CmpSymbol("eq"), "="},
		{"unknown passes through", CmpSymbol("ne"), "ne"},
	})
}

func TestFormatUnit(t *testing.T) {
	runStr(t, []strCase{
		{"count", FormatUnit(UnitCount, 42), "42"},
		{"count grouped", FormatUnit(UnitCount, 12_345), "12,345"},
		{"fractional count", FormatUnit(UnitCount, 2.5), "2.5"},
		{"huge count", FormatUnit(UnitCount, 1e16), "10,000,000,000,000,000"},
		{"nanos", FormatUnit(UnitNanos, 1e6), "1 ms"},
		{"millis", FormatUnit(UnitMillis, 2.5), "2.5 ms"},
		{"seconds", FormatUnit(UnitSeconds, 3), "3 s"},
		{"fraction", FormatUnit(UnitFraction, 0.25), "25%"},
	})
}

func TestUnits(t *testing.T) {
	tests := []struct {
		name string
		got  Unit
		want Unit
	}{
		{"stat count", StatisticUnit("count"), UnitCount},
		{"stat errors", StatisticUnit("errors"), UnitCount},
		{"stat error_rate", StatisticUnit("error_rate"), UnitFraction},
		{"stat rate (checks)", StatisticUnit("rate"), UnitFraction},
		{"stat percentile", StatisticUnit("p99"), UnitNanos},
		{"stat mean", StatisticUnit("mean"), UnitNanos},
		{"signal scheduler lag", SignalUnit("p99_scheduler_lag"), UnitNanos},
		{"signal rate", SignalUnit("missed_arrival_rate"), UnitFraction},
		{"signal fraction", SignalUnit("adapter_backpressure_time_fraction"), UnitFraction},
		{"signal ms", SignalUnit("clock_skew_uncertainty_ms"), UnitMillis},
		{"signal seconds", SignalUnit("late_worker_start_seconds"), UnitSeconds},
		{"signal nano", SignalUnit("queue_wait_nano"), UnitNanos},
		{"signal count", SignalUnit("worker_failover"), UnitCount},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.got != tt.want {
				t.Errorf("got unit %d, want %d", tt.got, tt.want)
			}
		})
	}
}

func TestLabels(t *testing.T) {
	runStr(t, []strCase{
		{"known signal", SignalLabel("p99_scheduler_lag"), "Scheduler lag p99"},
		{"unknown signal", SignalLabel("foo_bar_baz"), "Foo bar baz"},
		{"empty signal", SignalLabel(""), ""},
		{"stat p999", StatLabel("p999"), "p99.9"},
		{"stat error_rate", StatLabel("error_rate"), "error rate"},
		{"unknown stat", StatLabel("p42"), "p42"},
	})
}

func TestBytes(t *testing.T) {
	runStr(t, []strCase{
		{"NaN", Bytes(math.NaN()), "—"},
		{"Inf", Bytes(math.Inf(-1)), "—"},
		{"zero", Bytes(0), "0 B"},
		{"bytes", Bytes(999), "999 B"},
		{"one kB", Bytes(1000), "1 kB"},
		{"kB two decimals", Bytes(1500), "1.5 kB"},
		{"kB one decimal", Bytes(12_300), "12.3 kB"},
		{"GB", Bytes(2e9), "2 GB"},
		{"caps at PB", Bytes(1e18), "1000 PB"},
		{"negative", Bytes(-2000), "-2 kB"},
		{"rate", ByteRate(1_234_567), "1.23 MB/s"},
	})
}

func TestSeries(t *testing.T) {
	runStr(t, []strCase{
		{"empty", Series(""), ""},
		{"no dots", Series("plain"), "plain"},
		{"latency step", Series("a.b.latency_nano"), "a / b"},
		{"other measure", Series("a.b.ttfb_nano"), "a / b (ttfb)"},
		{"dotted step", Series("a.b.c.latency_nano"), "a / b.c"},
		{"from window", Series("a.b.latency_nano@5s.."), "a / b, from 5s"},
		{"until window", Series("a.b.latency_nano@..10s"), "a / b, until 10s"},
		{"closed window", Series("a.b.latency_nano@5s..10s"), "a / b, 5s to 10s"},
		{"journey", Series("journey_nano:checkout"), "checkout journey"},
	})
}

func TestPlural(t *testing.T) {
	runStr(t, []strCase{
		{"zero", Plural(0, "journey", "journeys"), "0 journeys"},
		{"one", Plural(1, "step", "steps"), "1 step"},
		{"many", Plural(2, "step", "steps"), "2 steps"},
	})
}

func TestNamedCheckWindows(t *testing.T) {
	for key, want := range map[string]string{"checks.shop.payment@ok": "checks.shop.payment@ok", "window.5s..10s.checks.shop.payment@ok": "checks.shop.payment@ok, 5s to 10s", "window.5s...checks": "checks, from 5s"} {
		if got := Series(key); got != want {
			t.Errorf("%s: got %q, want %q", key, got, want)
		}
	}
}

// A fleet's per-worker validity record, worker:<id>:<signal>, reads with
// the worker named and the inner signal's label and unit.
func TestWorkerSignalLabelAndUnit(t *testing.T) {
	if got := SignalLabel("worker:w1:p99_scheduler_lag"); got != "Worker w1: Scheduler lag p99" {
		t.Fatalf("label %q", got)
	}
	if got := SignalUnit("worker:w1:p99_scheduler_lag"); got != UnitNanos {
		t.Fatalf("unit %v", got)
	}
	if got := SignalUnit("worker:w1:missed_arrival_rate"); got != UnitFraction {
		t.Fatalf("unit %v", got)
	}
	if got := SignalLabel("worker_failover"); got != "Worker failovers" {
		t.Fatalf("label %q", got)
	}
}
