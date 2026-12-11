package humanize

import "testing"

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
