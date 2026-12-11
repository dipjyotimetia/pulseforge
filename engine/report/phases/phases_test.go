package phases

import (
	"reflect"
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
)

func hist(vals ...int64) *hdr.Histogram {
	h := iev.NewLatencyHistogram()
	for _, v := range vals {
		_ = h.RecordValue(v)
	}
	return h
}

func TestParseKey(t *testing.T) {
	names := Names{Steps: [][2]string{{"api", "GET /v1.2/users"}}, Scenarios: []string{"web.v2", "web"}}
	tests := []struct {
		key                   string
		phase, scenario, step string
		ok                    bool
	}{
		{"phase_nano:dns", "dns", "", "", true},
		{"phase_nano:waiting:shop.pay", "waiting", "shop", "pay", true},                       // the engine's form
		{"phase_nano:waiting:shop/pay", "waiting", "shop", "pay", true},                       // the contract's first spelling
		{"phase_nano:waiting:api.GET /v1.2/users", "waiting", "api", "GET /v1.2/users", true}, // a known step
		{"phase_nano:tls:web.v2.login", "tls", "web.v2", "login", true},                       // longest known scenario
		{"phase_nano:tls:web.home", "tls", "web", "home", true},
		{"phase_nano:tls:a.b.c", "tls", "a", "b.c", true}, // unknown: first '.'
		{"phase_nano:", "", "", "", false},
		{"phase_nano::shop.pay", "", "", "", false},
		{"phase_nano:dns:shop", "", "", "", false},
		{"phase_nano:dns:.pay", "", "", "", false},
		{"phase_nano:dns@5s..", "", "", "", false},
		{"shop.pay.latency_nano", "", "", "", false},
		{"journey_nano:shop", "", "", "", false},
	}
	for _, tt := range tests {
		p, sc, st, ok := ParseKey(tt.key, names)
		if p != tt.phase || sc != tt.scenario || st != tt.step || ok != tt.ok {
			t.Errorf("ParseKey(%q) = %q %q %q %v", tt.key, p, sc, st, ok)
		}
	}
	if Key("dns", "", "") != "phase_nano:dns" || Key("dns", "shop", "pay") != "phase_nano:dns:shop.pay" {
		t.Error("Key")
	}
}

func TestSortCanonicalThenExtras(t *testing.T) {
	names := []string{"zeta", "receiving", "tls", "alpha", "blocked", "waiting", "dns", "sending", "connect"}
	Sort(names)
	want := []string{"blocked", "dns", "connect", "tls", "sending", "waiting", "receiving", "alpha", "zeta"}
	if !reflect.DeepEqual(names, want) {
		t.Errorf("got %v, want %v", names, want)
	}
}

// Values in the histogram's lowest (1us) bucket are 0: a reused
// connection's connect phase is recorded as 0 or 1us and must not show as
// "0.001 ms".
func TestFloor(t *testing.T) {
	st, ok := Of("connect", hist(0, 0, 500, 1000, 1023))
	if !ok || st.Count != 5 || st.Avg != 0 || st.Min != 0 || st.Med != 0 || st.P99 != 0 || st.Max != 0 {
		t.Errorf("all within the floor: %+v", st)
	}
	st, _ = Of("connect", hist(0, 0, 0, 2_000_000))
	if st.Med != 0 || st.Max < 1_990_000 || st.Avg < 490_000 || st.Avg > 510_000 {
		t.Errorf("mixed: %+v (a mean over zeros is a real mean)", st)
	}
	if _, ok := Of("x", nil); ok {
		t.Error("nil histogram")
	}
	if _, ok := Of("x", hist()); ok {
		t.Error("empty histogram")
	}
}

func TestCollect(t *testing.T) {
	hists := map[string]*hdr.Histogram{
		"phase_nano:waiting":                 hist(10e6, 20e6),
		"phase_nano:connect":                 hist(0, 3e6),
		"phase_nano:quic_handshake":          hist(1e6),
		"phase_nano:waiting:shop.pay":        hist(20e6),
		"phase_nano:connect:shop.pay":        hist(3e6),
		"phase_nano:waiting:browse.home":     hist(10e6),
		"phase_nano:connect:browse/home":     hist(0), // the other spelling, same step
		"phase_nano:quic_handshake:zz.extra": hist(1e6),
		"phase_nano:blocked:browse.home":     hist(), // empty: ignored
		"shop.pay.latency_nano":              hist(30e6),
	}
	b := Collect(hists, Names{Steps: [][2]string{{"browse", "home"}, {"shop", "pay"}}})
	if want := []string{"connect", "waiting", "quic_handshake"}; !reflect.DeepEqual(b.Names, want) {
		t.Fatalf("names %v, want %v", b.Names, want)
	}
	if len(b.Run) != 3 || b.Run[0].Phase != "connect" || b.Run[1].Phase != "waiting" || b.Run[1].Count != 2 {
		t.Fatalf("run %+v", b.Run)
	}
	var labels []string
	for _, s := range b.Steps {
		labels = append(labels, s.Label())
	}
	if want := []string{"browse / home", "shop / pay", "zz / extra"}; !reflect.DeepEqual(labels, want) {
		t.Fatalf("steps %v, want plan order then by name", labels)
	}
	if c, ok := b.Steps[0].Get("connect"); !ok || c.Max != 0 {
		t.Errorf("browse/home connect %+v", c)
	}
	if tot := b.Steps[1].Total(); tot < 22.9e6 || tot > 23.1e6 {
		t.Errorf("shop/pay total %v, want about 23ms", tot)
	}
	if b.Empty() || !(Collect(map[string]*hdr.Histogram{"a.b.latency_nano": hist(1)}, Names{})).Empty() {
		t.Error("Empty")
	}
}

// Without run-wide keys (partial evidence), run-wide phases merge the
// steps' histograms.
func TestCollectMergesStepsWhenRunWideMissing(t *testing.T) {
	b := Collect(map[string]*hdr.Histogram{
		"phase_nano:waiting:a.x": hist(10e6),
		"phase_nano:waiting:b.y": hist(30e6),
	}, Names{})
	if len(b.Run) != 1 || b.Run[0].Count != 2 || b.Run[0].Avg < 19.9e6 || b.Run[0].Avg > 20.1e6 {
		t.Errorf("run %+v", b.Run)
	}
}
