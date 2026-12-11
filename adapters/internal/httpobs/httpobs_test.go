package httpobs

import (
	"crypto/tls"
	"net/http/httptrace"
	"testing"
)

var canonical = []string{PhaseBlocked, PhaseDNS, PhaseConnect, PhaseTLS, PhaseSending, PhaseWaiting, PhaseReceiving}

// fakeTrace drives a phaseTrace's hooks at chosen clock values.
type fakeTrace struct {
	clk int64
	p   *Trace
	ct  *httptrace.ClientTrace
}

func newFakeTrace() *fakeTrace {
	f := &fakeTrace{}
	f.p = New(func() int64 { return f.clk })
	f.ct = f.p.ClientTrace()
	return f
}

func (f *fakeTrace) at(t int64, hook func()) *fakeTrace {
	f.clk = t
	hook()
	return f
}

func (f *fakeTrace) dnsStart(t int64) *fakeTrace {
	return f.at(t, func() { f.ct.DNSStart(httptrace.DNSStartInfo{}) })
}
func (f *fakeTrace) dnsDone(t int64) *fakeTrace {
	return f.at(t, func() { f.ct.DNSDone(httptrace.DNSDoneInfo{}) })
}
func (f *fakeTrace) getConn(t int64) *fakeTrace { return f.at(t, func() { f.ct.GetConn("h:80") }) }
func (f *fakeTrace) connStart(t int64) *fakeTrace {
	return f.at(t, func() { f.ct.ConnectStart("tcp", "a") })
}
func (f *fakeTrace) connDone(t int64) *fakeTrace {
	return f.at(t, func() { f.ct.ConnectDone("tcp", "a", nil) })
}
func (f *fakeTrace) tlsStart(t int64) *fakeTrace { return f.at(t, f.ct.TLSHandshakeStart) }
func (f *fakeTrace) tlsDone(t int64) *fakeTrace {
	return f.at(t, func() { f.ct.TLSHandshakeDone(tls.ConnectionState{}, nil) })
}
func (f *fakeTrace) gotConn(t int64, reused bool) *fakeTrace {
	return f.at(t, func() { f.ct.GotConn(httptrace.GotConnInfo{Reused: reused}) })
}
func (f *fakeTrace) wrote(t int64) *fakeTrace {
	return f.at(t, func() { f.ct.WroteRequest(httptrace.WroteRequestInfo{}) })
}
func (f *fakeTrace) first(t int64) *fakeTrace { return f.at(t, f.ct.GotFirstResponseByte) }

func wantPhases(t *testing.T, got map[string]int64, want map[string]int64) {
	t.Helper()
	if len(got) != len(canonical) {
		t.Fatalf("phases %v: want exactly the %d canonical names", got, len(canonical))
	}
	for _, k := range canonical {
		if got[k] != want[k] {
			t.Fatalf("%s = %d, want %d (all: %v)", k, got[k], want[k], got)
		}
	}
}

func TestPhaseTraceSequences(t *testing.T) {
	tests := []struct {
		name  string
		drive func(f *fakeTrace)
		done  int64
		want  map[string]int64
	}{{
		// The adapter resolves the name while authorizing (before
		// GetConn); the resolver's own report nests inside its own.
		name: "new TLS connection",
		drive: func(f *fakeTrace) {
			f.dnsStart(100).dnsStart(101).dnsDone(149).dnsDone(150)
			f.getConn(160).connStart(170).connDone(200).tlsStart(205).tlsDone(260).gotConn(262, false)
			f.wrote(270).first(400)
		},
		done: 450,
		want: map[string]int64{PhaseBlocked: 10, PhaseDNS: 50, PhaseConnect: 30, PhaseTLS: 55, PhaseSending: 8, PhaseWaiting: 130, PhaseReceiving: 50},
	}, {
		// A background dial that lost the race to an idle connection
		// fires hooks after GotConn: they are not this request's time.
		name: "reused connection",
		drive: func(f *fakeTrace) {
			f.getConn(100).gotConn(130, true)
			f.connStart(131).connDone(140).dnsStart(141).dnsDone(142)
			f.wrote(150).first(300)
		},
		done: 310,
		want: map[string]int64{PhaseBlocked: 30, PhaseSending: 20, PhaseWaiting: 150, PhaseReceiving: 10},
	}, {
		// The authorization lookup (cache expired) before a reused
		// connection: not dns, which is 0 on reuse, but blocked.
		name: "lookup before reused connection",
		drive: func(f *fakeTrace) {
			f.dnsStart(90).dnsDone(100)
			f.getConn(100).gotConn(130, true).wrote(150).first(300)
		},
		done: 310,
		want: map[string]int64{PhaseBlocked: 10 + 30, PhaseSending: 20, PhaseWaiting: 150, PhaseReceiving: 10},
	}, {
		// A dial attempt that lost the race but whose hooks fired
		// before GotConn(reused) is dropped too.
		name: "dial raced by idle connection",
		drive: func(f *fakeTrace) {
			f.getConn(100).connStart(110).gotConn(120, true).connDone(130)
			f.wrote(125).first(200)
		},
		done: 200,
		want: map[string]int64{PhaseBlocked: 20, PhaseSending: 5, PhaseWaiting: 75},
	}, {
		// Two addresses tried: connect runs from the first attempt to
		// the last one's end.
		name: "second address",
		drive: func(f *fakeTrace) {
			f.getConn(100).connStart(100).connDone(110).connStart(111).connDone(140).gotConn(141, false)
			f.wrote(150).first(160)
		},
		done: 170,
		want: map[string]int64{PhaseConnect: 40, PhaseSending: 9, PhaseWaiting: 10, PhaseReceiving: 10},
	}, {
		// Redirect: hop 1 new connection, hop 2 to a new host (looked up
		// while authorizing the redirect), all phases summed.
		name: "redirect summed",
		drive: func(f *fakeTrace) {
			f.getConn(100).connStart(105).connDone(120).gotConn(121, false).wrote(125).first(200)
			f.dnsStart(210).dnsDone(230)
			f.getConn(240).connStart(242).connDone(260).gotConn(261, false).wrote(263).first(300)
		},
		done: 350,
		want: map[string]int64{
			PhaseBlocked: 5 + 2, PhaseDNS: 20, PhaseConnect: 15 + 18, PhaseSending: 4 + 2,
			PhaseWaiting: 75 + 37, PhaseReceiving: 10 + 50,
		},
	}, {
		// Redirect on the same connection: hop 1 receiving ends at hop 2's
		// GetConn.
		name: "redirect reused",
		drive: func(f *fakeTrace) {
			f.getConn(100).gotConn(101, true).wrote(102).first(150)
			f.getConn(170).gotConn(171, true).wrote(172).first(200)
		},
		done: 220,
		want: map[string]int64{PhaseBlocked: 2, PhaseSending: 2, PhaseWaiting: 48 + 28, PhaseReceiving: 20 + 20},
	}, {
		// Expect: 100-continue: the first byte (the interim 100) comes
		// before the body is written; nothing is counted twice.
		name: "100 continue",
		drive: func(f *fakeTrace) {
			f.getConn(100).gotConn(101, true).first(150).wrote(180)
		},
		done: 250,
		want: map[string]int64{PhaseBlocked: 1, PhaseSending: 79, PhaseReceiving: 70},
	}, {
		name: "timeout waiting",
		drive: func(f *fakeTrace) {
			f.getConn(100).gotConn(101, true).wrote(110)
		},
		done: 1000,
		want: map[string]int64{PhaseBlocked: 1, PhaseSending: 9, PhaseWaiting: 890},
	}, {
		name: "timeout connecting",
		drive: func(f *fakeTrace) {
			f.getConn(100).connStart(120)
		},
		done: 500,
		want: map[string]int64{PhaseBlocked: 20, PhaseConnect: 380},
	}, {
		name: "timeout in TLS",
		drive: func(f *fakeTrace) {
			f.getConn(100).connStart(110).connDone(120).tlsStart(121)
		},
		done: 300,
		want: map[string]int64{PhaseBlocked: 10, PhaseConnect: 10, PhaseTLS: 179},
	}, {
		name: "timeout in pool",
		drive: func(f *fakeTrace) {
			f.getConn(100)
		},
		done: 300,
		want: map[string]int64{PhaseBlocked: 200},
	}, {
		name: "timeout in dns",
		drive: func(f *fakeTrace) {
			f.dnsStart(100)
		},
		done: 300,
		want: map[string]int64{PhaseDNS: 200},
	}, {
		// Hooks of a dial left running after the op ended are clamped.
		name: "late hooks clamped",
		drive: func(f *fakeTrace) {
			f.getConn(100).connStart(110).connDone(900)
		},
		done: 300,
		want: map[string]int64{PhaseBlocked: 10, PhaseConnect: 190},
	}, {
		name:  "nothing reached the wire",
		drive: func(*fakeTrace) {},
		done:  300,
		want:  map[string]int64{},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFakeTrace()
			tt.drive(f)
			got := f.p.Phases(tt.done)
			wantPhases(t, got, tt.want)
		})
	}
}
