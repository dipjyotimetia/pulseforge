package grpcobs

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
)

// script drives a Handler and a Call with a fake clock: at(t) sets the
// clock to base+t nanoseconds.
type script struct {
	base time.Time
	h    *Handler
	c    *Call
	ctx  context.Context
}

func newScript(t *testing.T) *script {
	base := time.Now()
	s := &script{base: base, h: &Handler{}, c: &Call{}}
	s.ctx = WithCall(context.Background(), s.c)
	old := now
	t.Cleanup(func() { now = old })
	return s
}

func (s *script) at(ns int64) time.Time {
	tm := s.base.Add(time.Duration(ns))
	now = func() time.Time { return tm }
	return tm
}

func (s *script) rpc(ns int64, st stats.RPCStats) {
	s.at(ns)
	s.h.HandleRPC(s.ctx, st)
}

func (s *script) mono(t time.Time) int64 { return int64(t.Sub(s.base)) }

func TestPhases(t *testing.T) {
	tests := []struct {
		name  string
		drive func(s *script)
		done  int64
		want  map[string]int64
	}{{
		name: "warm unary",
		drive: func(s *script) {
			s.at(100)
			s.c.Begin(s.h, true)
			s.rpc(110, &stats.Begin{BeginTime: s.at(110)})
			s.rpc(130, &stats.OutHeader{})
			s.rpc(140, &stats.OutPayload{SentTime: s.at(140), WireLength: 10})
			s.rpc(300, &stats.InHeader{})
			s.rpc(320, &stats.InPayload{RecvTime: s.at(320), WireLength: 20})
			s.rpc(330, &stats.InTrailer{})
			s.rpc(340, &stats.End{EndTime: s.at(340)})
		},
		done: 350,
		want: map[string]int64{PhaseBlocked: 20, PhaseSending: 10, PhaseWaiting: 160, PhaseReceiving: 40},
	}, {
		// The op found the connection idle; it came up at 200 and the
		// blocked pick completed at 210.
		name: "dialled",
		drive: func(s *script) {
			s.at(100)
			s.c.Begin(s.h, false)
			s.rpc(105, &stats.Begin{BeginTime: s.at(105)})
			s.at(200)
			s.h.HandleConn(context.Background(), &stats.ConnBegin{})
			s.rpc(210, &stats.DelayedPickComplete{})
			s.rpc(215, &stats.OutHeader{})
			s.rpc(220, &stats.OutPayload{SentTime: s.at(220)})
			s.rpc(260, &stats.InHeader{})
			s.rpc(270, &stats.End{EndTime: s.at(270)})
		},
		done: 280,
		want: map[string]int64{PhaseConnect: 110, PhaseBlocked: 5, PhaseSending: 5, PhaseWaiting: 40, PhaseReceiving: 10},
	}, {
		name: "never connected",
		drive: func(s *script) {
			s.at(100)
			s.c.Begin(s.h, false)
			s.rpc(105, &stats.Begin{BeginTime: s.at(105)})
			s.rpc(400, &stats.End{EndTime: s.at(400)})
		},
		done: 410,
		want: map[string]int64{PhaseConnect: 300},
	}, {
		// A stream: replies interleave with later sends; only sends
		// before the first reply are sending.
		name: "bidi",
		drive: func(s *script) {
			s.at(100)
			s.c.Begin(s.h, true)
			s.rpc(100, &stats.Begin{BeginTime: s.at(100)})
			s.rpc(110, &stats.OutHeader{})
			s.rpc(120, &stats.OutPayload{SentTime: s.at(120)})
			s.rpc(200, &stats.InHeader{})
			s.rpc(201, &stats.InPayload{RecvTime: s.at(201)})
			s.rpc(210, &stats.OutPayload{SentTime: s.at(210)})
			s.rpc(300, &stats.InPayload{RecvTime: s.at(300)})
		},
		done: 320, // End came after the op returned
		want: map[string]int64{PhaseBlocked: 10, PhaseSending: 10, PhaseWaiting: 80, PhaseReceiving: 120},
	}, {
		name: "deadline while waiting",
		drive: func(s *script) {
			s.at(100)
			s.c.Begin(s.h, true)
			s.rpc(100, &stats.Begin{BeginTime: s.at(100)})
			s.rpc(110, &stats.OutHeader{})
			s.rpc(120, &stats.OutPayload{SentTime: s.at(120)})
		},
		done: 900,
		want: map[string]int64{PhaseBlocked: 10, PhaseSending: 10, PhaseWaiting: 780},
	}, {
		// Trailers-only answer before the request message went out.
		name: "early status",
		drive: func(s *script) {
			s.at(100)
			s.c.Begin(s.h, true)
			s.rpc(100, &stats.Begin{BeginTime: s.at(100)})
			s.rpc(110, &stats.OutHeader{})
			s.rpc(150, &stats.InTrailer{})
			s.rpc(160, &stats.End{EndTime: s.at(160)})
		},
		done: 170,
		want: map[string]int64{PhaseBlocked: 10, PhaseSending: 40, PhaseReceiving: 10},
	}, {
		name: "late events clamped",
		drive: func(s *script) {
			s.at(100)
			s.c.Begin(s.h, true)
			s.rpc(100, &stats.Begin{BeginTime: s.at(100)})
			s.rpc(110, &stats.OutHeader{})
			s.rpc(120, &stats.OutPayload{SentTime: s.at(120)})
			s.rpc(900, &stats.InHeader{})
		},
		done: 500,
		want: map[string]int64{PhaseBlocked: 10, PhaseSending: 10, PhaseWaiting: 380},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newScript(t)
			tt.drive(s)
			got := s.c.Phases(tt.done, s.mono)
			if len(got) != 5 {
				t.Fatalf("phases %v", got)
			}
			for _, k := range []string{PhaseBlocked, PhaseConnect, PhaseSending, PhaseWaiting, PhaseReceiving} {
				if got[k] != tt.want[k] {
					t.Fatalf("%s = %d, want %d (all %v)", k, got[k], tt.want[k], got)
				}
			}
		})
	}
}

func TestBytes(t *testing.T) {
	s := newScript(t)
	s.c.Begin(s.h, true)
	s.rpc(1, &stats.OutHeader{FullMethod: "/a.B/C", Authority: "h:1", Header: metadata.Pairs("k", "vv")})
	s.rpc(2, &stats.OutPayload{WireLength: 15})
	s.rpc(3, &stats.InHeader{Header: metadata.Pairs("x", "y")})
	s.rpc(4, &stats.InPayload{WireLength: 25})
	s.rpc(5, &stats.InTrailer{Trailer: metadata.Pairs("t", "u")})
	sent, recv := s.c.Bytes()
	pseudo := int64(len(":methodPOST:schemehttps:path/a.B/C:authorityh:1content-typeapplication/grpctetrailers"))
	if want := pseudo + 3 + 15; sent != want {
		t.Fatalf("sent %d, want %d", sent, want)
	}
	if recv != 2+25+2 {
		t.Fatalf("recv %d", recv)
	}
	// RPCs without a Call are ignored.
	(&Handler{}).HandleRPC(context.Background(), &stats.InPayload{WireLength: 9})
}
