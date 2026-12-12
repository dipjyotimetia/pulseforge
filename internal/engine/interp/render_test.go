package interp

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

func TestApplyCapture(t *testing.T) {
	envelope := []byte(`{"status":200,"headers":{"X-Token":"abc","Set-Count":3},"body":"{\"token\":\"t1\",\"items\":[{\"id\":7},{\"id\":8}],\"a/b\":\"slash\",\"m~n\":\"tilde\",\"ok\":true,\"none\":null}"}`)
	tests := []struct {
		name   string
		c      *planv0.Capture
		raw    []byte
		want   string
		wantOK bool
	}{
		{"nil capture", nil, envelope, "", false},
		{"unknown rule type", &planv0.Capture{RuleType: "xpath", Rule: "/a"}, envelope, "", false},
		{"envelope status", &planv0.Capture{RuleType: "json_pointer", Rule: "/status"}, envelope, "200", true},
		{"envelope header", &planv0.Capture{RuleType: "jsonpointer", Rule: "/headers/X-Token"}, envelope, "abc", true},
		{"body field through envelope", &planv0.Capture{RuleType: "json_pointer", Rule: "/token"}, envelope, "t1", true},
		{"explicit body prefix", &planv0.Capture{RuleType: "json_pointer", Rule: "/body/items/1/id"}, envelope, "8", true},
		{"whole body", &planv0.Capture{RuleType: "json_pointer", Rule: "/body"}, envelope, `{"token":"t1","items":[{"id":7},{"id":8}],"a/b":"slash","m~n":"tilde","ok":true,"none":null}`, true},
		{"escaped slash", &planv0.Capture{RuleType: "json_pointer", Rule: "/a~1b"}, envelope, "slash", true},
		{"escaped tilde", &planv0.Capture{RuleType: "json_pointer", Rule: "/m~0n"}, envelope, "tilde", true},
		{"bool value", &planv0.Capture{RuleType: "json_pointer", Rule: "/ok"}, envelope, "true", true},
		{"null value", &planv0.Capture{RuleType: "json_pointer", Rule: "/none"}, envelope, "", true},
		{"object value", &planv0.Capture{RuleType: "json_pointer", Rule: "/items/0"}, envelope, `{"id":7}`, true},
		{"index out of range", &planv0.Capture{RuleType: "json_pointer", Rule: "/items/2"}, envelope, "", false},
		{"leading zero index", &planv0.Capture{RuleType: "json_pointer", Rule: "/items/01"}, envelope, "", false},
		{"negative index", &planv0.Capture{RuleType: "json_pointer", Rule: "/items/-1"}, envelope, "", false},
		{"step into scalar", &planv0.Capture{RuleType: "json_pointer", Rule: "/token/x"}, envelope, "", false},
		{"missing field", &planv0.Capture{RuleType: "json_pointer", Rule: "/nope"}, envelope, "", false},
		{"pointer without slash", &planv0.Capture{RuleType: "json_pointer", Rule: "token"}, envelope, "", false},
		{"header case-insensitive", &planv0.Capture{RuleType: "header", Rule: "x-token"}, envelope, "abc", true},
		{"header number", &planv0.Capture{RuleType: "header", Rule: "set-count"}, envelope, "3", true},
		{"header missing", &planv0.Capture{RuleType: "header", Rule: "x-other"}, envelope, "", false},
		{"header from non-json", &planv0.Capture{RuleType: "header", Rule: "x"}, []byte("plain"), "", false},
		{"body of non-json", &planv0.Capture{RuleType: "body"}, []byte("plain text"), "plain text", true},
		{"body of envelope without body", &planv0.Capture{RuleType: "body"}, []byte(`{"status":204}`), `{"status":204}`, true},
		{"raw json body", &planv0.Capture{RuleType: "body"}, []byte(`{"body":{"k":1}}`), `{"k":1}`, true},
		{"regex group", &planv0.Capture{RuleType: "regex", Rule: `"token":"(\w+)"`}, envelope, "t1", true},
		{"regex whole match", &planv0.Capture{RuleType: "regex", Rule: `t\d`}, envelope, "t1", true},
		{"regex no match", &planv0.Capture{RuleType: "regex", Rule: `zzz`}, envelope, "", false},
		{"regex invalid", &planv0.Capture{RuleType: "regex", Rule: `(`}, envelope, "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := applyCapture(tt.c, tt.raw)
			if got != tt.want || ok != tt.wantOK {
				t.Fatalf("got %q, %v; want %q, %v", got, ok, tt.want, tt.wantOK)
			}
		})
	}
}

func TestUnescapeToken(t *testing.T) {
	tests := map[string]string{
		"plain": "plain",
		"a~1b":  "a/b",
		"a~0b":  "a~b",
		"~01":   "~1",
		"~":     "~",
		"a~2":   "a~2",
		"~1~0":  "/~",
	}
	for in, want := range tests {
		if got := unescapeToken(in); got != want {
			t.Errorf("unescapeToken(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestJSONEscape(t *testing.T) {
	tests := []struct{ in, want string }{
		{"plain", "plain"},
		{"", ""},
		{`q"uote`, `q\"uote`},
		{`back\slash`, `back\\slash`},
		{"new\nline", `new\nline`},
		{"<tag>&", "\\u003ctag\\u003e\\u0026"},
		{"café", "café"},
	}
	for _, tt := range tests {
		if got := jsonEscape(tt.in); got != tt.want {
			t.Errorf("jsonEscape(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestFormatCELAndTruthy(t *testing.T) {
	tests := []struct {
		v      any
		str    string
		strOK  bool
		truthy bool
	}{
		{"x", "x", true, true},
		{"", "", true, false},
		{true, "true", true, true},
		{false, "false", true, false},
		{int(-2), "-2", true, true},
		{int32(0), "0", true, false},
		{int64(9), "9", true, true},
		{uint(0), "0", true, false},
		{uint32(4), "4", true, true},
		{uint64(5), "5", true, true},
		{float32(1.5), "1.5", true, true},
		{float64(0), "0", true, false},
		{[]string{"a"}, "", false, true},
		{nil, "", false, false},
	}
	for _, tt := range tests {
		s, ok := formatCEL(tt.v)
		if s != tt.str || ok != tt.strOK {
			t.Errorf("formatCEL(%#v) = %q, %v; want %q, %v", tt.v, s, ok, tt.str, tt.strOK)
		}
		if got := truthy(tt.v); got != tt.truthy {
			t.Errorf("truthy(%#v) = %v, want %v", tt.v, got, tt.truthy)
		}
	}
}

func TestSecretRefs(t *testing.T) {
	seg := func(uri string) *planv0.TemplateSegment {
		return &planv0.TemplateSegment{Part: &planv0.TemplateSegment_Secret{Secret: uri}}
	}
	lit := &planv0.TemplateSegment{Part: &planv0.TemplateSegment_Literal{Literal: []byte("x")}}
	plan := &planv0.Plan{Templates: []*planv0.Template{
		{Segments: []*planv0.TemplateSegment{lit, seg("secret://env/B"), seg("secret://env/A")}},
		nil,
		{Segments: []*planv0.TemplateSegment{seg("secret://env/A"), seg("secret://file/c")}},
	}}
	want := []string{"secret://env/B", "secret://env/A", "secret://file/c"}
	if got := SecretRefs(plan); !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if got := SecretRefs(nil); got != nil {
		t.Fatalf("nil plan: got %v", got)
	}
}

func TestCaptureRules(t *testing.T) {
	s := &Session{plan: &planv0.Plan{Captures: []*planv0.Capture{
		{RuleType: "json_pointer", Rule: "/a"},
		nil,
		{RuleType: "header", Rule: "X"},
	}}}
	got := s.captureRules([]uint32{0, 1, 2, 9})
	if len(got) != 2 {
		t.Fatalf("got %d rules, want 2 (nil and out-of-range ids skipped)", len(got))
	}
	if got[0].GetJsonPointer() != "/a" || got[1].GetJsonPointer() != "" || got[1].GetRule() != "X" {
		t.Fatalf("rules %v", got)
	}
	if s.captureRules(nil) != nil {
		t.Fatal("no ids should give nil")
	}
}

func TestRenderTemplate(t *testing.T) {
	lit := func(s string) *planv0.TemplateSegment {
		return &planv0.TemplateSegment{Part: &planv0.TemplateSegment_Literal{Literal: []byte(s)}}
	}
	slot := func(i uint32, esc bool) *planv0.TemplateSegment {
		return &planv0.TemplateSegment{Part: &planv0.TemplateSegment_Slot{Slot: i}, JsonEscape: esc}
	}
	secret := func(uri string, esc bool) *planv0.TemplateSegment {
		return &planv0.TemplateSegment{Part: &planv0.TemplateSegment_Secret{Secret: uri}, JsonEscape: esc}
	}
	tests := []struct {
		name   string
		segs   []*planv0.TemplateSegment
		id     uint32
		limit  int
		want   string
		wantOK bool
	}{
		{"literal and slot", []*planv0.TemplateSegment{lit("a="), slot(0, false)}, 0, 64, `a=x"y`, true},
		{"escaped slot", []*planv0.TemplateSegment{lit(`{"v":"`), slot(0, true), lit(`"}`)}, 0, 64, `{"v":"x\"y"}`, true},
		{"secret", []*planv0.TemplateSegment{secret("secret://env/T", false)}, 0, 64, "tok\n", true},
		{"escaped secret", []*planv0.TemplateSegment{secret("secret://env/T", true)}, 0, 64, `tok\n`, true},
		{"unknown secret", []*planv0.TemplateSegment{secret("secret://env/NOPE", false)}, 0, 64, "", false},
		{"slot out of range", []*planv0.TemplateSegment{slot(5, false)}, 0, 64, "", false},
		{"nil segments skipped", []*planv0.TemplateSegment{nil, {}, lit("ok")}, 0, 64, "ok", true},
		{"literal over limit", []*planv0.TemplateSegment{lit("abcdef")}, 0, 5, "", false},
		{"slot over limit", []*planv0.TemplateSegment{lit("ab"), slot(0, false)}, 0, 4, "", false},
		{"secret over limit", []*planv0.TemplateSegment{secret("secret://env/T", false)}, 0, 2, "", false},
		{"template past table", nil, 3, 64, "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &Session{
				plan:    &planv0.Plan{Templates: []*planv0.Template{{Segments: tt.segs}}},
				slots:   []string{`x"y`},
				secrets: map[string]string{"secret://env/T": "tok\n"},
				limit:   tt.limit,
				capture: []byte("stale"),
			}
			ok := s.render(tt.id)
			if ok != tt.wantOK {
				t.Fatalf("render ok = %v, want %v", ok, tt.wantOK)
			}
			if ok && string(s.capture) != tt.want {
				t.Fatalf("capture = %q, want %q", s.capture, tt.want)
			}
		})
	}
}

func TestMemoryCorrelatorAwait(t *testing.T) {
	t.Run("delivered before await", func(t *testing.T) {
		m := NewMemoryCorrelator()
		m.Register("k")
		m.Deliver("k", []byte("p"))
		got, err := m.Await(t.Context(), "k", 0)
		if err != nil || string(got) != "p" {
			t.Fatalf("got %q, %v", got, err)
		}
	})
	t.Run("zero timeout expires", func(t *testing.T) {
		m := NewMemoryCorrelator()
		if _, err := m.Await(t.Context(), "k", 0); !errors.Is(err, ErrAwaitTimeout) {
			t.Fatalf("got %v, want ErrAwaitTimeout", err)
		}
	})
	t.Run("timeout removes waiter", func(t *testing.T) {
		m := NewMemoryCorrelator()
		if _, err := m.Await(t.Context(), "k", time.Millisecond); !errors.Is(err, ErrAwaitTimeout) {
			t.Fatalf("got %v, want ErrAwaitTimeout", err)
		}
		// With the waiter gone, a later delivery is kept for the next Await.
		m.Deliver("k", []byte("late"))
		got, err := m.Await(t.Context(), "k", 0)
		if err != nil || string(got) != "late" {
			t.Fatalf("got %q, %v", got, err)
		}
	})
	t.Run("cancelled context before wait", func(t *testing.T) {
		m := NewMemoryCorrelator()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := m.Await(ctx, "k", time.Hour); !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want context.Canceled", err)
		}
	})
	t.Run("cancelled while waiting", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m := NewMemoryCorrelator()
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() {
				_, err := m.Await(ctx, "k", time.Hour)
				done <- err
			}()
			waitForWaiter(t, m, "k")
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("got %v, want context.Canceled", err)
			}
		})
	})
	t.Run("nil correlator", func(t *testing.T) {
		var m *MemoryCorrelator
		m.Register("k")
		m.Deliver("k", nil)
		if _, err := m.Await(t.Context(), "k", time.Second); !errors.Is(err, ErrAwaitTimeout) {
			t.Fatalf("got %v", err)
		}
	})
}

// waitForWaiter waits until every other goroutine in the synctest bubble is
// blocked, then checks that an Await on key is parked in m. It must run
// inside synctest.Test.
func waitForWaiter(t *testing.T, m *MemoryCorrelator, key string) {
	t.Helper()
	synctest.Wait()
	m.mu.Lock()
	n := len(m.waiters[key])
	m.mu.Unlock()
	if n == 0 {
		t.Fatal("no waiter parked")
	}
}
