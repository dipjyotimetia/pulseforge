package cel

import (
	"errors"
	"math"
	"regexp"
	"strings"
	"testing"

	"cel.dev/cel-go/common/types"
	"cel.dev/cel-go/common/types/ref"
)

func newEnv(t *testing.T) *Env {
	t.Helper()
	env, err := NewEnv()
	if err != nil {
		t.Fatal(err)
	}
	return env
}

func TestBuiltinsEval(t *testing.T) {
	env := newEnv(t)
	tests := []struct {
		expr string
		want any
	}{
		{`sha256("")`, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},
		{`hmac_sha256("key", "The quick brown fox jumps over the lazy dog")`, "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"},
		{`base64_encode("hello")`, "aGVsbG8="},
		{`base64_encode("")`, ""},
		{`base64_decode("aGVsbG8=")`, "hello"},
		{`hex_encode("hi")`, "6869"},
		{`hex_decode("6869")`, "hi"},
		{`hex_decode(hex_encode("round trip"))`, "round trip"},
		{`url_encode("a&b=c d+é")`, "a%26b%3Dc+d%2B%C3%A9"},
		{`url_encode("plain")`, "plain"},
		{`url_path_escape("a/b c")`, "a%2Fb%20c"},
		{`format_time_unix_nano(0, "2006-01-02T15:04:05Z07:00")`, "1970-01-01T00:00:00Z"},
		{`format_time_unix_nano(1500000000, "05.000")`, "01.500"},
		{`uuid_from_seed(1, 2, 3) == uuid_from_seed(1, 2, 3)`, true},
		{`uuid_from_seed(1, 2, 3) != uuid_from_seed(1, 2, 4)`, true},
		{`seeded_random(1, 2, 3) >= 0.0 && seeded_random(1, 2, 3) < 1.0`, true},
	}
	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			got, err := Eval(env, tt.expr, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("got %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestBuiltinsRuntimeErrors(t *testing.T) {
	env := newEnv(t)
	tests := []struct {
		expr, want string
	}{
		{`base64_decode("!!!")`, "base64_decode: illegal base64 data"},
		{`hex_decode("zz")`, "hex_decode: encoding/hex: invalid byte"},
		{`hex_decode("abc")`, "hex_decode: encoding/hex: odd length"},
	}
	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			_, err := Eval(env, tt.expr, nil)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want error containing %q", err, tt.want)
			}
			if errors.Is(err, ErrCostLimit) {
				t.Fatalf("%v should not match ErrCostLimit", err)
			}
		})
	}
}

func TestDeterministicUUIDShape(t *testing.T) {
	shape := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	seen := map[string]bool{}
	for _, in := range [][3]int64{{0, 0, 0}, {1, 0, 0}, {0, 1, 0}, {0, 0, 1}, {-1, -1, -1}, {math.MaxInt64, 3, 9}} {
		u := deterministicUUID(in[0], in[1], in[2])
		if !shape.MatchString(u) {
			t.Fatalf("%v: %q is not a v4-shaped uuid", in, u)
		}
		if u != deterministicUUID(in[0], in[1], in[2]) {
			t.Fatalf("%v: not deterministic", in)
		}
		if seen[u] {
			t.Fatalf("%v: duplicate uuid %q", in, u)
		}
		seen[u] = true
	}
}

func TestRandomUUID(t *testing.T) {
	shape := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	a, err := RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	b, err := RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	if !shape.MatchString(a) || !shape.MatchString(b) || a == b {
		t.Fatalf("RandomUUID gave %q and %q", a, b)
	}
}

// The bindings are called directly: the type checker keeps CEL programs
// from reaching the wrong-type and arity branches.
func TestBuiltinBindingsRejectWrongTypes(t *testing.T) {
	i := types.Int(1)
	s := types.String("x")
	tests := []struct {
		name string
		got  ref.Val
		want string
	}{
		{"sha256", sha256Fn(i), "sha256: string required"},
		{"hmac_sha256 key", hmacSHA256Fn(i, s), "hmac_sha256: string key and message required"},
		{"hmac_sha256 msg", hmacSHA256Fn(s, i), "hmac_sha256: string key and message required"},
		{"base64_encode", base64EncodeFn(i), "base64_encode: string required"},
		{"base64_decode", base64DecodeFn(i), "base64_decode: string required"},
		{"hex_encode", hexEncodeFn(i), "hex_encode: string required"},
		{"hex_decode", hexDecodeFn(i), "hex_decode: string required"},
		{"format_time ts", formatTimeUnixNanoFn(s, s), "format_time_unix_nano: int timestamp and string layout required"},
		{"format_time layout", formatTimeUnixNanoFn(i, i), "format_time_unix_nano: int timestamp and string layout required"},
		{"uuid arity", uuidFromSeedFn(i, i), "uuid_from_seed: expected 3 arguments"},
		{"uuid type", uuidFromSeedFn(i, s, i), "uuid_from_seed: int arguments required"},
		{"seeded_random arity", seededRandomFn(), "seeded_random: expected 3 arguments"},
		{"seeded_random type", seededRandomFn(i, i, s), "seeded_random: int arguments required"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !types.IsError(tt.got) {
				t.Fatalf("got %v, want an error value", tt.got)
			}
			if msg := tt.got.(*types.Err).Error(); !strings.Contains(msg, tt.want) {
				t.Fatalf("got %q, want %q", msg, tt.want)
			}
		})
	}
}

// Each binding refuses input whose output would pass MaxBuiltinOutputBytes
// before it allocates the output.
func TestBuiltinBindingsOutputBounds(t *testing.T) {
	over := func(n int) types.String { return types.String(strings.Repeat("a", n)) }
	hexLimit := MaxBuiltinOutputBytes / 2
	b64Limit := MaxBuiltinOutputBytes / 4 * 3
	tests := []struct {
		name     string
		got      ref.Val
		tooLarge bool
	}{
		{"hex_encode at limit", hexEncodeFn(over(hexLimit)), false},
		{"hex_encode over limit", hexEncodeFn(over(hexLimit + 1)), true},
		{"base64_encode at limit", base64EncodeFn(over(b64Limit)), false},
		{"base64_encode over limit", base64EncodeFn(over(b64Limit + 1)), true},
		{"hex_decode over limit", hexDecodeFn(over(2*MaxBuiltinOutputBytes + 2)), true},
		{"base64_decode over limit", base64DecodeFn(over(MaxBuiltinOutputBytes/3*4 + 8)), true},
		{"format_time layout at limit", formatTimeUnixNanoFn(types.Int(0), types.String(strings.Repeat("x", MaxBuiltinOutputBytes/2))), false},
		{"format_time layout over limit", formatTimeUnixNanoFn(types.Int(0), types.String(strings.Repeat("x", MaxBuiltinOutputBytes/2+1))), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isErr := types.IsError(tt.got)
			if isErr != tt.tooLarge {
				t.Fatalf("error = %v (%v), want %v", isErr, tt.got, tt.tooLarge)
			}
			if isErr && !strings.Contains(tt.got.(*types.Err).Error(), "output exceeds") {
				t.Fatalf("unexpected error %v", tt.got)
			}
			if !isErr {
				if n := len(tt.got.(types.String)); n > MaxBuiltinOutputBytes {
					t.Fatalf("output %d bytes exceeds cap", n)
				}
			}
		})
	}
}

func TestErrCostLimit(t *testing.T) {
	env := newEnv(t)
	t.Run("static estimate", func(t *testing.T) {
		_, err := env.Compile(strings.Repeat("hex_encode(", 20) + `"ab"` + strings.Repeat(")", 20))
		if !errors.Is(err, ErrCostLimit) {
			t.Fatalf("got %v, want ErrCostLimit", err)
		}
		if !strings.HasPrefix(err.Error(), "expression cost limit exceeded") {
			t.Fatalf("message changed: %q", err)
		}
	})
	t.Run("runtime tracker", func(t *testing.T) {
		big := strings.Repeat("x", 64<<10)
		_, err := env.EvalWithBudget("sha256(slots[0])", map[string]any{"slots": []string{big}}, DefaultStepBudget)
		if !errors.Is(err, ErrCostLimit) {
			t.Fatalf("got %v, want ErrCostLimit", err)
		}
		if !strings.Contains(err.Error(), "cost limit") {
			t.Fatalf("message changed: %q", err)
		}
	})
	t.Run("other errors", func(t *testing.T) {
		if _, err := env.Compile("nope"); err == nil || errors.Is(err, ErrCostLimit) {
			t.Fatalf("got %v, want a non cost-limit error", err)
		}
	})
}

func TestOutSize(t *testing.T) {
	tests := []struct {
		overload string
		in, want uint64
		ok       bool
	}{
		{"sha256_string", 1 << 30, 64, true},
		{"hmac_sha256_string_string", 0, 64, true},
		{"uuid_from_seed_int_int_int", 0, 36, true},
		{"seeded_random_int_int_int", 99, 0, true},
		{"hex_encode_string", 10, 20, true},
		{"hex_encode_string", math.MaxUint64, MaxBuiltinOutputBytes, true},
		{"hex_decode_string", 10, 5, true},
		{"base64_encode_string", 4, 8, true},
		{"base64_encode_string", 3, 4, true},
		{"base64_decode_string", 8, 6, true},
		{"format_time_unix_nano_int_string", 4, 8, true},
		{"size_string", 4, 0, false},
	}
	for _, tt := range tests {
		got, ok := outSize(tt.overload, tt.in)
		if got != tt.want || ok != tt.ok {
			t.Errorf("outSize(%s, %d) = %d, %v; want %d, %v", tt.overload, tt.in, got, ok, tt.want, tt.ok)
		}
	}
}

func TestSat(t *testing.T) {
	if got := sat(math.MaxUint64, 1); got != math.MaxUint64 {
		t.Fatalf("sat overflow = %d", got)
	}
	if got := sat(2, 3); got != 5 {
		t.Fatalf("sat(2,3) = %d", got)
	}
}
