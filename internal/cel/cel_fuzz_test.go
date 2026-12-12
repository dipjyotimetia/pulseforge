package cel

import (
	"testing"
	"time"
)

// FuzzEvalBounded evaluates arbitrary expressions over arbitrary slots. An
// expression must not panic, and the step budget must bound its run time.
func FuzzEvalBounded(f *testing.F) {
	for _, s := range []string{
		"sha256(slots[0])",
		"hmac_sha256(slots[0], slots[1]) == hex_encode(slots[1])",
		"base64_decode(base64_encode(slots[0])) == slots[0]",
		"hex_decode(hex_encode(slots[1])).size() > 0",
		"format_time_unix_nano(arrival_index, '2006-01-02T15:04:05.000000000Z07:00 Monday January')",
		"uuid_from_seed(seed, shard, arrival_index)",
		"seeded_random(seed, shard, arrival_index) < 1.0",
		"slots.map(s, s + s).exists(x, x.contains(slots[0]))",
		"slots[0].matches('^(a+)+$')",
		"[1,2,3].map(x, [x,x,x].map(y, y*y)).size()",
		"string(int(slots[1]) * 2)",
	} {
		f.Add(s, "abc", "123")
	}
	env, err := NewEnv()
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, expr, a, b string) {
		start := time.Now()
		_, _ = Eval(env, expr, map[string]any{
			"seed": int64(1), "shard": int64(0), "arrival_index": int64(7),
			"slots": []string{a, b},
		})
		if d := time.Since(start); d > 2*time.Second {
			t.Fatalf("expression %q took %v under the step budget", expr, d)
		}
	})
}
