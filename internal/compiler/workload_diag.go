package compiler

import "github.com/dipjyotimetia/pulseforge/internal/engine/scheduler"

// checkUsersDuration reports a bad users.think or users.rampUp in the
// author's words, at the field that holds it, before it is folded into the
// scheduler's internal workload token (whose error would quote that token).
func (b *builder) checkUsersDuration(users *yNode, field, key, text string) bool {
	if text == "" {
		return true
	}
	if err := scheduler.ValidateWorkload("vus:1," + key + "=" + text); err != nil {
		want := "a duration like 30s"
		if key == "think" {
			want = "a duration like 1s or a range like 1s-3s"
		}
		b.diagf(users.get(key), "PF016", field+"."+key, "%s %q must be %s", key, text, want)
		return false
	}
	return true
}
