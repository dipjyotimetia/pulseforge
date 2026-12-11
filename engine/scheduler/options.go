package scheduler

import (
	"fmt"
	"strings"
	"time"
)

// gracefulMark is the workload option that sets a scenario's graceful stop.
const gracefulMark = "gracefulStop="

// GracefulStop reads a workload's ",gracefulStop=DUR" option: how long the
// scenario's journeys still in flight when its schedule ends may run on
// before they are cancelled. ok is false when the workload does not set it.
func GracefulStop(workload string) (d time.Duration, ok bool, err error) {
	_, d, ok, err = splitGraceful(workload)
	return d, ok, err
}

// WithGracefulStop appends the graceful stop option to a workload.
func WithGracefulStop(workload string, d time.Duration) string {
	return workload + "," + gracefulMark + d.String()
}

// splitGraceful removes the gracefulStop option from a workload string. The
// option may appear once, anywhere after the model.
func splitGraceful(workload string) (rest string, d time.Duration, ok bool, err error) {
	parts := strings.Split(workload, ",")
	kept := parts[:0:0]
	for i, p := range parts {
		val, is := strings.CutPrefix(p, gracefulMark)
		if !is || i == 0 {
			kept = append(kept, p)
			continue
		}
		if ok {
			return "", 0, false, fmt.Errorf("scheduler: gracefulStop set twice in %q", workload)
		}
		d, err = time.ParseDuration(val)
		if err != nil || d < 0 {
			return "", 0, false, fmt.Errorf("scheduler: bad gracefulStop in %q", workload)
		}
		ok = true
	}
	if !ok {
		return workload, 0, false, nil
	}
	return strings.Join(kept, ","), d, true, nil
}

// parseThink reads a think time: a duration ("1s") or a uniform range
// ("1s-3s", like Locust's between(1, 3)).
func parseThink(val string) (lo, hi time.Duration, err error) {
	a, b, isRange := strings.Cut(val, "-")
	lo, err = time.ParseDuration(a)
	if err != nil || lo < 0 {
		return 0, 0, fmt.Errorf("bad think time %q", val)
	}
	if !isRange {
		return lo, lo, nil
	}
	hi, err = time.ParseDuration(b)
	if err != nil || hi < lo {
		return 0, 0, fmt.Errorf("bad think range %q: want MIN-MAX with MIN <= MAX", val)
	}
	return lo, hi, nil
}

// ThinkFor is user's think time after iteration iter: Think, or with a
// range a deterministic uniform draw from [Think, ThinkMax] keyed by the
// run seed, scenario, user and iteration, so a seeded run repeats exactly.
func (v VUs) ThinkFor(seed uint64, scenario uint32, user, iter uint64) time.Duration {
	if v.ThinkMax <= v.Think {
		return v.Think
	}
	h := deriveState(seed, scenario)
	h = splitmix(h ^ user)
	h = splitmix(h ^ iter)
	span := uint64(v.ThinkMax - v.Think)
	return v.Think + time.Duration(h%(span+1))
}

func splitmix(z uint64) uint64 {
	z += 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}
