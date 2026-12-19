package scheduler

import (
	"time"
)

// PlannedLoad is how much load workload designs before elapsed time t of a
// run whose hard end is hardEnd: the mean number of arrivals intended
// before t for an open-loop model, or user-seconds (the integral of the
// user target over [0, t]) for a closed-loop one (closed is then true).
// It is the plan's shape, with no Poisson headroom and no arrival budget:
// the basis for saying what share of a scenario's load a window holds.
// t is clamped to [0, hardEnd].
func PlannedLoad(workload string, hardEnd, t time.Duration) (load float64, closed bool, err error) {
	t = min(max(t, 0), hardEnd)
	if v, ok, verr := ParseVUs(stripGraceful(workload)); ok {
		if verr != nil {
			return 0, true, verr
		}
		return v.userSeconds(t), true, nil
	}
	m, err := parseWorkload(workload)
	if err != nil {
		return 0, false, err
	}
	sec := t.Seconds()
	switch m.kind {
	case modelConstant, modelPoisson:
		return m.rate * sec, false, nil
	case modelRamp:
		return rampOverWindow(m, int64(hardEnd)).prof.arrivalsBy(int64(t)), false, nil
	case modelStages:
		return m.prof.arrivalsBy(int64(t)), false, nil
	case modelClosed:
		if t > 0 {
			return float64(m.closed), false, nil
		}
	}
	return 0, false, nil
}

func stripGraceful(workload string) string {
	if rest, _, _, err := splitGraceful(workload); err == nil {
		return rest
	}
	return workload
}

// userSeconds integrates Target over [0, t]: the target is piecewise
// linear, so each stage contributes its trapezoid.
func (v VUs) userSeconds(t time.Duration) float64 {
	from := float64(v.Start)
	var at time.Duration
	var sum float64
	for _, st := range v.Stages {
		if t <= at {
			return sum
		}
		end := min(at+st.Dur, t)
		to := float64(st.Target)
		frac := float64(end-at) / float64(st.Dur)
		mid := from + (to-from)*frac
		sum += (from + mid) / 2 * (end - at).Seconds()
		if end < at+st.Dur {
			return sum
		}
		from = to
		at += st.Dur
	}
	if t > at {
		sum += from * (t - at).Seconds()
	}
	return sum
}
