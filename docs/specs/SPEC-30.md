# SPEC-30: Capacity discovery

**Milestone:** M5  
**Depends on:** SPEC-10, SPEC-14, SPEC-29

## Scope

Search for the highest offered rate that still meets an objective. The probe is injected so the search does not embed the scheduler. A thin helper builds a probe from `run.Execute` exit status for callers that want a real plan.

## Interfaces

Package `capacity`.

```text
Probe func(ctx context.Context, rate float64) (ok bool, detail string)
Discover(ctx, low, high float64, rounds int, probe Probe) (Result, error)
```

`Result` holds `Low`, `High`, `Knee` (highest rate whose probe returned ok), and `Steps` of rate plus ok.

Search is binary: each round probes the midpoint. Ok raises the lower bound to the midpoint. Not ok lowers the upper bound. `rounds < 1` means 8. `low < 0` or `high <= low` returns an error. A cancelled context stops and returns `ctx.Err()` with the steps already taken.

`ExecuteProbe(plan, base run.Config, window time.Duration)` returns a `Probe` that sets `MaxArrivals` to `rate * window.Seconds()` (at least 1) and `HardEnd` to `window`, then treats exit code 0 as ok.

## Behaviour

- Knee stays 0 when every probe fails, including the implicit check of `low` on the first round (the first probe is the midpoint, not low). After the loop, if the lower bound was raised, knee is the lower bound. If the first probes fail and low was never confirmed, knee is 0.
- The function does not import adapter clients.

## Acceptance

- A probe that is ok at rate `<= 50` returns a knee within 5% of 50 after 10 rounds over `[1,100]`.
- A probe that always fails returns knee 0 and a full step list.
- Context cancellation returns `context.DeadlineExceeded` or `Canceled`.

## Tasks

- [ ] Binary search.
- [ ] ExecuteProbe wrapper.
- [ ] Tests with a fake probe.
