# What matters in a review

Typhon measures other systems, so its worst failure is a confident wrong
answer: a run that passes when it should fail, a latency that is too low, an
invalid run reported as valid, or evidence that cannot be trusted later.
Anything that can cause one of those is Important.

Also Important:

- A wire or JSON change to the v0 protobuf contracts (contracts/), or to the
  evidence bundle format, that an existing adapter or bundle would notice.
- Coordinated omission: latency measured from the actual send time instead
  of the intended one, or arrivals dropped without being counted as missed.
- Goroutine, connection or file leaks in the engine, controller or workers,
  and races (CI runs `make test-race`; point at the code path).
- Secrets or tokens written to logs, reports or evidence.
- Anything that lets a scenario reach a host not on its allowlist.

How to report:

- Every claim about behaviour needs a file and line as evidence.
- If a bug is part of a pattern, say so and list the other places.
- Skip go.sum, generated code (`*.pb.go`, `*.connect.go`) and anything CI
  already checks (gofmt, go vet, staticcheck, go fix, buf lint).
- Style and naming are Nits. Report five of those at most.
