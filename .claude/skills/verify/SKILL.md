---
name: verify
description: Run Typhon the way a user does to check a change works, from a fresh clone, without a screen. Use after changing anything a user can see (CLI, scenario YAML, runs, verdicts, reports) and before saying a change is done.
---

Tests passing is not the same as the tool working. After a change, build the
binary, run it against the bundled mock server, and look at what a user would
see. Work in a scratch directory outside the repository so no output gets
committed.

## Build and start the system under test

```bash
go build -o /tmp/typhon ./cmd/typhon
/tmp/typhon mock-server > /tmp/mock.log 2>&1 &   # HTTP :8080, gRPC :50051, WebSocket /ws/chat
```

The mock server's own measurements are at `curl -s 127.0.0.1:8080/mock/stats`
(clear them with `POST /mock/reset`). Compare them with what Typhon reports
when a change touches latency, counts or errors: the two should agree.

## Exercise the change

Start from the starter scenario, then change it to reach the code you touched:

```bash
cd "$(mktemp -d)"
/tmp/typhon init demo && cd demo
sed -i 's/hardEnd: 30s/hardEnd: 5s/' scenario.yaml   # a short run is enough
/tmp/typhon validate scenario.yaml
/tmp/typhon run scenario.yaml --html report.html --out ev; echo "exit=$?"
/tmp/typhon report ev                                  # verdict JSON
```

Pick what matches the change:

- Scenario syntax or the compiler: `validate`, `compile`, `debug` on a
  scenario that uses the new syntax, plus the closest file in
  `examples/scenarios/`.
- Runs, workloads, thresholds, verdicts: `run` and read the summary table and
  the exit code (0 pass, 1 an objective failed, 2 invalid run, 3 tool or
  config error; see docs/guide.md "Verdicts and exit codes").
- Reports: open `report.html` with Playwright (Chromium is preinstalled) and
  take a screenshot; check the section you changed renders with real numbers.
- Distributed mode: `/tmp/typhon local scenario.yaml --processes 2` runs a
  controller and two worker processes in one command.
- Other protocols: the mock server also serves gRPC, WebSocket, Pub/Sub and
  Temporal; `typhon mock-server --help` lists the endpoints.

## Try something that should fail

Every check includes one case that must fail, and the failure must be clear
to a user. For example, tighten a threshold (`p99: "<1ms"`) and expect exit 1
with `✗ FAIL` naming the step; or give `validate` a scenario with an unknown
`op:` and expect exit 3 with a file:line:column message.

## Report

Show the commands you ran and the relevant output (summary lines, exit codes,
a screenshot path for HTML). Say plainly if something could not be checked,
and why. Stop the mock server when done (`kill %1` or by its pid).
