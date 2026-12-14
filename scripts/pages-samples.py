#!/usr/bin/env python3
"""Build the Pages reports from two synthetic tests against Typhon's loopback target."""
import argparse
import json
from pathlib import Path
import re
import select
import subprocess
from tempfile import TemporaryDirectory
from urllib.request import Request, urlopen

PLAN = """name: {name}
seed: 17
hardEnd: 3s
allowHosts: [127.0.0.1]
scenarios:
  - name: browse
    {load}
    inFlight: {ceiling}
    steps:
      - {{name: echo, op: http, kind: get, url: "{base}/http/echo", timeout: 1s}}
      - end: true
slos:
  - name: echo-latency
    scenario: browse
    step: echo
    sli: latency
    threshold: 20ms
    objective: 99%
"""


def run(binary, *args, cwd, expected):
    result = subprocess.run([str(binary), *map(str, args)], cwd=cwd, capture_output=True,
                            text=True, timeout=70)
    expected_codes = (expected,) if isinstance(expected, int) else expected
    if result.returncode not in expected_codes:
        raise RuntimeError(f"{args} exited {result.returncode} (expected {expected_codes})\n"
                           f"{result.stdout}\n{result.stderr}")
    return result.returncode


def report(binary, workspace, output, base, name, load, ceiling, code):
    scenario = workspace / f"{name}.yaml"
    scenario.write_text(PLAN.format(name=name, load=load, ceiling=ceiling, base=base),
                        encoding="utf-8")
    evidence = workspace / name
    html = output / f"{name}.html"
    run(binary, "run", scenario, "--out", evidence, "--html", html, cwd=workspace, expected=code)
    summary = json.loads((evidence / "summary.json").read_text())
    objective = next(slo for slo in summary["slos"] if slo["name"] == "echo-latency")
    failed_signals = {signal["signal"] for signal in summary["validity"] if not signal["passed"]}
    if summary["exit_code"] != code or not html.is_file() or not objective["valid"]:
        raise RuntimeError(f"{name}: report, observed SLO samples, or verdict missing")
    if code == 1 and (failed_signals or objective["met"] or not objective["enforced"]):
        raise RuntimeError(f"{name}: expected an enforced SLO miss in a valid run")
    if code == 2 and "in_flight_ceiling_hit" not in failed_signals:
        raise RuntimeError(f"{name}: missing in-flight ceiling validity failure: {failed_signals}")
    print(f"{name}: exit {code}, {objective['valid']} SLO samples, failed validity: {sorted(failed_signals)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--smoke-quickstart", action="store_true", help="also run the unmodified starter")
    args = parser.parse_args()
    binary, output = args.binary.resolve(), args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory() as tmp:
        workspace = Path(tmp)
        server = subprocess.Popen([str(binary), "demo-server", "--listen", "127.0.0.1:0"],
                                  cwd=workspace, stdout=subprocess.PIPE, text=True)
        try:
            if not select.select([server.stdout], [], [], 10)[0]:
                raise RuntimeError("demo-server did not report a bound address")
            address = re.match(r"demo server on (http://127\.0\.0\.1:\d+) ", server.stdout.readline())
            if not address:
                raise RuntimeError("demo-server did not bind to a recognized loopback address")
            base = address.group(1)
            with urlopen(base + "/control/health", timeout=3) as result:
                if json.load(result) != {"status": "ok"}:
                    raise RuntimeError("demo-server did not pass its health check")
            if args.smoke_quickstart:
                run(binary, "init", "demo", "--target", f"{base}/control/health", cwd=workspace, expected=0)
                demo = workspace / "demo"
                code = run(binary, "run", "scenario.yaml", "--html", "report.html",
                           cwd=demo, expected=(0, 2))
                summary = json.loads((demo / "evidence/summary.json").read_text())
                failed = {signal["signal"] for signal in summary["validity"] if not signal["passed"]}
                # Open-loop scheduler lag is a real validity failure and can be
                # observed on a shared CI host. Verify the workflow ran exactly
                # 30 successful requests without treating that run as a pass.
                if (not (demo / "report.html").is_file() or summary["status_codes"] != {"200": 30}
                        or summary["exit_code"] != code
                        or failed != ({"p99_scheduler_lag"} if code == 2 else set())):
                    raise RuntimeError(f"starter did not produce expected localhost evidence: {summary}")
                print(f"quickstart: 30 successful localhost requests and HTML report; exit {code}, "
                      f"failed validity: {sorted(failed)}")
            payload = json.dumps({"latency": {"kind": "fixed", "fixed_ns": 80_000_000}, "rand_seed": 17})
            req = Request(base + "/control/script", data=payload.encode(), method="POST",
                          headers={"Content-Type": "application/json"})
            with urlopen(req, timeout=3) as result:
                if json.load(result)["latency"]["fixed_ns"] != 80_000_000:
                    raise RuntimeError("demo-server did not apply the scripted latency")
            report(binary, workspace, output, base, "objective-failed",
                   "users: {count: 1, think: 100ms}", 4, 1)
            report(binary, workspace, output, base, "invalid",
                   "workload: constant:20/s", 1, 2)
        finally:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
            server.stdout.close()


if __name__ == "__main__":
    main()
