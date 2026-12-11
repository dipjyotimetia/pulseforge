"""Parse both dashboards and evaluate representative panels using Prometheus."""
import json
from pathlib import Path
import re
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parent
VARIABLES = {"__range": "5m", "__rate_interval": "5m", "run": "run1", "step": ".*",
             "scenario": ".*", "worker": ".*", "endpoint": ".*", "apdex_t": "0.25",
             "apdex_f": "1", "slo_p95": "250", "slo_error": "1"}


def expressions(path):
    doc = json.loads(path.read_text())
    for panel in doc["panels"]:
        for target in panel.get("targets", []):
            key = str(panel["id"]) + target["refId"]
            yield key, re.sub(r'\$(\w+)', lambda m: VARIABLES[m[1]], target["expr"])


def fixture(main, demo, idle):
    series, tests = [], []

    def sample(metric, labels, slope):
        series.append({"series": f'pulseforge_{metric}{{{labels}}}',
                       "values": f"0+{0 if idle else slope}x5"})

    def expect(expr, value, labels="{}"):
        samples = [] if idle else [{"labels": labels, "value": value}]
        tests.append({"expr": expr, "eval_time": "5m", "exp_samples": samples})

    # Unequal workers, 90 successes, 10 failures, 60 satisfied, 20 tolerating.
    for worker, ok, errors, fast, tolerable in [("a", 70, 10, 40, 60), ("b", 20, 0, 20, 20)]:
        labels = f'run="run1",scenario="shop",step="pay",worker="{worker}"'
        sample("requests_total", labels + ',status="200"', ok)
        if errors:
            sample("requests_total", labels + ',status="500",error_class="http_status"', errors)
        sample("request_duration_seconds_count", labels, ok + errors)
        for le, count in [("0.25", fast), ("1.0", tolerable), ("+Inf", ok + errors)]:
            sample("request_duration_seconds_bucket", labels + f',le="{le}"', count)
    sample("checks_total", 'run="run1",scenario="shop",check="payment",worker="a",result="fail"', 3)
    sample("mock_requests_total", 'endpoint="pay",outcome="ok"', 2)
    for key, value in [("3A", 0), ("4A", 0), ("6A", .1), ("9A", .63), ("12A", 0)]:
        expect(main[key], value)
    expect(main["27A"], .63, '{scenario="shop"}')
    expect(main["32A"], 0, '{scenario="shop",check="payment"}')
    expect(main["48C"], .1, '{scenario="shop",step="pay"}')
    expect(demo["2B"], 0, '{endpoint="pay"}')
    return {"interval": "1m", "input_series": series, "promql_expr_test": tests}


def main():
    run = dict(expressions(ROOT / "pulseforge-dashboard.json"))
    demo = dict(expressions(ROOT.parent / "demo/mock-truth-dashboard.json"))
    rules = [{"record": "dashboard_query_" + str(i), "expr": expr}
             for i, expr in enumerate([*run.values(), *demo.values()])]
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "rules.yml"
        path.write_text(json.dumps({"groups": [{"name": "dashboard", "rules": rules}]}))
        subprocess.run(["promtool", "check", "rules", path], check=True)
        path = Path(tmp) / "queries.yml"
        path.write_text(json.dumps({"fuzzy_compare": True,
                                    "tests": [fixture(run, demo, idle) for idle in (False, True)]}))
        subprocess.run(["promtool", "test", "rules", path], check=True)


if __name__ == "__main__":
    main()
