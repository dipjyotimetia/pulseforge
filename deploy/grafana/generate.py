"""Regenerate panel queries in the Grafana export, preserving the UI layout."""
import argparse
import json
from pathlib import Path

DASHBOARD = Path(__file__).with_name("pulseforge-dashboard.json")
REQUESTS = "requests_total"
LATENCY = "request_duration_seconds"
LAG = "scheduler_lag_seconds"
JOURNEY = "journey_duration_seconds"
PHASE = "request_phase_seconds"
STEP = "scenario, step"
ERROR = 'error_class!=""'
CANONICAL = 'phase=~"blocked|dns|connect|tls|sending|waiting|receiving"'
BODY = 'phase=~"waiting|receiving"'


def selector(metric, extra=""):
    labels = ["run"]
    if not metric.startswith(("run_", LAG, "in_flight")):
        labels.append("scenario")
    if metric.startswith(("request_", REQUESTS)):
        labels.append("step")
    labels.append("worker")
    filters = [f'{k}=~"${k}"' for k in labels]
    if extra:
        filters.append(extra)
    return f'pulseforge_{metric}{{{", ".join(filters)}}}'


def aggregate(expr, by=""):
    return f"sum by ({by}) ({expr})" if by else f"sum({expr})"


def counter(metric, by="", extra="", whole=False):
    fn, window = ("increase", "$__range") if whole else ("rate", "$__rate_interval")
    return aggregate(f"{fn}({selector(metric, extra)}[{window}])", by)


def buckets(metric, by="", extra="", whole=False):
    return counter(metric + "_bucket", "le, " + by if by else "le", extra, whole)


def quantile(q, by="", metric=LATENCY, extra="", whole=False):
    return f"histogram_quantile({q}, {buckets(metric, by, extra, whole)})"


def ratio(metric, match, by="", whole=False):
    total = counter(metric, by, whole=whole)
    part = counter(metric, by, match, whole)
    # Preserve a zero numerator for each active group, including all-fail checks.
    return f"({part} or 0 * {total}) / ({total} > 0)"


def apdex(by="", whole=False):
    def bound(var):
        return counter(LATENCY + "_bucket", by, rf'le=~"${var}(\\.0)?"', whole)

    count = counter(LATENCY + "_count", by, whole=whole)
    errors = ratio(REQUESTS, ERROR, by, whole)
    # Match the report's success-share adjustment. Each bucket is cumulative.
    return (f'({bound("apdex_t")} + {bound("apdex_f")}) / 2 / ({count} > 0)'
            f' * (1 - ({errors})) and on() (vector($apdex_f) >= $apdex_t)')


def mean(metric, by, extra="", whole=False):
    return (counter(metric + "_sum", by, extra, whole) + " / "
            + counter(metric + "_count", by, extra, whole))


def queries():
    info = f'max_over_time({selector("run_info")}[$__range])'
    p95 = quantile(.95, whole=True)
    errors = ratio(REQUESTS, ERROR, whole=True)
    rps = counter(REQUESTS)
    users, vus, flight = (aggregate(selector(m)) for m in ("users", "vus", "in_flight"))
    sent, recv = "data_sent_bytes_total", "data_received_bytes_total"
    failed = counter("journeys_total", extra='outcome="failed"', whole=True)
    dropped = "dropped_arrivals_total"
    check = 'result="pass"'
    return {
        2: [f"max by (plan, version) ({info})"],
        3: [f"({p95} <= bool ($slo_p95 / 1000)) and ({counter(LATENCY + '_count', whole=True)} > 0)"],
        4: [f"({errors}) <= bool ($slo_error / 100)"],
        5: [rps + " > 0"], 6: [errors], 7: [p95], 8: [quantile(.99, whole=True)],
        9: [apdex(whole=True)], 10: [users],
        11: [f'round({failed} or 0 * {counter("journeys_total", whole=True)})'],
        12: [ratio("checks_total", check, whole=True)],
        13: [f"({counter(sent)} + {counter(recv)}) > 0"],
        14: [f"round({counter(dropped, whole=True)})"],
        15: [quantile(.99, metric=LAG, whole=True)],
        16: [f"count(count by (worker) ({info}))"],
        18: [counter(REQUESTS, STEP)], 19: [counter(REQUESTS, "error_class, status", ERROR)],
        20: [ratio(REQUESTS, ERROR, "scenario"), "vector($slo_error / 100)"],
        21: [counter(REQUESTS, "status")],
        23: [quantile(q) for q in (.5, .9, .95, .99)] + ["vector($slo_p95 / 1000)"],
        24: [buckets(LATENCY)], 25: [quantile(.95, STEP)], 26: [quantile(.99, STEP)],
        27: [apdex("scenario")], 28: [rps, vus, quantile(.95), quantile(.99)],
        30: [quantile(q, metric=JOURNEY) for q in (.5, .95, .99)],
        31: [counter("journeys_total", "outcome") + " > 0"],
        32: [ratio("checks_total", check, "scenario, check", whole=True)],
        33: [aggregate(selector("users"), "scenario")],
        34: [counter("checks_total", "scenario, check", 'result="fail"')],
        36: [counter(REQUESTS, "worker")], 37: [quantile(.99, "worker")],
        38: [counter(REQUESTS, "worker", whole=True) + f" / scalar({counter(REQUESTS, whole=True)} > 0)"],
        39: [aggregate(selector("in_flight"), "worker")],
        40: [ratio(REQUESTS, ERROR, "worker")], 42: [quantile(.99, "worker", LAG)],
        43: [counter(dropped, "scenario")], 44: [counter(recv), counter(sent)],
        45: [buckets(LAG)], 46: [flight, vus, users],
        48: [f"round({counter(REQUESTS, STEP, whole=True)})",
             f"avg_over_time(({counter(REQUESTS, STEP)} > 0)[$__range:])",
             ratio(REQUESTS, ERROR, STEP, True),
             *[quantile(q, STEP, whole=True) for q in (.5, .95, .99)],
             mean(LATENCY, STEP, whole=True)],
        50: [mean(PHASE, "phase", CANONICAL)], 51: [quantile(.95, "phase", PHASE)],
        52: [f'label_join({mean(PHASE, STEP + ", phase", whole=True)}, "step_name", " / ", "scenario", "step")'],
        53: [mean(PHASE, "phase", BODY), quantile(.95, "phase", PHASE, BODY)],
        54: [counter(recv, "scenario")], 55: [counter(sent, "scenario")],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    doc = json.loads(DASHBOARD.read_text())
    expressions = queries()
    for panel in doc["panels"]:
        if panel["type"] == "row":
            continue
        targets = {t["refId"]: t for t in panel["targets"]}
        exprs = expressions.pop(panel["id"])
        if len(exprs) != len(targets):
            raise ValueError(panel["title"])
        for ref, expr in enumerate(exprs):
            targets[chr(ord("A") + ref)]["expr"] = expr
    if expressions:
        raise ValueError(f"Missing panels {list(expressions)}")
    if args.check:
        if doc != json.loads(DASHBOARD.read_text()):
            raise SystemExit("Regenerate the Grafana queries with generate.py")
    else:
        DASHBOARD.write_text(json.dumps(doc, indent=2, ensure_ascii=True) + "\n")


if __name__ == "__main__":
    main()
