#!/usr/bin/env bash
# ci-check.sh checks a finished demo run (see ci.yaml) for accuracy:
#
#  1. the run was valid and every threshold passed (exit 0, or exit 1 only
#     because of the checkout errors the mock injects on purpose);
#  2. `mock-server verify`: per endpoint, the client's request and error
#     counts equal the mock server's, and its latency sits within the
#     tolerance of what the server measured;
#  3. Prometheus (what Grafana shows) holds exactly the summary's request
#     and journey totals.
#
# Run from deploy/demo after the loadgen container has exited. Needs
# docker, curl and jq. Writes a Markdown report to $GITHUB_STEP_SUMMARY
# when set.
set -euo pipefail
cd "$(dirname "$0")"

compose=(docker compose -f docker-compose.yaml -f ci.yaml)
out=${CHECK_OUT:-$(mktemp -d)}
summary_md=${GITHUB_STEP_SUMMARY:-/dev/null}
prom=${PROM_URL:-http://localhost:9090}
fail=0

note() { echo "$*"; echo "$*" >>"$summary_md"; }

"${compose[@]}" cp loadgen:/home/nonroot/evidence "$out/evidence" >/dev/null
"${compose[@]}" cp loadgen:/home/nonroot/report.html "$out/report.html" >/dev/null || true
cp "$out/evidence/summary.json" "$out/summary.json"
# verify reads the evidence as the image's nonroot user.
chmod -R a+rX "$out"

exit_code=$(jq -r '.exit_code' "$out/summary.json")
run_id=$(jq -r '.run | if type == "object" then .id else . end' "$out/summary.json")
note "## Demo stack accuracy (run \`$run_id\`)"
note ""

# 1. Verdict.
bad_thresholds=$(jq '[.thresholds[]? | select(.passed | not)] | length' "$out/summary.json")
bad_validity=$(jq '[.validity[]? | select(.passed | not)] | length' "$out/summary.json")
other_reasons=$(jq '[.reasons[]? | select(.severity == "fail" and (.kind != "journeys" or (.subject | startswith("checkout") | not)))] | length' "$out/summary.json")
if [[ "$exit_code" != 0 && "$exit_code" != 1 ]] || ((bad_thresholds + bad_validity + other_reasons > 0)); then
  note "- verdict: **FAIL** (exit $exit_code, $bad_thresholds thresholds and $bad_validity validity signals failed, $other_reasons unexpected failure reasons)"
  jq '{exit_code, thresholds, validity, reasons}' "$out/summary.json"
  fail=1
else
  note "- verdict: ok (exit $exit_code; failed journeys only from the checkout errors the mock injects)"
fi

# 2. Client against server truth.
"${compose[@]}" run --rm --no-deps -T -v "$out:/check:ro" loadgen mock-server verify \
  --summary /check/evidence/summary.json --stats http://mocks:8080/mock/stats \
  --map /etc/pulseforge/truth-map.yaml >"$out/verify.txt" 2>&1 && vrc=0 || vrc=$?
cat "$out/verify.txt"
{ echo; echo '```'; cat "$out/verify.txt"; echo '```'; echo; } >>"$summary_md"
if ((vrc != 0)); then
  note "- mock-server verify: **FAIL** (exit $vrc)"
  fail=1
else
  note "- mock-server verify: every endpoint matches the server's record"
fi

# 3. Prometheus against the summary.
promq() {
  curl -fsS "$prom/api/v1/query" --data-urlencode "query=$1" | jq -r '.data.result[0].value[1] // "0"'
}
want_req=$(jq -r '.counters["ops.total"]' "$out/summary.json")
want_jny=$(jq -r '.counters.started' "$out/summary.json")
# The load generator has exited, so its series are stale: take each
# counter's last value over the run.
got_req=$(promq "sum(max_over_time(pulseforge_requests_total{run=\"$run_id\"}[1h]))")
# counters.started is completed + failed + interrupted; the exporter's
# outcome="missed" and "paused" are arrivals that never started.
got_jny=$(promq "sum(max_over_time(pulseforge_journeys_total{run=\"$run_id\",outcome=~\"completed|failed|interrupted\"}[1h]))")
if [[ "$got_req" != "$want_req" || "$got_jny" != "$want_jny" ]]; then
  note "- Prometheus: **FAIL** requests $got_req (summary $want_req), journeys $got_jny (summary $want_jny)"
  fail=1
else
  note "- Prometheus: requests $got_req and journeys $got_jny equal the summary"
fi

exit $fail
