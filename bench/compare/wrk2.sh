#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUT="${ROOT}/bench/results"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
TEMPLATE="${OUT}/compare-wrk2-${TS}.json"
TARGET="${REFSERVER_URL}/http/echo"

if ! command -v wrk >/dev/null 2>&1; then
  echo "SKIP wrk2: wrk not installed (use wrk with --latency for matched runs)"
  cat >"$TEMPLATE" <<EOF
{"tool":"wrk2","skipped":true,"reason":"wrk not installed","target":"$TARGET","duration":"${DURATION:-10s}","rate":${RATE:-200}}
EOF
  exit 0
fi

# wrk is closest open analogue to wrk2 constant-rate when rate is set via -R (if supported); document as approximation.
wrk -t2 -c20 -d"${DURATION}" -R"${RATE}" --latency "$TARGET" | tee "${OUT}/compare-wrk2-${TS}.txt"
cat >"$TEMPLATE" <<EOF
{"tool":"wrk2","skipped":false,"raw_text":"${OUT}/compare-wrk2-${TS}.txt","target":"$TARGET","duration":"${DURATION}","rate":${RATE}}
EOF
echo "wrote $TEMPLATE"