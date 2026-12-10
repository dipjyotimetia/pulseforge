#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUT="${ROOT}/bench/results"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
TEMPLATE="${OUT}/compare-k6-${TS}.json"
TARGET="${REFSERVER_URL}/http/echo"

if ! command -v k6 >/dev/null 2>&1; then
  echo "SKIP k6: not installed"
  cat >"$TEMPLATE" <<EOF
{"tool":"k6","skipped":true,"reason":"k6 not installed","target":"$TARGET","duration":"${DURATION:-10s}","rate":${RATE:-200}}
EOF
  exit 0
fi

K6_TARGET="$TARGET" K6_DURATION="${DURATION}" K6_RATE="${RATE}" k6 run "${ROOT}/bench/compare/k6_script.js" --summary-export="$TEMPLATE"
echo "wrote $TEMPLATE"