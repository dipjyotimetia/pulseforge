#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUT="${ROOT}/bench/results"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
TEMPLATE="${OUT}/compare-vegeta-${TS}.json"
TARGET="${REFSERVER_URL}/http/echo"

if ! command -v vegeta >/dev/null 2>&1; then
  echo "SKIP vegeta: not installed"
  cat >"$TEMPLATE" <<EOF
{"tool":"vegeta","skipped":true,"reason":"vegeta not installed","target":"$TARGET","duration":"${DURATION:-10s}","rate":${RATE:-200}}
EOF
  exit 0
fi

echo '{"tool":"vegeta","target":"'"$TARGET"'","duration":"'"${DURATION}"'","rate":'"${RATE}"'}' | vegeta attack -duration="$DURATION" -rate="${RATE}/1s" | vegeta report -type=json >"$TEMPLATE"
echo "wrote $TEMPLATE"