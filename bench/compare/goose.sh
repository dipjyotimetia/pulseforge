#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUT="${ROOT}/bench/results"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
TEMPLATE="${OUT}/compare-goose-${TS}.json"
TARGET="${REFSERVER_URL}/http/echo"

if ! command -v goose >/dev/null 2>&1; then
  echo "SKIP goose: not installed"
  cat >"$TEMPLATE" <<EOF
{"tool":"goose","skipped":true,"reason":"goose not installed","target":"$TARGET","duration":"${DURATION:-10s}","rate":${RATE:-200}}
EOF
  exit 0
fi

goose -dir "${ROOT}/bench/compare/goose_fixtures" -env "TARGET=$TARGET" run
cat >"$TEMPLATE" <<EOF
{"tool":"goose","skipped":false,"target":"$TARGET","duration":"${DURATION}","rate":${RATE},"note":"see goose stdout"}
EOF
echo "wrote $TEMPLATE"