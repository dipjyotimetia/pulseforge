#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUT="${ROOT}/bench/results"
mkdir -p "$OUT"
export REFSERVER_URL="${REFSERVER_URL:-http://127.0.0.1:8088}"
export DURATION="${DURATION:-10s}"
export RATE="${RATE:-200}"

run() {
  local name="$1"
  shift
  "$@" || true
}

run vegeta "${ROOT}/bench/compare/vegeta.sh"
run wrk2 "${ROOT}/bench/compare/wrk2.sh"
run goose "${ROOT}/bench/compare/goose.sh"
run k6 "${ROOT}/bench/compare/k6.sh"