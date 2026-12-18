#!/usr/bin/env bash
# scripts/check.sh: the fast checks a change must pass before it is done.
#
# Runs from a fresh clone on Ubuntu with only Go installed, locally, in a
# Claude Code cloud session (through .claude/hooks/on-stop.sh) and in CI.
# It runs every check, even after one fails, prints the failures at the end
# and exits non-zero if any failed. Slow or network-heavy checks (the race
# detector, govulncheck, buf breaking, the accuracy harness, the image build)
# stay in CI only, so this finishes in a couple of minutes.
set -uo pipefail

cd "$(dirname "$0")/.."

failed=()

step() {
  local name=$1
  shift
  echo "==> $name"
  if ! "$@"; then
    failed+=("$name")
    echo "FAILED: $name"
  fi
}

gofmt_check() {
  # Untracked files count too, so new files are checked before the first
  # commit. prototypes/ holds throwaway spikes and is skipped, as in CI.
  local out
  out=$(gofmt -l $(git ls-files --cached --others --exclude-standard '*.go' | grep -v '^prototypes/'))
  [ -z "$out" ] || { echo "gofmt needed on:"; echo "$out"; return 1; }
}

gofix_check() {
  local out
  out=$(go fix -diff ./...) || return 1
  [ -z "$out" ] || { echo "$out"; echo "go fix has pending rewrites; run 'go fix ./...'"; return 1; }
}

# Generated Go code is checked in; only regenerate when a .proto changed
# against main, because buf is downloaded on first use.
proto_check() {
  local base
  base=$(git merge-base HEAD origin/main 2>/dev/null) || return 0
  if git diff --quiet "$base" -- '*.proto' && git diff --quiet -- '*.proto'; then
    return 0
  fi
  make proto-check
}

step build       go build ./...
step gofmt       gofmt_check
step vet         go vet ./...
step "go fix"    gofix_check
step staticcheck make staticcheck
step test        go test -count=1 ./...
step proto       proto_check

echo
if [ ${#failed[@]} -gt 0 ]; then
  echo "check.sh: ${#failed[@]} check(s) failed: ${failed[*]}"
  exit 1
fi
echo "check.sh: all checks passed"
