#!/usr/bin/env bash
# Stop hook: Claude may only finish a cloud session once scripts/check.sh
# passes. Exit 2 sends Claude back with the failures on stderr; exit 0 lets
# it stop. Hooks run outside the sandbox, so on a laptop this does nothing.
[ "${CLAUDE_CODE_REMOTE:-}" = "true" ] || exit 0
cd "$CLAUDE_PROJECT_DIR" || exit 2

tries=/tmp/typhon-check.tries
log=/tmp/typhon-check.log

if bash scripts/check.sh > "$log" 2>&1 < /dev/null; then
  rm -f "$tries"
  exit 0
fi

# Still failing after three tries: let Claude stop and say so, rather than
# loop on a check it cannot fix. CI runs the same checks before merge.
echo try >> "$tries"
if [ "$(wc -l < "$tries")" -gt 3 ]; then
  rm -f "$tries"
  echo '{"systemMessage": "scripts/check.sh is still failing after three tries"}'
  exit 0
fi

echo "scripts/check.sh failed:" >&2
tail -n 80 "$log" | tail -c 8000 >&2
echo "If a check is wrong or you can't reach something, don't work around it. Say what's blocking you." >&2
echo "Checks failed"
exit 2
