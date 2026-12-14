#!/usr/bin/env bash
# Test destructive-path decisions without accessing any Kubernetes cluster.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
mkdir -p "$scratch/bin" "$scratch/payload/xfixture"
printf 'fixture\n' > "$scratch/payload/xfixture/admission.json"
tar -cf "$scratch/archive.tar" -C "$scratch/payload" xfixture

cat > "$scratch/bin/kubectl" <<'MOCK'
#!/usr/bin/env bash
set -eu
[ "$1" = '--context' ] && [ "$2" = 'fixture-context' ] || exit 99
shift 4
if [ "$1" = '--request-timeout=20s' ]; then shift; fi
echo "$*" >> "$TRACE"
case "$1:$2" in
  get:job)
    [ "$CASE" != job-denied ] || exit 1
    printf 'job-uid|SuccessCriteriaMet Complete '
    ;;
  get:pods)
    [ "$CASE" != pods-denied ] || exit 1
    if [ "$CASE" = pending ]; then printf 'pod|'; else printf 'pod|Succeeded'; fi
    ;;
  get:pvc) printf 'fixture-uid|xfixture' ;;
  create:-f) cat >/dev/null; [ "$CASE" != existing-helper ] ;;
  wait:pod) ;;
  exec:*)
    if [ "$CASE" = malformed-export ]; then
      printf 'not a tar\n'
    else
      cat "$ARCHIVE"
    fi
    ;;
  delete:pod) ;;
  delete:persistentvolumeclaim)
    [ -f "$OUT/admission.json" ] || exit 98
    ;;
  delete:job,*) ;;
  *) exit 97 ;;
esac
MOCK
cat > "$scratch/bin/typhon" <<'MOCK'
#!/usr/bin/env bash
set -eu
[ "$1" = collect ] && [ -f "$2/admission.json" ] && [ "$3:$4" = '--expect-execution-id:xfixture' ] || exit 4
[ "$CASE" != local-mismatch ] || exit 2
printf '{"execution_id":"xfixture","exit_code":0}\n'
MOCK
chmod +x "$scratch/bin/"*
export PATH="$scratch/bin:$PATH"
export KUBE_CONTEXT=fixture-context EXECUTION_ID=xfixture TIMEOUT_SECONDS=1
export IMAGE="ghcr.io/fixture/typhon@sha256:$(printf '%064d' 0)" ARCHIVE="$scratch/archive.tar"
export TRACE="$scratch/trace" CASE OUT
for CASE in job-denied pods-denied pending existing-helper malformed-export local-mismatch existing-output success keep-claim; do
  OUT="$scratch/out-$CASE"
  : > "$TRACE"
  if [ "$CASE" = existing-output ]; then
    mkdir "$OUT"
    echo 'do not overwrite' > "$OUT/marker"
  fi
  rc=0
  if [ "$CASE" = keep-claim ]; then
    KEEP_CLAIM=1 bash "$here/collect.sh" > "$scratch/log" 2>&1 || rc=$?
  else
    bash "$here/collect.sh" > "$scratch/log" 2>&1 || rc=$?
  fi
  case "$CASE" in
    success|keep-claim) want=0 ;;
    *) want=4 ;;
  esac
  if [ "$rc" -ne "$want" ]; then
    cat "$scratch/log" "$TRACE" >&2
    echo "$CASE: got $rc, want $want" >&2
    exit 1
  fi
  if [ "$CASE" = success ]; then
    grep -q '^delete persistentvolumeclaim ' "$TRACE"
    [ -f "$OUT/admission.json" ]
  else
    if grep -q '^delete persistentvolumeclaim ' "$TRACE"; then
      echo "$CASE: deleted source evidence unexpectedly" >&2
      exit 1
    fi
  fi
  if [ "$CASE" = existing-output ]; then
    grep -q 'do not overwrite' "$OUT/marker"
  fi
  if [ "$CASE" = existing-helper ] && grep -q '^delete pod ' "$TRACE"; then
    echo "$CASE: deleted another collector" >&2
    exit 1
  fi
done
echo "strict collection: 9 mocked Kubernetes cases passed"
