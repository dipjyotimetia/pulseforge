#!/usr/bin/env bash
# Export one strict Typhon run. Retry collection, never load. The source
# claim stays intact until a matching local copy has been verified.
set -euo pipefail

fail() { echo "collect: $*; nothing purged, retry collection" >&2; exit 4; }
: "${EXECUTION_ID:?}" "${IMAGE:?}"
[[ $EXECUTION_ID =~ ^[a-z0-9]([a-z0-9-]{0,38}[a-z0-9])?$ ]] || fail "invalid execution ID"
[[ $IMAGE =~ ^[A-Za-z0-9._:/-]+@sha256:[a-f0-9]{64}$ ]] || fail "collector image must be pinned by digest"
NAMESPACE=${NAMESPACE:-typhon}
OUT=${OUT:-typhon-evidence/$EXECUTION_ID}
timeout=${TIMEOUT_SECONDS:-21600}
[[ $timeout =~ ^[1-9][0-9]{0,6}$ ]] || fail "invalid TIMEOUT_SECONDS"
context=${KUBE_CONTEXT:-}
if [ -z "$context" ]; then
  context=$(kubectl config current-context) || fail "could not read Kubernetes context"
fi
[ -n "$context" ] || fail "no Kubernetes context"
ctrl="typhon-${EXECUTION_ID}-controller"
claim="typhon-${EXECUTION_ID}-evidence"
helper="typhon-${EXECUTION_ID}-collect"
k() { kubectl --context "$context" -n "$NAMESPACE" "$@"; }
get() { k --request-timeout=20s get "$@"; }

parent=$(dirname -- "$OUT")
mkdir -p -- "$parent" || fail "could not create output parent"
if [ -e "$OUT" ] || [ -L "$OUT" ]; then
  fail "output already exists: $OUT (choose a new OUT)"
fi
lock="$OUT.collect-lock"
mkdir -- "$lock" || fail "output is already being collected: $OUT"
staging=
created_helper=0
cleanup() {
  if [ "$created_helper" = 1 ]; then
    k delete pod "$helper" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  fi
  if [ -n "$staging" ]; then
    rm -rf -- "$staging"
  fi
  rmdir -- "$lock" || true
}
trap cleanup EXIT
staging=$(mktemp -d "$parent/.typhon-collect.XXXXXXXX") || fail "could not open a staging directory"

# A failed API read is never evidence that a Job or pod is gone. Check
# both resources again on each pass, and bound the whole wait.
deadline=$((SECONDS + timeout))
while :; do
  job=$(get job "$ctrl" --ignore-not-found -o 'jsonpath={.metadata.uid}{"|"}{range .status.conditions[?(@.status=="True")]}{.type}{" "}{end}') \
    || fail "could not check the controller Job"
  pods=$(get pods -l "job-name=$ctrl" -o 'jsonpath={range .items[*]}{.metadata.name}{"|"}{.status.phase}{"\n"}{end}') \
    || fail "could not check controller pods"
  case " ${job#*|} " in
    "  ") if [ -z "$job" ]; then job_done=1; else job_done=0; fi ;;
    *" Complete "*|*" Failed "*) job_done=1 ;;
    *) job_done=0 ;;
  esac
  if [ "$job_done" = 1 ] && ! grep -qvE '^([^|]+\|(Succeeded|Failed))?$' <<< "$pods"; then
    break
  fi
  [ "$SECONDS" -lt "$deadline" ] || fail "controller pods have not stopped"
  sleep 2
done

claim_identity() {
  get pvc "$claim" -o 'jsonpath={.metadata.uid}{"|"}{.metadata.labels.typhon/run-id}'
}
identity=$(claim_identity) || fail "could not identify the evidence claim"
[[ $identity == ?*"|$EXECUTION_ID" ]] || fail "claim does not belong to this execution"

# Create-only: never reuse or delete someone else's collector Pod.
if ! cat <<YAML | k create -f - >/dev/null
apiVersion: v1
kind: Pod
metadata:
  name: ${helper}
  labels: {app.kubernetes.io/name: typhon, typhon/run-id: "${EXECUTION_ID}", app.kubernetes.io/component: collect}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  securityContext: {runAsNonRoot: true, runAsUser: 65532, runAsGroup: 65532, fsGroup: 65532, seccompProfile: {type: RuntimeDefault}}
  containers:
    - name: collect
      image: ${IMAGE}
      command: [typhon]
      args: [collect, /evidence/${EXECUTION_ID}, --expect-execution-id, ${EXECUTION_ID}, --hold, 15m]
      securityContext: {readOnlyRootFilesystem: true, allowPrivilegeEscalation: false, capabilities: {drop: ["ALL"]}}
      volumeMounts: [{name: evidence, mountPath: /evidence, readOnly: true}]
  volumes:
    - name: evidence
      persistentVolumeClaim: {claimName: ${claim}, readOnly: true}
YAML
then
  fail "could not create the collector"
fi
created_helper=1
k wait pod "$helper" --for=condition=Ready --timeout=10m || fail "the evidence claim could not be mounted"

remote=0
k exec "$helper" -- typhon collect "/evidence/${EXECUTION_ID}" --expect-execution-id "$EXECUTION_ID" --tar > "$staging/evidence.tar" || remote=$?
if [ "$remote" -ge 4 ] || ! tar -xf "$staging/evidence.tar" -C "$staging"; then
  fail "export failed (exit $remote)"
fi
code=0
typhon collect "$staging/$EXECUTION_ID" --expect-execution-id "$EXECUTION_ID" --json || code=$?
[ "$code" -lt 4 ] && [ "$code" -eq "$remote" ] || fail "exported copy reads $code, the claim $remote"
if [ -e "$OUT" ] || [ -L "$OUT" ]; then
  fail "output appeared while collecting: $OUT"
fi
mv -- "$staging/$EXECUTION_ID" "$OUT" || fail "could not install verified output"
# Prove the destination exists and verifies before altering source resources.
installed=0
typhon collect "$OUT" --expect-execution-id "$EXECUTION_ID" --json >/dev/null || installed=$?
[ "$installed" -eq "$code" ] || fail "installed copy does not match the claim"
# Flush the export before deleting its only other copy.
sync || fail "could not flush the local evidence"
still=$(claim_identity) || fail "evidence saved to $OUT, could not recheck the claim"
[ "$still" = "$identity" ] || fail "evidence saved to $OUT, claim identity changed"

# Only now may cleanup touch the source. A cleanup failure leaves the local
# evidence available; recovery must never re-execute this run.
k delete job,service,configmap,secret,poddisruptionbudget,networkpolicy -l "typhon/run-id=${EXECUTION_ID}" --ignore-not-found >/dev/null \
  || fail "evidence saved to $OUT, compute cleanup failed"
k delete pod "$helper" --ignore-not-found >/dev/null || fail "evidence saved to $OUT, collector teardown failed"
created_helper=0
if [ -z "${KEEP_CLAIM:-}" ]; then
  k delete persistentvolumeclaim "$claim" --ignore-not-found >/dev/null || fail "evidence saved to $OUT, claim cleanup failed"
fi
echo "execution ${EXECUTION_ID}: exit $code; evidence in $OUT"
exit "$code"
