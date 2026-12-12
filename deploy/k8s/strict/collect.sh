#!/usr/bin/env bash
# Collect one strict PulseForge execution's verdict and evidence from its
# claim, export it to $OUT, and only then delete the claim. Safe to run
# again: it never starts load and never purges evidence it did not export.
#
#   EXECUTION_ID=x... NAMESPACE=load IMAGE=ghcr.io/you/pulseforge@sha256:... \
#     deploy/k8s/strict/collect.sh
#
# KEEP_CLAIM=1 keeps the claim after a successful export (retention).
set -euo pipefail

: "${EXECUTION_ID:?}" "${IMAGE:?}"
NAMESPACE=${NAMESPACE:-pulseforge}
OUT=${OUT:-pulseforge-evidence}
ctrl="pulseforge-${EXECUTION_ID}-controller"
claim="pulseforge-${EXECUTION_ID}-evidence"
helper="pulseforge-${EXECUTION_ID}-collect"
k() { kubectl -n "$NAMESPACE" "$@"; }

# 1. Wait until the controller is done with the claim. The Job's condition
#    is not the verdict (exits 1 and 2 both fail it); it only says the
#    controller pod has ended. A Job already gone (TTL) is fine too.
deadline=$((SECONDS + ${TIMEOUT_SECONDS:-21600}))
while k get job "$ctrl" >/dev/null 2>&1 &&
  ! k get job "$ctrl" -o jsonpath='{.status.conditions[?(@.status=="True")].type}' | grep -Eq 'Complete|Failed'; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "collect: controller ${ctrl} still running; nothing collected" >&2
    exit 4
  fi
  sleep 10
done
# A ReadWriteOnce claim attaches elsewhere only once the controller pod
# has stopped running.
while [ -n "$(k get pods -l job-name="$ctrl" -o jsonpath='{range .items[?(@.status.phase=="Running")]}{.metadata.name}{end}')" ]; do
  sleep 5
done

# 2. Mount the claim read-only in a short-lived helper that runs the same
#    distroless image. `collect --hold` verifies and stays up for the exec.
cat <<YAML | k apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata:
  name: ${helper}
  labels: {app.kubernetes.io/name: pulseforge, pulseforge/run-id: "${EXECUTION_ID}", app.kubernetes.io/component: collect}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  securityContext: {runAsNonRoot: true, runAsUser: 65532, runAsGroup: 65532, fsGroup: 65532, seccompProfile: {type: RuntimeDefault}}
  containers:
    - name: collect
      image: ${IMAGE}
      command: [pulseforge]
      args: [collect, /evidence/${EXECUTION_ID}, --hold, 15m]
      securityContext: {readOnlyRootFilesystem: true, allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
      volumeMounts: [{name: evidence, mountPath: /evidence, readOnly: true}]
  volumes:
    - name: evidence
      persistentVolumeClaim: {claimName: ${claim}, readOnly: true}
YAML
trap 'k delete pod "$helper" --wait=false >/dev/null 2>&1 || true' EXIT
if ! k wait pod "$helper" --for=condition=Ready --timeout=10m; then
  echo "collect: the evidence claim could not be mounted; nothing purged" >&2
  exit 4
fi

# 3. Export through kubectl exec (no kubectl cp: the image has no tar), then
#    verify the exported copy locally. The exec's exit code is the verdict.
rm -rf "$OUT.tmp" && mkdir -p "$OUT.tmp"
set +e
k exec "$helper" -- pulseforge collect "/evidence/${EXECUTION_ID}" --tar > "$OUT.tmp/evidence.tar"
remote=$?
set -e
if [ "$remote" -ge 4 ] || ! tar -xf "$OUT.tmp/evidence.tar" -C "$OUT.tmp"; then
  echo "collect: export failed (exit $remote); nothing purged, run again later" >&2
  exit 4
fi
set +e
pulseforge collect "$OUT.tmp/${EXECUTION_ID}" --json
code=$?
set -e
if [ "$code" -ne "$remote" ]; then
  echo "collect: exported copy reads $code, the claim $remote; nothing purged" >&2
  exit 4
fi
rm -rf "$OUT" && mv "$OUT.tmp/${EXECUTION_ID}" "$OUT" && rm -rf "$OUT.tmp"

# 4. Clean up compute (never another execution's: selected by id), then
#    purge the claim only now that its evidence is exported.
k delete job,service,configmap,secret,poddisruptionbudget,networkpolicy -l "pulseforge/run-id=${EXECUTION_ID}" --ignore-not-found >/dev/null
k delete pod "$helper" --ignore-not-found >/dev/null
if [ -z "${KEEP_CLAIM:-}" ]; then
  k delete persistentvolumeclaim "$claim" --ignore-not-found >/dev/null
fi
echo "execution ${EXECUTION_ID}: exit $code; evidence in $OUT"
exit "$code"
