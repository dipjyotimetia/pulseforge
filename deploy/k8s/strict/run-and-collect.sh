#!/usr/bin/env bash
# Run one strict PulseForge execution on Kubernetes from CI and collect its
# verdict from the execution's evidence claim. See docs/strict-execution.md.
#
#   IMAGE=ghcr.io/you/pulseforge@sha256:... NAMESPACE=load \
#     deploy/k8s/strict/run-and-collect.sh checkout.yaml [--workers 4 ...]
#
# Needs: kubectl with access to NAMESPACE, a local pulseforge binary (same
# release as IMAGE), the pulseforge-auth Secret in NAMESPACE, and
# PULSEFORGE_SECRET in the environment (for --mint-join-token).
#
# Exit code: the execution's verdict as `pulseforge collect` reads it from
# the claim (0 pass, 1 fail, 2 invalid, 3 setup failure), or 4 when the
# evidence could not be collected. On 4 nothing is purged: run
# `collect.sh` again later with the printed execution id.
set -euo pipefail

: "${IMAGE:?set IMAGE to an image pinned by digest}"
NAMESPACE=${NAMESPACE:-pulseforge}
EVIDENCE_SIZE=${EVIDENCE_SIZE:-1Gi}
OUT=${OUT:-pulseforge-evidence}
here=$(cd "$(dirname "$0")" && pwd)

manifest=$(mktemp)
trap 'rm -f "$manifest"' EXIT
# The execution id is printed before anything is submitted; keep it so the
# result can be collected even if this job dies.
pulseforge provision "$@" --strict --image "$IMAGE" --namespace "$NAMESPACE" \
  --evidence-size "$EVIDENCE_SIZE" --mint-join-token --out "$manifest" 2> >(tee provision.log >&2)
EXECUTION_ID=$(sed -n 's/^execution id: //p' provision.log)
echo "execution id: $EXECUTION_ID"
echo "EXECUTION_ID=$EXECUTION_ID" >> "${GITHUB_ENV:-/dev/null}"

# Create-only: an object that already exists fails the submit instead of
# being replaced.
kubectl create -f "$manifest"

EXECUTION_ID=$EXECUTION_ID NAMESPACE=$NAMESPACE IMAGE=$IMAGE OUT=$OUT "$here/collect.sh"
