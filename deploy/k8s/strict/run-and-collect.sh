#!/usr/bin/env bash
# Run one strict Typhon execution on Kubernetes from CI and collect its
# verdict from the execution's evidence claim. See docs/strict-execution.md.
#
#   IMAGE=ghcr.io/you/typhon@sha256:... NAMESPACE=load \
#     deploy/k8s/strict/run-and-collect.sh checkout.yaml [--workers 4 ...]
#
# Needs: kubectl with access to NAMESPACE, a local typhon binary (same
# release as IMAGE), the typhon-auth Secret in NAMESPACE, and
# TYPHON_SECRET in the environment (for --mint-join-token).
#
# Exit code: the execution's verdict as `typhon collect` reads it from
# the claim (0 pass, 1 fail, 2 invalid, 3 setup failure), or 4 when the
# evidence could not be collected. On 4 nothing is purged: run
# `collect.sh` again later with the printed execution id.
set -euo pipefail

: "${IMAGE:?set IMAGE to an image pinned by digest}"
NAMESPACE=${NAMESPACE:-typhon}
EVIDENCE_SIZE=${EVIDENCE_SIZE:-1Gi}
KUBE_CONTEXT=${KUBE_CONTEXT:-$(kubectl config current-context)}
[ -n "$KUBE_CONTEXT" ] || { echo "no Kubernetes context" >&2; exit 4; }
here=$(cd "$(dirname "$0")" && pwd)

scratch=$(mktemp -d)
manifest="$scratch/run.yaml"
trap 'rm -rf "$scratch"' EXIT
# The execution id is printed before anything is submitted; keep it so the
# result can be collected even if this job dies.
typhon provision "$@" --strict --image "$IMAGE" --namespace "$NAMESPACE" \
  --evidence-size "$EVIDENCE_SIZE" --mint-join-token --out "$manifest" 2> "$scratch/provision.log" || { cat "$scratch/provision.log" >&2; exit 3; }
cat "$scratch/provision.log" >&2
EXECUTION_ID=$(sed -n 's/^execution id: //p' "$scratch/provision.log")
[ -n "$EXECUTION_ID" ] || { echo "provision did not return an execution ID" >&2; exit 3; }
echo "execution id: $EXECUTION_ID"
echo "EXECUTION_ID=$EXECUTION_ID" >> "${GITHUB_ENV:-/dev/null}"

# Create-only: an object that already exists fails the submit instead of
# being replaced.
kubectl --context "$KUBE_CONTEXT" -n "$NAMESPACE" create -f "$manifest" || { echo "submit did not complete; reconcile evidence for $EXECUTION_ID before any rerun" >&2; exit 4; }

EXECUTION_ID=$EXECUTION_ID NAMESPACE=$NAMESPACE IMAGE=$IMAGE KUBE_CONTEXT=$KUBE_CONTEXT OUT=${OUT:-typhon-evidence/$EXECUTION_ID} "$here/collect.sh"
