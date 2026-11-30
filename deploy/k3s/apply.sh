#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
context="${1:?Usage: bash deploy/k3s/apply.sh CONTEXT}"
kube=(kubectl --context "$context")
for secret in minio-secret postgres-secret; do
  "${kube[@]}" -n lakehouse get secret "$secret" -o name >/dev/null
done
for role in storage compute; do
  nodes=$("${kube[@]}" get nodes -l "lakehouse-role=$role" -o name)
  if [[ -z "$nodes" || "$nodes" == *$'\n'* ]]; then
    echo "Label exactly one worker lakehouse-role=$role before applying." >&2
    exit 1
  fi
done
"${kube[@]}" kustomize --load-restrictor LoadRestrictionsNone "$ROOT/deploy/k3s" |
  "${kube[@]}" apply -f -
"${kube[@]}" -n lakehouse rollout status deployment/minio --timeout=300s
"${kube[@]}" -n lakehouse rollout status deployment/postgres --timeout=300s
"${kube[@]}" -n lakehouse wait --for=condition=complete job/lakehouse-buckets --timeout=300s
