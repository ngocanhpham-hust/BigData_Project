#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
case "${1:-}" in
  start)
    kubectl kustomize --load-restrictor LoadRestrictionsNone "$ROOT/analytics/trino" |
      kubectl apply -f -
    kubectl -n lakehouse rollout status deployment/trino-coordinator --timeout=300s
    kubectl -n lakehouse rollout status deployment/trino-worker --timeout=300s
    ;;
  pause)
    for name in trino-coordinator trino-worker nifi; do
      deployed=$(kubectl -n lakehouse get "deployment/$name" --ignore-not-found -o name)
      if [[ -n "$deployed" ]]; then
        kubectl -n lakehouse scale "$deployed" --replicas=0
      fi
    done
    ;;
  *) echo 'Usage: bash analytics/trino.sh start|pause' >&2; exit 2 ;;
esac
