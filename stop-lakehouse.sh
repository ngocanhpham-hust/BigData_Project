#!/usr/bin/env bash
# Stop the Data LakeHouse stack.
# Usage: ./stop-lakehouse.sh [--full] [--delete] [--docker]
#   (default)  scale workloads to 0 gracefully; the k3d cluster stays up
#              (idle cost is roughly 1 GB RAM, and restarting is instant and safe)
#   --full     also stop the k3d cluster containers (frees all RAM, but the next
#              start can hit the "node IP changed" problem; start script tries to recover)
#   --delete   delete the cluster (data in ~/lakehouse-data is kept on disk,
#              but a new cluster will not re-attach old PVC folders)
#   --docker   also stop the Docker service (implies --full; needs sudo)
set -euo pipefail

CLUSTER="${CLUSTER:-lakehouse}"
NS="${NS:-lakehouse}"
STATE_FILE="${STATE_FILE:-$HOME/.lakehouse-replicas}"

FULL=false
DELETE=false
STOP_DOCKER=false
for arg in "$@"; do
  case "$arg" in
    --full)   FULL=true ;;
    --delete) DELETE=true ;;
    --docker) STOP_DOCKER=true; FULL=true ;;
    -h|--help) sed -n '2,11p' "$0"; exit 0 ;;
    *) echo "Unknown option: $arg" >&2; exit 1 ;;
  esac
done

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m!!\033[0m  %s\n' "$*"; }

for cmd in docker k3d kubectl; do
  command -v "$cmd" >/dev/null 2>&1 || { echo "'$cmd' not found in PATH" >&2; exit 1; }
done

if ! docker info >/dev/null 2>&1; then
  warn "Docker is not reachable; nothing to stop."
  exit 0
fi

if ! k3d cluster list 2>/dev/null | awk 'NR>1 {print $1}' | grep -qx "$CLUSTER"; then
  warn "Cluster '$CLUSTER' does not exist."
else
  CTX="k3d-$CLUSTER"

  # 1. Gracefully scale workloads down (lets PostgreSQL/MinIO flush to disk)
  if kubectl --context "$CTX" --request-timeout=10s get nodes >/dev/null 2>&1; then
    log "Saving replica counts to $STATE_FILE"
    tmp="$(mktemp)"
    kubectl --context "$CTX" -n "$NS" get deployment \
      -o jsonpath='{range .items[*]}{.metadata.name}={.spec.replicas}{"\n"}{end}' > "$tmp" 2>/dev/null || true
    # Only overwrite saved state if something was actually running
    if awk -F= '{s+=$2} END {exit !(s>0)}' "$tmp"; then
      mv "$tmp" "$STATE_FILE"
    else
      rm -f "$tmp"
    fi

    log "Scaling workloads to 0 (graceful shutdown)..."
    kubectl --context "$CTX" -n "$NS" scale deployment --all --replicas=0 >/dev/null 2>&1 || true
    # Wait only for live pods; finished (Completed) job pods are never removed by scaling
    live=0
    for _ in $(seq 45); do
      live="$(kubectl --context "$CTX" -n "$NS" get pods --no-headers \
        --field-selector=status.phase!=Succeeded,status.phase!=Failed 2>/dev/null | wc -l)"
      [[ "$live" -eq 0 ]] && break
      sleep 2
    done
    [[ "$live" -eq 0 ]] || warn "Some pods are still terminating; continuing."
  else
    warn "Cluster API not reachable (already stopped?); skipping graceful scale-down."
  fi

  # 2. Optionally stop or delete the cluster itself
  if $DELETE; then
    log "Deleting k3d cluster '$CLUSTER' (data in ~/lakehouse-data stays on disk)..."
    k3d cluster delete "$CLUSTER"
    rm -f "$STATE_FILE"
  elif $FULL; then
    log "Stopping k3d cluster '$CLUSTER'..."
    k3d cluster stop "$CLUSTER"
  else
    log "Workloads stopped; cluster left running (use --full to stop it too)."
  fi
fi

# 3. Optionally stop Docker itself
if $STOP_DOCKER; then
  log "Stopping Docker service (sudo needed)..."
  sudo systemctl stop docker docker.socket
fi

log "Done."
docker ps --format 'table {{.Names}}\t{{.Status}}' 2>/dev/null || true
