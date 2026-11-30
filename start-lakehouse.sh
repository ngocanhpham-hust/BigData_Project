#!/usr/bin/env bash
# Start the Data LakeHouse stack (k3d cluster + workloads).
# Usage: ./start-lakehouse.sh
set -euo pipefail

CLUSTER="${CLUSTER:-lakehouse}"
NS="${NS:-lakehouse}"
STATE_FILE="${STATE_FILE:-$HOME/.lakehouse-replicas}"
TIMEOUT="${TIMEOUT:-180s}"

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m!!\033[0m  %s\n' "$*"; }
die()  { printf '\033[1;31mxx\033[0m  %s\n' "$*" >&2; exit 1; }

for cmd in docker k3d kubectl; do
  command -v "$cmd" >/dev/null 2>&1 || die "'$cmd' not found in PATH"
done

# 1. Docker daemon
if ! docker info >/dev/null 2>&1; then
  if command -v systemctl >/dev/null 2>&1 && ! systemctl is-active --quiet docker; then
    log "Docker is not running, starting it (sudo needed)..."
    sudo systemctl start docker
    for _ in $(seq 30); do docker info >/dev/null 2>&1 && break; sleep 1; done
  fi
  docker info >/dev/null 2>&1 || die "Cannot talk to Docker. Is your user in the 'docker' group? (log out/in after 'usermod -aG docker \$USER')"
fi

# 2. Cluster must already exist
k3d cluster list 2>/dev/null | awk 'NR>1 {print $1}' | grep -qx "$CLUSTER" \
  || die "Cluster '$CLUSTER' does not exist. Create it first with: make cluster-up"

# 3. Start the cluster containers (skip if it is already running)
CTX="k3d-$CLUSTER"
cluster_up() { kubectl --context "$CTX" --request-timeout=5s get nodes >/dev/null 2>&1; }

# After a full stop/start, node IPs can shuffle and the load balancer or an agent
# may fail to come up. This clears the leftover helper container and restarts the pieces.
recover_cluster() {
  warn "k3d start failed (likely a node IP change). Trying to recover..."
  docker rm -f "k3d-$CLUSTER-tools" >/dev/null 2>&1 || true
  local nodes n
  nodes="$(docker ps -a --filter "label=k3d.cluster=$CLUSTER" --format '{{.Names}}')"
  for n in $nodes; do
    case "$n" in *-tools) ;; *) docker start "$n" >/dev/null 2>&1 || true ;; esac
  done
  docker restart "k3d-$CLUSTER-serverlb" >/dev/null 2>&1 || true
  for n in $nodes; do
    case "$n" in *-agent-*) docker restart "$n" >/dev/null 2>&1 || true ;; esac
  done
}

if cluster_up; then
  log "Cluster '$CLUSTER' is already running."
else
  log "Starting k3d cluster '$CLUSTER'..."
  k3d cluster start "$CLUSTER" || recover_cluster
fi
kubectl config use-context "$CTX" >/dev/null 2>&1 || true

# 4. Wait for the API server and nodes
log "Waiting for the Kubernetes API..."
for _ in $(seq 60); do cluster_up && break; sleep 2; done
cluster_up || die "API server did not come up in time. See: docker ps -a ; docker logs k3d-$CLUSTER-serverlb"
kubectl wait --for=condition=Ready nodes --all --timeout="$TIMEOUT"

# 5. Restore workloads (replica counts saved by stop-lakehouse.sh)
log "Restoring workloads in namespace '$NS'..."
if [[ -s "$STATE_FILE" ]]; then
  while IFS='=' read -r name replicas; do
    [[ -z "$name" ]] && continue
    kubectl -n "$NS" scale deployment "$name" --replicas="${replicas:-1}" >/dev/null 2>&1 \
      || warn "Could not scale deployment '$name'"
  done < "$STATE_FILE"
else
  warn "No saved state at $STATE_FILE, scaling every deployment to 1"
  kubectl -n "$NS" scale deployment --all --replicas=1 >/dev/null
fi

# 6. Wait until deployments are rolled out (postgres first)
mapfile -t DEPLOYS < <(kubectl -n "$NS" get deployment -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | sort -r)
for d in "${DEPLOYS[@]}"; do
  replicas="$(kubectl -n "$NS" get deployment "$d" -o jsonpath='{.spec.replicas}')"
  [[ "${replicas:-0}" -eq 0 ]] && continue
  log "Waiting for deployment/$d..."
  kubectl -n "$NS" rollout status "deployment/$d" --timeout="$TIMEOUT" \
    || warn "deployment/$d not ready yet (check: kubectl -n $NS describe pod -l app=$d)"
done

log "Status:"
kubectl -n "$NS" get pods,pvc,svc

cat <<EOF

Ready.
  MinIO console : http://localhost:30090   (admin / password123)
  MinIO API     : http://localhost:30000
  PostgreSQL    : localhost:30432
  Stop later    : ./stop-lakehouse.sh   (add --full to also stop the cluster)
EOF
