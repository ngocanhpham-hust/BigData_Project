#!/usr/bin/env bash
# Mở các giao diện của cụm K3s ra máy này, tự mở lại cổng khi pod khởi động lại.
#   bash scripts/open-ui.sh start [--open]   mở cổng (và mở trình duyệt)
#   bash scripts/open-ui.sh status           xem cổng nào đang sống
#   bash scripts/open-ui.sh stop             tắt các cổng do script này mở
# Đặt PRO_HOST=user@máy để nối thêm tunnel SSH ngược sang máy khác và mở ở đó.
set -euo pipefail
NS=lakehouse
STATE="${TMPDIR:-/tmp}/lakehouse-ui"
mkdir -p "$STATE"
# tên|service|cổng local|cổng service|đường dẫn|scheme
UIS=(
  "minio|minio-service|29090|9090|/|http"
  "trino|trino-coordinator|28080|8080|/ui/|http"
  "nifi|nifi|8443|8443|/nifi/|https"
)

forward_loop() {
  local name=$1 svc=$2 lport=$3 rport=$4
  while true; do
    kubectl -n "$NS" port-forward --address 127.0.0.1 "svc/$svc" "$lport:$rport" >>"$STATE/$name.log" 2>&1 || true
    sleep 3
  done
}

alive() { curl -sk -o /dev/null --max-time 4 "$1://127.0.0.1:$2$3"; }

start() {
  stop quiet
  for ui in "${UIS[@]}"; do
    IFS='|' read -r name svc lport rport path scheme <<<"$ui"
    forward_loop "$name" "$svc" "$lport" "$rport" &
    echo $! >"$STATE/$name.pid"
  done
  if [[ -n "${PRO_HOST:-}" ]]; then
    (while true; do
       ssh -N -o BatchMode=yes -o ServerAliveInterval=30 -o ExitOnForwardFailure=yes \
         -R 127.0.0.1:29090:127.0.0.1:29090 -R 127.0.0.1:28080:127.0.0.1:28080 \
         -R 127.0.0.1:8443:127.0.0.1:8443 "$PRO_HOST" >>"$STATE/tunnel.log" 2>&1 || true
       sleep 5
     done) &
    echo $! >"$STATE/tunnel.pid"
  fi
  sleep 5
  status
  if [[ "${1:-}" == --open ]]; then
    for ui in "${UIS[@]}"; do
      IFS='|' read -r name svc lport rport path scheme <<<"$ui"
      if [[ -n "${PRO_HOST:-}" ]]; then ssh -o BatchMode=yes "$PRO_HOST" "open '$scheme://127.0.0.1:$lport$path'" || true
      else open "$scheme://127.0.0.1:$lport$path"; fi
    done
  fi
}

stop() {
  for f in "$STATE"/*.pid; do
    [[ -e "$f" ]] || continue
    pid=$(cat "$f")
    pkill -P "$pid" 2>/dev/null || true
    kill "$pid" 2>/dev/null || true
    rm -f "$f"
  done
  [[ "${1:-}" == quiet ]] || echo "đã tắt các cổng do script này mở"
}

status() {
  for ui in "${UIS[@]}"; do
    IFS='|' read -r name svc lport rport path scheme <<<"$ui"
    if alive "$scheme" "$lport" "$path"; then echo "  mở   $name  $scheme://127.0.0.1:$lport$path"
    else echo "  chưa  $name  (pod có thể đang khởi động, thử lại sau vài giây)"; fi
  done
}

case "${1:-}" in
  start) start "${2:-}" ;;
  stop) stop ;;
  status) status ;;
  *) echo 'Usage: bash scripts/open-ui.sh start [--open] | status | stop' >&2; exit 2 ;;
esac
