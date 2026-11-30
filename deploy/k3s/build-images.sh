#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
architecture="${1:-arm64}"
output="${2:-}"
case "$architecture" in arm64|amd64) ;; *) exit 2 ;; esac
minio=stock-lakehouse-minio:2024-06-13
spark=stock-lakehouse-spark:3.5.1-iceberg1.5.2
docker build --platform "linux/$architecture" -f "$ROOT/tests/spark/Dockerfile.minio" -t "$minio" "$ROOT/tests/spark"
docker build --platform "linux/$architecture" -f "$ROOT/spark/Dockerfile" -t "$spark" "$ROOT"
if [[ -n "$output" ]]; then
  docker save -o "$output" "$minio" "$spark"
fi
