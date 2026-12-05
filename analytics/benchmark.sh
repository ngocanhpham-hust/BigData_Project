#!/usr/bin/env bash
# Full daily-price run on the K3s cluster: Spark batch, then dbt through Trino.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mode="${1:?Usage: bash analytics/benchmark.sh batch|dbt}"
export SPARK_DRIVER_NODE_ROLE=storage
export SPARK_JOB_TIMEOUT="${SPARK_JOB_TIMEOUT:-6h}"

case "$mode" in
  batch)
    bash analytics/trino.sh pause
    bash analytics/pipeline.sh batch SPARK_SHUFFLE_PARTITIONS=16
    ;;
  dbt)
    bash analytics/trino.sh start
    bash analytics/pipeline.sh dbt data/raw/dim_symbol.csv
    ;;
  *) echo "Unknown mode: $mode" >&2; exit 2 ;;
esac
