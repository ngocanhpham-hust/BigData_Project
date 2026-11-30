#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mode="${1:?Usage: bash analytics/benchmark.sh batch|publish|stream|dbt [RUN_ID]}"
export SPARK_DRIVER_NODE_ROLE=storage
export SPARK_JOB_TIMEOUT="${SPARK_JOB_TIMEOUT:-6h}"

if [[ "$mode" == publish || "$mode" == stream ]]; then
  run="${2:?Set a new lowercase RUN_ID for each benchmark topic}"
  if [[ ! "$run" =~ ^[a-z0-9][a-z0-9-]{0,30}$ ]]; then
    echo 'RUN_ID must contain 1–31 lowercase letters, digits or hyphens.' >&2
    exit 2
  fi
  export KAFKA_TOPIC="stock-quotes-benchmark-$run"
  export STOCK_STREAM_NAMESPACE="stock_benchmark_${run//-/_}"
  export EXPECTED_STREAM_ROWS=30000000
fi

case "$mode" in
  batch)
    bash analytics/trino.sh pause
    bash analytics/pipeline.sh batch SPARK_SHUFFLE_PARTITIONS=16
    ;;
  publish)
    bash analytics/trino.sh pause
    source="${3:-data/raw/synthetic/minute_bars_2026.parquet}"
    python3 - "$source" <<'PY'
import sys
import pyarrow.parquet as pq
n = pq.ParquetFile(sys.argv[1]).metadata.num_rows
if n != 30_000_000:
    raise SystemExit(f"Expected full dataset of 30 million rows, found {n:,}")
PY
    KAFKA_PARTITIONS=1 KAFKA_RETENTION_MS=-1 bash ingestion/kafka.sh apply
    if [[ "$(bash ingestion/kafka.sh count)" != 0 ]]; then
      echo 'Benchmark topic already has records. Use a fresh RUN_ID for a new publish.' >&2
      exit 1
    fi
    bash ingestion/kafka.sh publish "$source"
    count=$(bash ingestion/kafka.sh count)
    printf '[benchmark] kafka_rows=%s\n' "$count"
    if [[ "$count" != "$EXPECTED_STREAM_ROWS" ]]; then
      echo 'Unexpected Kafka record count. Keep this run separate for diagnosis.' >&2
      exit 1
    fi
    ;;
  stream)
    bash analytics/trino.sh pause
    count=$(bash ingestion/kafka.sh count)
    if [[ "$count" != "$EXPECTED_STREAM_ROWS" ]]; then
      echo "Expected $EXPECTED_STREAM_ROWS retained Kafka records; found $count." >&2
      exit 1
    fi
    bash analytics/pipeline.sh stream \
      "KAFKA_TOPIC=$KAFKA_TOPIC" "STOCK_STREAM_NAMESPACE=$STOCK_STREAM_NAMESPACE" \
      "CHECKPOINT=s3a://cleansed-zone/checkpoints/benchmark/$run" \
      KAFKA_MAX_OFFSETS=100000 ICEBERG_MAX_ROWS_PER_BATCH=100000 \
      'STREAM_WATERMARK=1 hour' SPARK_STREAM_ROCKSDB=1 SPARK_SHUFFLE_PARTITIONS=8
    ;;
  dbt)
    bash analytics/trino.sh start
    bash analytics/pipeline.sh dbt data/raw/dim_symbol.csv
    ;;
  *) echo "Unknown mode: $mode" >&2; exit 2 ;;
esac
