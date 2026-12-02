#!/usr/bin/env bash
# Đưa nến phút thật (NiFi -> Kafka topic stock-quotes-real) vào Iceberg và kiểm tra.
#   bash analytics/real_quotes.sh ingest   Spark đọc offset mới, ghi vào iceberg.stock_real
#   bash analytics/real_quotes.sh verify   đối chiếu số dòng raw và minute với Kafka
# Checkpoint cố định nên mỗi lần chạy chỉ xử lý phần dữ liệu mới.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export SPARK_DRIVER_NODE_ROLE=storage
export KAFKA_TOPIC="${KAFKA_TOPIC:-stock-quotes-real}"
ns="${STOCK_STREAM_NAMESPACE:-stock_real}"
ckpt="${CHECKPOINT:-s3a://cleansed-zone/checkpoints/real/v2}"
run() {
  local job
  job=$(bash scripts/spark-k8s.sh "$@")
  kubectl -n lakehouse wait --for=condition=complete --timeout="${SPARK_JOB_TIMEOUT:-900s}" "$job" >/dev/null
  kubectl -n lakehouse logs "$job" | grep -E '^\[(verify|stream)\]|AssertionError' || true
}
case "${1:-}" in
  ingest) run stream STREAM_AVAILABLE_NOW=1 "KAFKA_TOPIC=$KAFKA_TOPIC" "STOCK_STREAM_NAMESPACE=$ns" \
            "CHECKPOINT=$ckpt" 'STREAM_WATERMARK=1 hour' ;;
  verify) printf '[kafka] rows=%s\n' "$(KAFKA_TOPIC=$KAFKA_TOPIC bash ingestion/kafka.sh count | tail -1)"
          run verify VERIFY_STREAM=1 "STOCK_STREAM_NAMESPACE=$ns" ;;
  *) echo 'Usage: bash analytics/real_quotes.sh ingest|verify' >&2; exit 2 ;;
esac
