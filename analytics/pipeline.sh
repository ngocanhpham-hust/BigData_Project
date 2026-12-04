#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mode="${1:?Usage: bash analytics/pipeline.sh sample|batch|stream|dbt|maintenance|analytics|serve|ml|agg|graph|ts|smoke [args]}"
shift

spark_job() {
  local job started
  started=$SECONDS
  job=$(bash scripts/spark-k8s.sh "$@")
  printf '[pipeline] waiting for %s\n' "$job"
  if ! kubectl -n lakehouse wait --for=condition=complete --timeout="${SPARK_JOB_TIMEOUT:-900s}" "$job"; then
    kubectl -n lakehouse describe "$job" >&2 || true
    kubectl -n lakehouse logs "$job" >&2 || true
    return 1
  fi
  kubectl -n lakehouse logs "$job"
  printf '[pipeline] %s elapsed_seconds=%s\n' "$job" "$((SECONDS - started))"
}

case "$mode" in
  sample) spark_job sample ;;
  batch)
    spark_job batch "$@"
    spark_job verify
    ;;
  stream)
    spark_job stream STREAM_AVAILABLE_NOW=1 "$@"
    spark_job verify VERIFY_STREAM=1 \
      "STOCK_STREAM_NAMESPACE=${STOCK_STREAM_NAMESPACE:-stock}" \
      "EXPECTED_STREAM_ROWS=${EXPECTED_STREAM_ROWS:-}"
    ;;
  maintenance) spark_job maintenance "$@" ;;
  analytics) spark_job analytics "$@" ;;
  ml) spark_job ml "$@" ;;
  agg) spark_job agg "$@" ;;
  graph) spark_job graph "$@" ;;
  ts) spark_job ts "$@" ;;
  serve) spark_job serve STREAM_AVAILABLE_NOW=1 "$@" ;;
  dbt) bash analytics/dbt.sh "$@" ;;
  smoke)
    spark_job sample
    spark_job batch RAW_PATH=s3a://raw-zone/samples/stock_prices_daily
    spark_job verify
    bash analytics/dbt.sh data/sample/dim_symbol_sample.csv
    ;;
  *) echo "Unknown mode: $mode" >&2; exit 2 ;;
esac
