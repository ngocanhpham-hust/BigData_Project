#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mode="${1:?Usage: bash ingestion/kafka.sh apply|publish|describe|count [SOURCE]}"
kube=(kubectl -n lakehouse)
broker=kafka-service:9092
topic="${KAFKA_TOPIC:-stock-quotes}"
case "$mode" in
  apply)
    "${kube[@]}" apply -f "$ROOT/ingestion/kafka.yaml"
    "${kube[@]}" rollout status deployment/kafka --timeout=300s
    "${kube[@]}" exec deployment/kafka -- /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server "$broker" --create --if-not-exists \
      --topic "$topic" --partitions "${KAFKA_PARTITIONS:-3}" --replication-factor 1 \
      --config "retention.ms=${KAFKA_RETENTION_MS:-604800000}"
    ;;
  publish)
    source="${2:-$ROOT/data/sample/minute_bars_sample.csv}"
    python3 "$ROOT/ingestion/kafka_records.py" "$source" |
      "${kube[@]}" exec -i deployment/kafka -- /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server "$broker" --topic "$topic" \
        --producer-property acks=all --producer-property enable.idempotence=true \
        --producer-property compression.type=lz4 \
        --property parse.key=true --property $'key.separator=\t'
    ;;
  describe)
    "${kube[@]}" exec deployment/kafka -- /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server "$broker" --describe --topic "$topic"
    ;;
  count)
    offsets() {
      "${kube[@]}" exec deployment/kafka -- /opt/kafka/bin/kafka-get-offsets.sh \
        --bootstrap-server "$broker" --topic "$topic" --time "$1"
    }
    before=$(offsets -2)
    after=$(offsets -1)
    printf '%s\n' "$before" "$after" | awk -F: -v topic="$topic" '
      $1 == topic && $3 ~ /^[0-9]+$/ {
        if ($2 in start) { rows += $3 - start[$2]; matched++ }
        else { start[$2] = $3; partitions++ }
      }
      END { if (!partitions || matched != partitions) exit 1; printf "%.0f\n", rows }
    '
    ;;
  *) echo "Unknown mode: $mode" >&2; exit 2 ;;
esac
