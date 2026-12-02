#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
seed="${1:?Usage: bash analytics/dbt.sh DIM_SYMBOL_CSV}"
port="${TRINO_PORT:-18080}"
schema="${DBT_SCHEMA:-analytics}"
[[ "$schema" =~ ^[a-z][a-z0-9_]*$ ]] || { echo "DBT_SCHEMA must be a lowercase SQL identifier" >&2; exit 2; }
temp="$(mktemp -d)"
pid=
cleanup() {
  if [[ -n "$pid" ]]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  rm -rf "$temp"
}
trap cleanup EXIT
mkdir -p "$temp/dbt/models" "$temp/dbt/seeds" "$temp/dbt/tests"
cp "$ROOT/dbt/dbt_project.yml" "$temp/dbt/"
cp -R "$ROOT/dbt/models/." "$temp/dbt/models/"
cp -R "$ROOT/dbt/tests/." "$temp/dbt/tests/"
cp "$seed" "$temp/dbt/seeds/seed_dim_symbol.csv"

kubectl -n lakehouse port-forward --address 127.0.0.1 svc/trino-coordinator "$port:8080" >"$temp/forward.log" 2>&1 &
pid=$!
for ((attempt=0; attempt<30; attempt++)); do
  if ! kill -0 "$pid" 2>/dev/null; then
    cat "$temp/forward.log" >&2
    exit 1
  fi
  if grep -q "Forwarding from 127.0.0.1:" "$temp/forward.log" &&
     curl -fsS --max-time 2 "http://127.0.0.1:$port/v1/info" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
if [[ "$attempt" -eq 30 ]]; then
  cat "$temp/forward.log" >&2
  echo 'Trino port-forward did not become ready' >&2
  exit 1
fi

TRINO_PORT="$port" DBT_SCHEMA="$schema" "${DBT_PYTHON:-python3}" - <<'PY'
import os
from trino.dbapi import connect

cursor = connect(host="127.0.0.1", port=int(os.environ["TRINO_PORT"]), user="dbt").cursor()
cursor.execute("SELECT count(*) FROM iceberg.stock.stock_prices_daily")
daily_rows = cursor.fetchone()[0]
if not daily_rows:
    raise RuntimeError("Spark daily table is empty")
print(f"[trino] daily_rows={daily_rows}", flush=True)
cursor.execute(
    f"CREATE SCHEMA IF NOT EXISTS iceberg.{os.environ['DBT_SCHEMA']} "
    f"WITH (location = 's3://curated-zone/{os.environ['DBT_SCHEMA']}')"
)
cursor.fetchall()
PY

cat > "$temp/profiles.yml" <<EOF_PROFILE
lakehouse_stock:
  target: demo
  outputs:
    demo:
      type: trino
      method: none
      host: 127.0.0.1
      port: $port
      user: dbt
      database: iceberg
      schema: $schema
      threads: 2
EOF_PROFILE

dbt_bin="${DBT_BIN:-dbt}"
opts=(--project-dir "$temp/dbt" --profiles-dir "$temp")
"$dbt_bin" seed --full-refresh "${opts[@]}"
"$dbt_bin" run "${opts[@]}"
"$dbt_bin" test "${opts[@]}"
