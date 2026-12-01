"""Bao tri bang Iceberg: gop file nho, xoa snapshot cu, don file mo coi.

Streaming sinh rat nhieu file nho; khong bao tri thi Trino doc cham dan.
Chay: bash analytics/pipeline.sh maintenance   (them RETAIN_DAYS=7 de doi thoi gian giu snapshot)
"""
import os
from datetime import datetime, timedelta

from lakehouse import DAILY_TABLE, MINUTE_TABLE, RAW_QUOTES_TABLE, build_spark

RETAIN_DAYS = int(os.getenv("RETAIN_DAYS", "7"))


def main():
    spark = build_spark("lakehouse-maintenance")
    try:
        cutoff = (datetime.now() - timedelta(days=RETAIN_DAYS)).strftime("%Y-%m-%d %H:%M:%S")
        for table in (DAILY_TABLE, RAW_QUOTES_TABLE, MINUTE_TABLE):
            if not spark.catalog.tableExists(table):
                print(f"[maintenance] skip {table} (chua ton tai)", flush=True)
                continue
            catalog, namespace, name = table.split(".")
            target = f"{catalog}.{namespace}.{name}"
            print(f"[maintenance] {table}: rewrite_data_files", flush=True)
            spark.sql(f"CALL {catalog}.system.rewrite_data_files(table => '{namespace}.{name}')").show(truncate=False)
            print(f"[maintenance] {table}: expire_snapshots older_than={cutoff}", flush=True)
            spark.sql(f"""CALL {catalog}.system.expire_snapshots(
                table => '{namespace}.{name}', older_than => TIMESTAMP '{cutoff}', retain_last => 3)""").show(truncate=False)
            print(f"[maintenance] {table}: remove_orphan_files", flush=True)
            spark.sql(f"""CALL {catalog}.system.remove_orphan_files(
                table => '{namespace}.{name}', older_than => TIMESTAMP '{cutoff}')""").show(truncate=False)
            print(f"[maintenance] {target} rows={spark.table(target).count()}", flush=True)
        print("[maintenance] DONE", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
