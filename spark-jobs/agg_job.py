"""Advanced aggregation techniques on the daily prices.

1. unpivot: the monthly turnover table is pivoted by exchange (analytics_job.py);
   here it is unpivoted back to long form and checked against the source
   aggregate (row count, sum, largest difference).
2. custom aggregation: maximum drawdown per symbol computed with a fold over the
   ordered price series (higher-order function aggregate on collect_list), then
   cross-checked against an independent window-function computation.
3. bucketing: Iceberg has no Hive-style bucketBy, it has the bucket partition
   transform. A copy of the daily table partitioned by bucket(16, symbol) is
   compared with the original (partitioned by year) on a point query for one
   symbol: scan tasks and time.

Writes stock.spark_symbol_drawdown and stock.spark_exchange_monthly_long. The
bucketed copy is dropped at the end unless KEEP_BUCKETED=1.
"""
import json
import os
import statistics
import time

from pyspark.sql import Window, functions as F

from analytics_job import EXCHANGES, PIVOT_TABLE
from lakehouse import DAILY_TABLE, build_spark

DRAWDOWN_TABLE = "iceberg.stock.spark_symbol_drawdown"
LONG_TABLE = "iceberg.stock.spark_exchange_monthly_long"
BUCKET_TABLE = "iceberg.stock.spark_prices_bucketed"


def max_drawdown_fold(series):
    """series: array<struct<trade_date, adj_close>> sorted by date -> max drawdown (<= 0)."""
    zero = F.struct(F.lit(None).cast("double").alias("peak"), F.lit(0.0).alias("mdd"))

    def merge(acc, x):
        peak = (F.when(acc["peak"].isNull() | (x["adj_close"] > acc["peak"]), x["adj_close"])
                .otherwise(acc["peak"]))
        return F.struct(peak.alias("peak"),
                        F.least(acc["mdd"], x["adj_close"] / peak - 1).alias("mdd"))

    return F.aggregate(series, zero, merge, lambda acc: acc["mdd"])


def drawdown_by_fold(prices):
    series = prices.groupBy("symbol").agg(
        F.array_sort(F.collect_list(F.struct("trade_date", "adj_close"))).alias("series"))
    return series.select("symbol", max_drawdown_fold(F.col("series")).alias("max_drawdown"))


def drawdown_by_window(prices):
    run_max = Window.partitionBy("symbol").orderBy("trade_date").rowsBetween(
        Window.unboundedPreceding, 0)
    return (prices.withColumn("dd", F.col("adj_close") / F.max("adj_close").over(run_max) - 1)
            .groupBy("symbol").agg(F.min("dd").alias("max_drawdown_window")))


def monthly_turnover(prices):
    return (prices.withColumn("month", F.date_trunc("month", "trade_date").cast("date"))
            .groupBy("month", "exchange").agg(F.avg("value").alias("avg_value")))


def scan_tasks(spark, group):
    tracker = spark.sparkContext.statusTracker()
    stages = set()
    for job_id in tracker.getJobIdsForGroup(group):
        info = tracker.getJobInfo(job_id)
        if info:
            stages.update(info.stageIds)
    counts = [tracker.getStageInfo(s).numTasks for s in stages if tracker.getStageInfo(s)]
    return max(counts) if counts else None


def point_query(spark, table, symbol, repeats=5):
    sql = f"SELECT count(*) AS c, avg(adj_close) AS a FROM {table} WHERE symbol = '{symbol}'"
    spark.sql(sql).first()  # warm-up: metadata and class loading
    times, tasks, row = [], None, None
    for i in range(repeats):
        group = f"pq-{table.split('.')[-1]}-{i}"
        spark.sparkContext.setJobGroup(group, "point query")
        started = time.perf_counter()
        row = spark.sql(sql).first()
        times.append(time.perf_counter() - started)
        tasks = scan_tasks(spark, group) or tasks
    return {"rows": row["c"], "avg": round(row["a"], 6), "median_seconds": round(statistics.median(times), 3),
            "all_seconds": [round(t, 3) for t in times], "scan_stage_tasks": tasks}


def main():
    spark = build_spark("lakehouse-agg")
    since = os.getenv("ANALYTICS_SINCE", "2024-01-01")
    symbol = os.getenv("POINT_SYMBOL", "FPT")
    result = {}
    try:
        prices = spark.table(DAILY_TABLE)
        recent = prices.filter(F.col("trade_date") >= F.lit(since).cast("date"))

        # 1. unpivot
        pivoted = spark.table(PIVOT_TABLE)
        long_form = pivoted.unpivot("month", EXCHANGES, "exchange", "avg_value").dropna(subset=["avg_value"])
        long_form.writeTo(LONG_TABLE).using("iceberg").tableProperty("format-version", "2").createOrReplace()
        source = monthly_turnover(recent).persist()
        joined = spark.table(LONG_TABLE).alias("l").join(source.alias("s"), ["month", "exchange"], "full_outer")
        check = joined.agg(F.count("*").alias("rows"),
                           F.sum(F.when(F.col("l.avg_value").isNull() | F.col("s.avg_value").isNull(), 1).otherwise(0)).alias("missing"),
                           F.max(F.abs(F.col("l.avg_value") - F.col("s.avg_value"))).alias("max_abs_diff")).first()
        result["unpivot"] = {"long_rows": spark.table(LONG_TABLE).count(), "source_rows": source.count(),
                             "unmatched_rows": check["missing"], "max_abs_diff": check["max_abs_diff"]}
        source.unpersist()

        # 2. custom aggregation vs window computation
        folded = drawdown_by_fold(recent)
        windowed = drawdown_by_window(recent)
        both = folded.join(windowed, "symbol").persist()
        both.select("symbol", "max_drawdown").writeTo(DRAWDOWN_TABLE).using("iceberg") \
            .tableProperty("format-version", "2").createOrReplace()
        stats = both.agg(F.count("*").alias("symbols"),
                         F.max(F.abs(F.col("max_drawdown") - F.col("max_drawdown_window"))).alias("max_abs_diff"),
                         F.min("max_drawdown").alias("worst")).first()
        worst = both.orderBy("max_drawdown").first()
        result["drawdown"] = {"symbols": stats["symbols"], "max_abs_diff_vs_window": stats["max_abs_diff"],
                              "worst_symbol": worst["symbol"], "worst_drawdown": round(worst["max_drawdown"], 4)}
        both.unpersist()

        # 3. bucketing (Iceberg bucket transform) vs year partitioning
        spark.sql(f"""CREATE OR REPLACE TABLE {BUCKET_TABLE} USING iceberg
                      PARTITIONED BY (bucket(16, symbol))
                      TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='snappy')
                      AS SELECT * FROM {DAILY_TABLE}""")
        result["bucketing"] = {
            "symbol": symbol,
            "partitioned_by_year": point_query(spark, DAILY_TABLE, symbol),
            "partitioned_by_bucket16": point_query(spark, BUCKET_TABLE, symbol),
            "data_files": {"year": spark.sql(f"SELECT count(*) FROM {DAILY_TABLE}.files").first()[0],
                           "bucket16": spark.sql(f"SELECT count(*) FROM {BUCKET_TABLE}.files").first()[0]}}
        if os.getenv("KEEP_BUCKETED") != "1":
            spark.sql(f"DROP TABLE {BUCKET_TABLE} PURGE")
        print("[agg] " + json.dumps(result, default=str), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
