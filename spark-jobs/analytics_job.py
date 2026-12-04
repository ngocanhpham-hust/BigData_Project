"""Spark analytics on daily prices: windows, joins, pivot, UDF, caching, plans.

Reads iceberg.stock.stock_prices_daily and the symbol dimension, then writes two
Iceberg tables:
  * stock.spark_price_signals  - per symbol and day: 20-day moving average,
    daily return, volume rank inside the sector, volume tier (Python UDF)
  * stock.spark_exchange_monthly - monthly average turnover pivoted by exchange

Techniques shown (and the plan evidence printed to the log):
  * partition pruning: the date filter on a table partitioned by years(trade_date)
  * broadcast join: the 1.5k-row dimension against the multi-million-row prices
  * sort-merge join: prices against a per-sector-per-day aggregate, forced with a hint
  * window functions: avg over a row frame, lag, rank
  * pivot: months x exchange
  * Python UDF with a business rule
  * persist/unpersist of the shared intermediate result
  * explain("formatted") of both joins
"""
import json
import os

from pyspark.sql import Window, functions as F, types as T

from lakehouse import DAILY_TABLE, build_spark

SIGNALS_TABLE = "iceberg.stock.spark_price_signals"
PIVOT_TABLE = "iceberg.stock.spark_exchange_monthly"
EXCHANGES = ["HOSE", "HNX", "UPCOM"]


def volume_tier(volume, sector_rank):
    """Business rule: label a day by traded volume and rank within its sector."""
    if volume is None or sector_rank is None:
        return "unknown"
    if sector_rank <= 3:
        return "leader"
    if volume >= 1_000_000:
        return "active"
    return "quiet"


volume_tier_udf = F.udf(volume_tier, T.StringType())


def read_dim(spark, path):
    dim = (spark.read.option("header", "true").csv(path)
           .select(F.upper(F.trim("symbol")).alias("symbol"),
                   F.coalesce(F.col("sector"), F.lit("Unknown")).alias("sector")))
    return dim.dropDuplicates(["symbol"])


def build_signals(prices, dim, since):
    """prices: clean daily rows; dim: symbol -> sector. Returns (signals, plan_checks)."""
    # Partition pruning: the table is partitioned by years(trade_date).
    recent = prices.filter(F.col("trade_date") >= F.lit(since).cast("date"))
    # Broadcast join: tiny dimension, large fact.
    joined = recent.join(F.broadcast(dim), "symbol", "left").withColumn(
        "sector", F.coalesce("sector", F.lit("Unknown")))

    by_symbol = Window.partitionBy("symbol").orderBy("trade_date")
    frame20 = by_symbol.rowsBetween(-19, 0)
    by_sector_day = Window.partitionBy("sector", "trade_date").orderBy(F.desc("volume"))
    enriched = (joined
                .withColumn("ma20", F.avg("adj_close").over(frame20))
                .withColumn("prev_close", F.lag("adj_close").over(by_symbol))
                .withColumn("daily_return",
                            F.when(F.col("prev_close") > 0,
                                   F.col("adj_close") / F.col("prev_close") - 1))
                .withColumn("sector_volume_rank", F.rank().over(by_sector_day)))

    # Sort-merge join: per sector-day aggregate joined back, merge hint forced.
    sector_day = (enriched.groupBy("sector", "trade_date")
                  .agg(F.avg("daily_return").alias("sector_avg_return"),
                       F.sum("volume").alias("sector_volume")))
    signals = (enriched.join(sector_day.hint("merge"), ["sector", "trade_date"])
               .withColumn("excess_return", F.col("daily_return") - F.col("sector_avg_return"))
               .withColumn("volume_tier", volume_tier_udf("volume", "sector_volume_rank"))
               .select("symbol", "trade_date", "exchange", "sector", "adj_close", "volume",
                       "ma20", "daily_return", "sector_avg_return", "excess_return",
                       "sector_volume_rank", "volume_tier"))
    return signals


def build_pivot(prices):
    monthly = (prices.withColumn("month", F.date_trunc("month", "trade_date").cast("date"))
               .groupBy("month", "exchange").agg(F.avg("value").alias("avg_value")))
    return (monthly.groupBy("month").pivot("exchange", EXCHANGES)
            .agg(F.first("avg_value")).orderBy("month"))


def plan_text(spark, df):
    mode = spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")
    return df._jdf.queryExecution().explainString(mode)


def main():
    spark = build_spark("lakehouse-analytics")
    since = os.getenv("ANALYTICS_SINCE", "2024-01-01")
    dim_path = os.getenv("DIM_SYMBOL_PATH", "s3a://raw-zone/dim_symbol.csv")
    try:
        prices = spark.table(DAILY_TABLE)
        dim = read_dim(spark, dim_path)
        signals = build_signals(prices, dim, since)
        plan = plan_text(spark, signals)  # before persist, so the joins are visible
        signals = signals.persist()
        try:
            checks = {"broadcast_join": "BroadcastHashJoin" in plan,
                      "sort_merge_join": "SortMergeJoin" in plan,
                      "date_filter_in_plan": "trade_date" in plan and "Filter" in plan}
            print("[analytics] plan\n" + plan, flush=True)
            rows = signals.count()
            (signals.writeTo(SIGNALS_TABLE).using("iceberg")
             .tableProperty("format-version", "2").createOrReplace())
            pivot = build_pivot(prices.filter(F.col("trade_date") >= F.lit(since).cast("date")))
            (pivot.writeTo(PIVOT_TABLE).using("iceberg")
             .tableProperty("format-version", "2").createOrReplace())
            result = {"since": since, "signal_rows": rows,
                      "signals_table": SIGNALS_TABLE, "pivot_rows": spark.table(PIVOT_TABLE).count(),
                      "pivot_table": PIVOT_TABLE, "plan_checks": checks}
            print("[analytics] " + json.dumps(result), flush=True)
        finally:
            signals.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
