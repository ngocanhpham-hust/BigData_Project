"""Speed layer to a NoSQL serving store: Kafka minute bars -> Redis.

Structured Streaming reads the Kafka topic, validates bars, keeps 15-minute
tumbling-window aggregates per symbol under a watermark, and pushes each
updated window to Redis in `update` output mode through foreachBatch:

  HSET <prefix>:latest:<SYMBOL>  ts, close, volume          (last bar seen)
  HSET <prefix>:win15:<SYMBOL>   window_start, avg_close, high, low, volume, bars
  SADD <prefix>:symbols <SYMBOL>   (prefix: REDIS_PREFIX, default quote)

Redis is a serving cache for the newest bars; Iceberg stays the system of
record, so losing Redis loses no data.
"""
import os

from pyspark.sql import functions as F

from lakehouse import build_spark, parse_quotes
from redis_resp import Redis


def window_aggregate(bars, watermark, window):
    return (bars.withWatermark("ts", watermark)
            .groupBy("symbol", F.window("ts", window).alias("w"))
            .agg(F.avg("close").alias("avg_close"), F.max("high").alias("high"),
                 F.min("low").alias("low"), F.sum("volume").alias("volume"),
                 F.count("*").alias("bars"),
                 F.max_by("close", "ts").alias("last_close"),
                 F.max("ts").alias("last_ts")))


def write_batch(rows, host, port, prefix="quote"):
    """Runs on the driver; the update batch holds only changed windows."""
    r = Redis(host, port)
    try:
        for row in rows:
            sym = row["symbol"]
            r.command("SADD", f"{prefix}:symbols", sym)
            # The key holds the newest window only: an update to an older window must not win.
            stored = r.command("HGET", f"{prefix}:win15:{sym}", "window_start")
            if stored is None or str(row["w"]["start"]) >= stored:
                r.command("HSET", f"{prefix}:win15:{sym}", "window_start", str(row["w"]["start"]),
                          "avg_close", f"{row['avg_close']:.4f}", "high", row["high"], "low", row["low"],
                          "volume", row["volume"] or 0, "bars", row["bars"])
            latest = r.command("HGET", f"{prefix}:latest:{sym}", "ts")
            if latest is None or str(row["last_ts"]) >= latest:
                r.command("HSET", f"{prefix}:latest:{sym}", "ts", str(row["last_ts"]),
                          "close", row["last_close"], "volume", row["volume"] or 0)
    finally:
        r.close()


def main():
    spark = build_spark("lakehouse-serve-redis")
    host, port = os.getenv("REDIS_HOST", "redis-service"), int(os.getenv("REDIS_PORT", "6379"))
    prefix = os.getenv("REDIS_PREFIX", "quote")
    mode = os.getenv("SERVE_OUTPUT_MODE", "update")  # update or complete
    checkpoint = os.getenv("CHECKPOINT", "s3a://cleansed-zone/checkpoints/redis_serving_v1")
    kafka = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "kafka-service:9092"))
             .option("subscribe", os.getenv("KAFKA_TOPIC", "stock-quotes-real"))
             .option("startingOffsets", os.getenv("KAFKA_STARTING_OFFSETS", "earliest"))
             .option("maxOffsetsPerTrigger", os.getenv("KAFKA_MAX_OFFSETS", "50000"))
             .option("failOnDataLoss", "true").load()
             .selectExpr("CAST(key AS STRING) key", "CAST(value AS STRING) value",
                         "timestamp AS ts", "topic", "partition", "offset"))
    agg = window_aggregate(parse_quotes(kafka), os.getenv("STREAM_WATERMARK", "10 minutes"),
                           os.getenv("SERVE_WINDOW", "15 minutes"))

    fail_at = os.getenv("FAIL_ONCE_AT_BATCH")  # fault-injection for tests; unset in normal runs

    def sink(batch_df, batch_id):
        rows = batch_df.collect()  # small: one row per symbol and updated window
        write_batch(rows, host, port, prefix)
        print(f"[serve] batch={batch_id} windows={len(rows)}", flush=True)
        if fail_at is not None and batch_id == int(fail_at):
            r = Redis(host, port)
            try:
                first_time = r.command("SETNX", f"{prefix}:__failed_once__", "1") == "1"
            finally:
                r.close()
            if first_time:  # crash after the write but before the batch is committed
                raise RuntimeError(f"injected failure after batch {batch_id}")

    writer = (agg.writeStream.outputMode(mode).foreachBatch(sink)
              .option("checkpointLocation", checkpoint).queryName("redis-serving"))
    writer = (writer.trigger(availableNow=True) if os.getenv("STREAM_AVAILABLE_NOW") == "1"
              else writer.trigger(processingTime=os.getenv("STREAM_TRIGGER", "60 seconds")))
    query = writer.start()
    try:
        query.awaitTermination()
    finally:
        if query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
