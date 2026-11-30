"""Kafka -> immutable envelope table -> validated, deduplicated minute bars.

Each native Iceberg sink has a separate durable checkpoint. Invalid JSON stays
in quotes_raw for audit. Duplicate suppression is bounded by the watermark;
starting with a new checkpoint is a replay, not a recovery.
"""
import os

from lakehouse import MINUTE_TABLE, RAW_QUOTES_TABLE, build_spark, ensure_tables, parse_quotes


def start_raw(spark, transport, checkpoint, available_now=False):
    writer = (transport.writeStream.format("iceberg").outputMode("append")
              .option("fanout-enabled", "true").option("checkpointLocation", checkpoint)
              .queryName("stock-quotes-raw"))
    writer = writer.trigger(availableNow=True) if available_now else writer.trigger(
        processingTime=os.getenv("STREAM_TRIGGER", "60 seconds"))
    return writer.toTable(RAW_QUOTES_TABLE)


def start_clean(spark, checkpoint, available_now=False):
    reader = spark.readStream.format("iceberg")
    rows_per_batch = os.getenv("ICEBERG_MAX_ROWS_PER_BATCH")
    if rows_per_batch:
        reader = reader.option("streaming-max-rows-per-micro-batch", rows_per_batch)
    source = reader.load(RAW_QUOTES_TABLE)
    clean = (parse_quotes(source)
             .withWatermark("ts", os.getenv("STREAM_WATERMARK", "10 minutes"))
             .dropDuplicatesWithinWatermark(["symbol", "ts", "source"]))
    writer = (clean.writeStream.format("iceberg").outputMode("append")
              .option("fanout-enabled", "true").option("checkpointLocation", checkpoint)
              .queryName("stock-quotes-minute"))
    if available_now and rows_per_batch:
        # Iceberg 1.5.2 implements admission control, but not AvailableNow.
        writer = writer.trigger(processingTime="0 seconds")
    elif available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=os.getenv("STREAM_TRIGGER", "60 seconds"))
    return writer.toTable(MINUTE_TABLE)


def main():
    spark = build_spark("lakehouse-streaming-ingest")
    queries = []
    try:
        ensure_tables(spark)
        root = os.getenv("CHECKPOINT", "s3a://cleansed-zone/checkpoints/stock_quotes_v1").rstrip("/")
        available = os.getenv("STREAM_AVAILABLE_NOW") == "1"
        kafka = (spark.readStream.format("kafka")
                 .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "kafka-service:9092"))
                 .option("subscribe", os.getenv("KAFKA_TOPIC", "stock-quotes"))
                 .option("startingOffsets", os.getenv("KAFKA_STARTING_OFFSETS", "earliest"))
                 .option("maxOffsetsPerTrigger", os.getenv("KAFKA_MAX_OFFSETS", "50000"))
                 .option("failOnDataLoss", "true").load()
                 .selectExpr("CAST(key AS STRING) key", "CAST(value AS STRING) value",
                             "timestamp AS ts", "topic", "partition", "offset"))
        queries.append(start_raw(spark, kafka, root + "/raw", available))
        if available:
            queries[0].awaitTermination()
        queries.append(start_clean(spark, root + "/minute", available))
        if available and os.getenv("ICEBERG_MAX_ROWS_PER_BATCH"):
            queries[-1].processAllAvailable()
            queries[-1].stop()
        elif available:
            queries[-1].awaitTermination()
        else:
            spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
