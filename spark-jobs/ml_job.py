"""Spark MLlib on the signal table: symbol clustering and a next-day direction model.

Input: iceberg.stock.spark_price_signals (written by analytics_job.py).

1. Clustering (KMeans): one row per symbol with mean daily return, volatility
   (standard deviation of daily return) and mean log volume, standardised, k=4.
   Quality is the silhouette score. Result: iceberg.stock.spark_symbol_clusters.
2. Time-series classification (LogisticRegression): predict whether the next
   close is higher than today's, from lagged returns, the gap to the 20-day
   moving average and a volume ratio. The split is by date (the last
   TEST_DAYS calendar days are the test set), never random, so no future data
   leaks into training. Reported: AUC, accuracy and the accuracy of always
   predicting the majority class.

The model is a demonstration of the MLlib pipeline on the lakehouse tables;
no claim is made that it predicts the market.
"""
import json
import os

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import BinaryClassificationEvaluator, ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import Window, functions as F

from lakehouse import build_spark

SIGNALS_TABLE = "iceberg.stock.spark_price_signals"
CLUSTER_TABLE = "iceberg.stock.spark_symbol_clusters"
FEATURES = ["ret_lag0", "ret_lag1", "ret_lag2", "ma_gap", "vol_ratio"]


def symbol_profile(signals, min_days=60):
    return (signals.filter(F.col("daily_return").isNotNull())
            .groupBy("symbol", "sector")
            .agg(F.count("*").alias("days"), F.avg("daily_return").alias("avg_return"),
                 F.stddev("daily_return").alias("volatility"),
                 F.avg(F.log1p("volume")).alias("avg_log_volume"))
            .filter((F.col("days") >= min_days) & F.col("volatility").isNotNull()))


def cluster_symbols(profile, k=4):
    assembler = VectorAssembler(inputCols=["avg_return", "volatility", "avg_log_volume"],
                                outputCol="raw")
    scaler = StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
    model = Pipeline(stages=[assembler, scaler, KMeans(k=k, seed=42, featuresCol="features")]).fit(profile)
    scored = model.transform(profile)
    silhouette = ClusteringEvaluator(featuresCol="features").evaluate(scored)
    return scored, silhouette


def direction_dataset(signals):
    by_symbol = Window.partitionBy("symbol").orderBy("trade_date")
    last20 = by_symbol.rowsBetween(-19, 0)
    return (signals
            .withColumn("ret_lag0", F.col("daily_return"))
            .withColumn("ret_lag1", F.lag("daily_return", 1).over(by_symbol))
            .withColumn("ret_lag2", F.lag("daily_return", 2).over(by_symbol))
            .withColumn("ma_gap", F.col("adj_close") / F.col("ma20") - 1)
            .withColumn("vol_ratio", F.col("volume") / F.avg("volume").over(last20))
            .withColumn("next_close", F.lead("adj_close", 1).over(by_symbol))
            .withColumn("label", (F.col("next_close") > F.col("adj_close")).cast("double"))
            .dropna(subset=FEATURES + ["label"])
            .select("symbol", "trade_date", *FEATURES, "label"))


def main():
    spark = build_spark("lakehouse-ml")
    test_days = int(os.getenv("TEST_DAYS", "90"))
    try:
        signals = spark.table(SIGNALS_TABLE)

        profile = symbol_profile(signals).persist()
        scored, silhouette = cluster_symbols(profile, int(os.getenv("KMEANS_K", "4")))
        (scored.select("symbol", "sector", "days", "avg_return", "volatility", "avg_log_volume",
                       F.col("prediction").alias("cluster"))
         .writeTo(CLUSTER_TABLE).using("iceberg").tableProperty("format-version", "2").createOrReplace())
        sizes = {int(r["cluster"]): r["n"] for r in
                 spark.table(CLUSTER_TABLE).groupBy("cluster").agg(F.count("*").alias("n")).collect()}
        profile.unpersist()

        data = direction_dataset(signals)
        cutoff = data.agg(F.date_sub(F.max("trade_date"), test_days)).first()[0]
        train, test = data.filter(F.col("trade_date") <= cutoff), data.filter(F.col("trade_date") > cutoff)
        train, test = train.persist(), test.persist()
        n_train, n_test = train.count(), test.count()
        pipeline = Pipeline(stages=[
            VectorAssembler(inputCols=FEATURES, outputCol="raw", handleInvalid="skip"),
            StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True),
            LogisticRegression(featuresCol="features", labelCol="label", maxIter=50)])
        model = pipeline.fit(train)
        pred = model.transform(test)
        auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(pred)
        accuracy = pred.filter(F.col("prediction") == F.col("label")).count() / n_test
        up_share = test.filter(F.col("label") == 1.0).count() / n_test
        majority = max(up_share, 1 - up_share)
        corr_gap = data.stat.corr("ma_gap", "label")
        result = {
            "clusters": {"k": len(sizes), "sizes": sizes, "silhouette": round(silhouette, 4),
                         "symbols": sum(sizes.values()), "table": CLUSTER_TABLE},
            "direction_model": {"train_rows": n_train, "test_rows": n_test, "train_until": str(cutoff),
                                "auc": round(auc, 4), "accuracy": round(accuracy, 4),
                                "majority_baseline_accuracy": round(majority, 4),
                                "corr_ma_gap_label": round(corr_gap, 4)}}
        print("[ml] " + json.dumps(result), flush=True)
        train.unpersist()
        test.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
