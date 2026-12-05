"""Time-series analysis on daily returns: autocorrelation and a volatility forecast.

1. Pooled autocorrelation of returns and of absolute returns at lags 1 to 5.
   Returns should be close to uncorrelated; absolute returns (a volatility
   proxy) are expected to be correlated (volatility clustering).
2. Forecast of the realised volatility over the next 5 trading days (standard
   deviation of the next 5 returns) from past volatility over 5, 20 and 60 days
   and the absolute return of the day. Linear regression (MLlib), split by date
   (the last TEST_DAYS calendar days are the test set). Compared with two naive
   forecasts: the last 5-day and the last 20-day volatility.

Reads stock.spark_price_signals.
"""
import json
import os

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import Window, functions as F

from lakehouse import build_spark

SIGNALS_TABLE = "iceberg.stock.spark_price_signals"
FEATURES = ["vol5", "vol20", "vol60", "abs_ret"]


def autocorrelations(signals, max_lag=5):
    by_symbol = Window.partitionBy("symbol").orderBy("trade_date")
    base = (signals.filter(F.col("daily_return").isNotNull())
            .select("symbol", "trade_date", F.col("daily_return").alias("r"),
                    F.abs("daily_return").alias("a")))
    for k in range(1, max_lag + 1):
        base = (base.withColumn(f"r_l{k}", F.lag("r", k).over(by_symbol))
                .withColumn(f"a_l{k}", F.lag("a", k).over(by_symbol)))
    exprs = ([F.corr("r", f"r_l{k}").alias(f"ret_lag{k}") for k in range(1, max_lag + 1)]
             + [F.corr("a", f"a_l{k}").alias(f"abs_lag{k}") for k in range(1, max_lag + 1)])
    row = base.agg(*exprs).first()
    return ({k: round(row[f"ret_lag{k}"], 4) for k in range(1, max_lag + 1)},
            {k: round(row[f"abs_lag{k}"], 4) for k in range(1, max_lag + 1)})


def volatility_dataset(signals):
    w = Window.partitionBy("symbol").orderBy("trade_date")
    past5, past20, past60 = w.rowsBetween(-4, 0), w.rowsBetween(-19, 0), w.rowsBetween(-59, 0)
    nxt5 = w.rowsBetween(1, 5)
    df = (signals.filter(F.col("daily_return").isNotNull())
          .select("symbol", "trade_date", F.col("daily_return").alias("r"))
          .withColumn("vol5", F.stddev("r").over(past5))
          .withColumn("vol20", F.stddev("r").over(past20))
          .withColumn("vol60", F.stddev("r").over(past60))
          .withColumn("abs_ret", F.abs("r"))
          .withColumn("n5", F.count("r").over(nxt5))
          .withColumn("target", F.stddev("r").over(nxt5))
          .withColumn("n_past", F.count("r").over(past60)))
    return (df.filter((F.col("n5") == 5) & (F.col("n_past") == 60))
            .dropna(subset=FEATURES + ["target"])
            .select("symbol", "trade_date", *FEATURES, "target"))


def main():
    spark = build_spark("lakehouse-timeseries")
    test_days = int(os.getenv("TEST_DAYS", "90"))
    try:
        signals = spark.table(SIGNALS_TABLE)
        ret_acf, abs_acf = autocorrelations(signals)

        data = volatility_dataset(signals).persist()
        cutoff = data.agg(F.date_sub(F.max("trade_date"), test_days)).first()[0]
        train, test = data.filter(F.col("trade_date") <= cutoff), data.filter(F.col("trade_date") > cutoff)
        model = Pipeline(stages=[
            VectorAssembler(inputCols=FEATURES, outputCol="raw"),
            StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True),
            LinearRegression(featuresCol="features", labelCol="target", maxIter=50)]).fit(train)
        pred = model.transform(test).persist()
        rmse, mae = (RegressionEvaluator(labelCol="target", predictionCol="prediction", metricName=m).evaluate(pred)
                     for m in ("rmse", "mae"))

        def naive(col):
            scored = test.withColumn("prediction", F.col(col))
            return tuple(RegressionEvaluator(labelCol="target", predictionCol="prediction", metricName=m).evaluate(scored)
                         for m in ("rmse", "mae"))
        n5, n20 = naive("vol5"), naive("vol20")
        result = {
            "acf_returns": ret_acf, "acf_abs_returns": abs_acf,
            "forecast": {"horizon_days": 5, "train_until": str(cutoff), "train_rows": train.count(),
                         "test_rows": test.count(),
                         "regression": {"rmse": round(rmse, 5), "mae": round(mae, 5)},
                         "naive_vol5": {"rmse": round(n5[0], 5), "mae": round(n5[1], 5)},
                         "naive_vol20": {"rmse": round(n20[0], 5), "mae": round(n20[1], 5)}}}
        print("[ts] " + json.dumps(result), flush=True)
        data.unpersist()
        pred.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
