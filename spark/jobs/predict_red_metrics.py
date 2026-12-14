"""Predict the next minute of Gold RED metrics with lagged linear regression.

One model is trained per service and metric. The model uses the previous ``--lags``
minutes of that metric as features, predicts the minute immediately after the latest
Gold row, and saves the model and forecast to Gold.

Run: bash /opt/tracelake/spark/submit.sh predict_red_metrics
"""

from __future__ import annotations

import argparse
import re
from functools import reduce

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.hudi import hive_sync_options, trino_table_options
from common.spark_session import get_spark
from jobs.gold_red_metrics import HUDI_OPTIONS as GOLD_HUDI_OPTIONS

OUTPUT_PATH = "s3a://gold/red_predictions"
FEATURES = ["request_rate", "error_rate", "p50_ms", "p95_ms", "p99_ms"]
DEFAULT_LAGS = 5
DEFAULT_MIN_SAMPLES = 20
DEFAULT_TEST_MINUTES = 5

METRICS_SCHEMA = T.StructType(
    [
        T.StructField("service", T.StringType(), False),
        T.StructField("metric", T.StringType(), False),
        T.StructField("test_samples", T.LongType(), False),
        T.StructField("mae", T.DoubleType(), True),
        T.StructField("rmse", T.DoubleType(), True),
        T.StructField("r2", T.DoubleType(), True),
        T.StructField("mape", T.DoubleType(), True),
    ]
)

HUDI_OPTIONS = {
    **GOLD_HUDI_OPTIONS,
    "hoodie.table.name": "red_predictions",
    "hoodie.datasource.write.recordkey.field": "service,forecast_minute,metric",
    "hoodie.datasource.write.precombine.field": "generated_at",
}


def build_pipeline(lags: int) -> Pipeline:
    """Build the lag assembler and a regularized linear regression model."""
    lag_columns = [f"lag_{index}" for index in range(1, lags + 1)]
    return Pipeline(
        stages=[
            VectorAssembler(inputCols=lag_columns, outputCol="features"),
            LinearRegression(
                featuresCol="features",
                labelCol="label",
                predictionCol="prediction",
                regParam=0.1,
            ),
        ]
    )


def training_frame(red: DataFrame, metric: str, lags: int) -> DataFrame:
    """Create supervised rows where each label follows its lag features."""
    window = Window.partitionBy("service").orderBy("minute")
    frame = red.select("service", "minute", F.col(metric).alias("label"))
    for index in range(1, lags + 1):
        frame = frame.withColumn(f"lag_{index}", F.lag("label", index).over(window))
    return frame.dropna(subset=["label", *[f"lag_{index}" for index in range(1, lags + 1)]])


def latest_features(red: DataFrame, metric: str, lags: int) -> DataFrame:
    """Build features for the minute immediately after the latest observed minute."""
    window = Window.partitionBy("service").orderBy("minute")
    frame = red.select("service", "minute", F.col(metric).alias("current"))
    for index in range(1, lags):
        frame = frame.withColumn(f"previous_{index}", F.lag("current", index).over(window))
    latest = frame.orderBy(F.col("minute").desc()).limit(1)
    feature_columns = [F.col("current").alias("lag_1")]
    feature_columns.extend(
        F.col(f"previous_{index}").alias(f"lag_{index + 1}") for index in range(1, lags)
    )
    return latest.select("service", "minute", *feature_columns).dropna()


def predict_next(
    model: PipelineModel, features: DataFrame, metric: str, sample_count: int
) -> DataFrame:
    """Apply a fitted model and return a stable Gold prediction schema."""
    predicted = F.greatest(F.col("prediction"), F.lit(0.0))
    if metric == "error_rate":
        predicted = F.least(predicted, F.lit(1.0))
    return model.transform(features).select(
        "service",
        (F.col("minute") + F.expr("INTERVAL 1 MINUTE")).alias("forecast_minute"),
        F.lit(metric).alias("metric"),
        predicted.alias("predicted_value"),
        F.lit(sample_count).cast("long").alias("training_samples"),
        F.current_timestamp().alias("generated_at"),
        F.date_format(F.col("minute") + F.expr("INTERVAL 1 MINUTE"), "yyyy-MM-dd").alias("date"),
    )


def _valid_component(value: str) -> bool:
    return re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", value) is not None


def backtest(
    red: DataFrame,
    targets: list[str],
    lags: int = DEFAULT_LAGS,
    min_samples: int = DEFAULT_MIN_SAMPLES,
    test_minutes: int = DEFAULT_TEST_MINUTES,
) -> DataFrame:
    """Evaluate one-step forecasts on the latest chronological holdout per service."""
    clean = red.dropna(subset=["service", "minute", *targets]).cache()
    results = []
    try:
        for service_row in clean.select("service").distinct().collect():
            service = service_row.service
            service_rows = clean.where(F.col("service") == service)
            for metric in targets:
                frame = training_frame(service_rows, metric, lags)
                test = frame.orderBy(F.col("minute").desc()).limit(test_minutes).cache()
                try:
                    test_start = test.agg(F.min("minute")).first()[0]
                    if test_start is None:
                        continue
                    train = frame.where(F.col("minute") < F.lit(test_start))
                    if train.count() < min_samples or test.count() == 0:
                        continue
                    model = build_pipeline(lags).fit(train)
                    scored = model.transform(test)
                    error = F.col("prediction") - F.col("label")
                    mae = scored.select(F.abs(error).alias("error")).agg(F.avg("error")).first()[0]
                    rmse = (
                        scored.select((error * error).alias("error"))
                        .agg(F.sqrt(F.avg("error")))
                        .first()[0]
                    )
                    r2 = (
                        scored.select("label", "prediction")
                        .agg(
                            F.avg("label").alias("mean_label"),
                            F.sum(error * error).alias("sum_squared_error"),
                        )
                        .first()
                    )
                    total_variance = (
                        scored.select(
                            (F.col("label") - F.lit(r2["mean_label"])).alias("squared_deviation")
                        )
                        .select(F.pow("squared_deviation", 2).alias("squared_deviation"))
                        .agg(F.sum("squared_deviation"))
                        .first()[0]
                    )
                    r2_value = (
                        1.0 - r2["sum_squared_error"] / total_variance
                        if total_variance and total_variance > 0
                        else None
                    )
                    nonzero = scored.where(F.abs(F.col("label")) > 1e-9)
                    mape = (
                        nonzero.select(
                            (F.abs(error) / F.abs(F.col("label"))).alias("relative_error")
                        )
                        .agg(F.avg("relative_error"))
                        .first()[0]
                    )
                    results.append((service, metric, test.count(), mae, rmse, r2_value, mape))
                finally:
                    test.unpersist()
    finally:
        clean.unpersist()
    return red.sparkSession.createDataFrame(results, METRICS_SCHEMA)


def forecast(
    red: DataFrame,
    model_path: str,
    targets: list[str],
    lags: int = DEFAULT_LAGS,
    min_samples: int = DEFAULT_MIN_SAMPLES,
) -> DataFrame:
    """Train per-service models and return one next-minute forecast per target."""
    clean = red.dropna(subset=["service", "minute", *targets]).cache()
    predictions: list[DataFrame] = []
    try:
        for service_row in clean.select("service").distinct().collect():
            service = service_row.service
            if not _valid_component(service):
                raise ValueError(f"Service name is not a valid model path component: {service!r}")
            service_rows = clean.where(F.col("service") == service)
            for metric in targets:
                frame = training_frame(service_rows, metric, lags).cache()
                try:
                    sample_count = frame.count()
                    if sample_count < min_samples:
                        continue
                    model = build_pipeline(lags).fit(frame)
                    model.write().overwrite().save(f"{model_path.rstrip('/')}/{service}/{metric}")
                    features = latest_features(service_rows, metric, lags)
                    predictions.append(predict_next(model, features, metric, sample_count))
                finally:
                    frame.unpersist()
    finally:
        clean.unpersist()
    if not predictions:
        raise RuntimeError("No service has enough history to produce a forecast")
    return reduce(DataFrame.unionByName, predictions)


def run(
    red: DataFrame,
    output: str = OUTPUT_PATH,
    model_path: str = "s3a://gold/models/red_predictions",
    targets: list[str] | None = None,
    lags: int = DEFAULT_LAGS,
    min_samples: int = DEFAULT_MIN_SAMPLES,
    hive_metastore_uri: str | None = None,
) -> int:
    """Train models, write predictions, and return the number of forecast rows."""
    targets = targets or FEATURES
    if any(target not in FEATURES for target in targets):
        raise ValueError(f"targets must be selected from {', '.join(FEATURES)}")
    predictions = forecast(red, model_path, targets, lags, min_samples)
    table_options = trino_table_options(red.sparkSession, output, hive_metastore_uri)
    sync_options = hive_sync_options(hive_metastore_uri, "gold", "red_predictions")
    predictions.write.format("hudi").options(**HUDI_OPTIONS, **table_options, **sync_options).mode(
        "append"
    ).save(output)
    return predictions.count()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--red", default="s3a://gold/red_metrics")
    parser.add_argument("--output", default=OUTPUT_PATH)
    parser.add_argument("--model-path", default="s3a://gold/models/red_predictions")
    parser.add_argument("--targets", default=",".join(FEATURES))
    parser.add_argument("--lags", type=int, default=DEFAULT_LAGS)
    parser.add_argument("--min-samples", type=int, default=DEFAULT_MIN_SAMPLES)
    parser.add_argument(
        "--test-minutes",
        type=int,
        default=DEFAULT_TEST_MINUTES,
        help="chronological holdout size used for MAE, RMSE, R2 and MAPE",
    )
    parser.add_argument("--hive-metastore-uri", help="Register the Gold table in Hive over Thrift")
    args = parser.parse_args()
    args.targets = [target.strip() for target in args.targets.split(",") if target.strip()]
    if not args.targets or any(target not in FEATURES for target in args.targets):
        parser.error(f"--targets must be selected from {', '.join(FEATURES)}")
    if args.lags < 1 or args.min_samples < args.lags + 2:
        parser.error("--lags must be positive and --min-samples must exceed lags by at least one")
    if args.test_minutes < 1:
        parser.error("--test-minutes must be positive")
    return args


def main() -> None:
    args = parse_args()
    spark = get_spark("predict_red_metrics")
    try:
        count = run(
            spark.read.format("hudi").load(args.red),
            args.output,
            args.model_path,
            args.targets,
            args.lags,
            args.min_samples,
            args.hive_metastore_uri,
        )
        metrics = backtest(
            spark.read.format("hudi").load(args.red),
            args.targets,
            args.lags,
            args.min_samples,
            args.test_minutes,
        )
        print("chronological backtest metrics:")
        metrics.orderBy("service", "metric").show(truncate=False)
        print(f"predictions written: {count}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
