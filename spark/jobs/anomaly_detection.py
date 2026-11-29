"""Anomaly detection on RED metrics with MLlib KMeans.

Fit a KMeans model and a z-score baseline for each service using historical
minutes. Score recent completed minutes and publish alerts to Kafka.

Run: bash /opt/tracelake/spark/submit.sh anomaly_detection --train-days 7
"""

from __future__ import annotations

import argparse
import os
from datetime import datetime, timedelta, timezone

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.spark_session import get_spark

FEATURES = ["request_rate", "error_rate", "p50_ms", "p95_ms", "p99_ms"]
SCORE_WINDOW_MINUTES = 15


def build_pipeline(k: int, seed: int = 42) -> Pipeline:
    return Pipeline(
        stages=[
            VectorAssembler(inputCols=FEATURES, outputCol="raw", handleInvalid="skip"),
            StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True),
            KMeans(k=k, seed=seed, featuresCol="features", predictionCol="cluster"),
        ]
    )


def score(model: PipelineModel, df: DataFrame) -> DataFrame:
    """Add distance to the assigned centroid."""
    centers = model.stages[-1].clusterCenters()
    spark = df.sparkSession
    centers_df = spark.createDataFrame(
        [(i, [float(x) for x in c]) for i, c in enumerate(centers)], ["cluster", "center"]
    )
    scored = model.transform(df).withColumn("fvec", vector_to_array("features"))
    return scored.join(F.broadcast(centers_df), "cluster").withColumn(
        "distance",
        F.sqrt(
            F.aggregate(
                F.zip_with("fvec", "center", lambda a, b: (a - b) * (a - b)),
                F.lit(0.0),
                lambda acc, x: acc + x,
            )
        ),
    )


def z_score(train: DataFrame, recent: DataFrame) -> DataFrame:
    """Score each point by its largest absolute feature z-score."""
    stats = train.groupBy("service").agg(
        F.count("*").alias("sample_count"),
        *[F.avg(name).alias(f"mean_{name}") for name in FEATURES],
        *[F.stddev_samp(name).alias(f"std_{name}") for name in FEATURES],
    )
    distances = [
        F.abs(F.col(name) - F.col(f"mean_{name}"))
        / F.greatest(F.col(f"std_{name}"), F.lit(1e-9))
        for name in FEATURES
    ]
    return recent.join(stats.where(F.col("sample_count") >= 2), "service").withColumn(
        "distance", F.greatest(*distances)
    )


def alert_rows(scores: DataFrame, threshold: float, detector: str) -> DataFrame:
    return scores.where(F.col("distance") > threshold).select(
        "service", "minute", "distance", *FEATURES, F.lit(detector).alias("detector")
    )


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--red", default="s3a://gold/red_metrics")
    p.add_argument("--model-path", default="s3a://gold/models/red_kmeans")
    p.add_argument("--train-days", type=int, default=7)
    p.add_argument("--k", type=int, default=4)
    p.add_argument("--threshold", type=float, default=3.0, help="distance in std units")
    p.add_argument("--z-threshold", type=float, default=3.0)
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    p.add_argument("--alerts-topic", default="alerts")
    args = p.parse_args()
    if args.k < 2 or args.train_days < 1:
        p.error("--k must be at least 2 and --train-days must be positive")
    return args


def main() -> None:
    args = parse_args()
    spark = get_spark("anomaly_detection")
    red = spark.read.format("hudi").load(args.red).dropna(subset=["service", *FEATURES])

    end = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    score_start = end - timedelta(minutes=SCORE_WINDOW_MINUTES)
    train_start = end - timedelta(days=args.train_days)
    minute = F.col("minute")
    train = red.where((minute >= train_start) & (minute < score_start))
    recent = red.where((minute >= score_start) & (minute < end))

    anomalies = alert_rows(z_score(train, recent), args.z_threshold, "zscore")
    for row in recent.select("service").distinct().collect():
        service = row.service
        history = train.where(F.col("service") == service)
        if history.select(*FEATURES).distinct().limit(args.k).count() < args.k:
            continue
        model = build_pipeline(args.k).fit(history)
        model.write().overwrite().save(f"{args.model_path.rstrip('/')}/{service}")
        scored = score(model, recent.where(F.col("service") == service))
        anomalies = anomalies.unionByName(alert_rows(scored, args.threshold, "kmeans"))

    alerts = anomalies.select(
        F.col("service").alias("key"),
        F.to_json(
            F.struct("service", "minute", "distance", *FEATURES, "detector")
        ).alias("value"),
    )
    (
        alerts.write.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("topic", args.alerts_topic)
        .save()
    )
    # TODO: tune threshold per cluster (for example p99.5 of training distances).


if __name__ == "__main__":
    main()
