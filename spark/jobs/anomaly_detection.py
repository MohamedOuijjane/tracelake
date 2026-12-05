"""Anomaly detection on RED metrics with MLlib KMeans.

Fit a KMeans model and a z-score baseline for each service using historical
minutes. Score recent completed minutes and publish alerts to Kafka.

An alert needs a worse service health, not just an unusual minute: the p95 latency or the
error rate must rise above the service baseline (median of the training minutes) by
z-threshold robust deviations and by a minimum amount (MIN_INCREASE). A traffic peak with
normal latency and errors (the F5 control) moves request_rate and the KMeans distance but
raises no alert.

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

from common.hudi import hive_sync_options, trino_table_options
from common.spark_session import get_spark
from jobs.gold_red_metrics import HUDI_OPTIONS as GOLD_HUDI_OPTIONS

ANOMALIES_PATH = "s3a://gold/anomalies"
HUDI_OPTIONS = {
    **GOLD_HUDI_OPTIONS,
    "hoodie.table.name": "anomalies",
    "hoodie.datasource.write.recordkey.field": "service,minute,detector",
    "hoodie.datasource.write.precombine.field": "score",
}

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
    return scored.join(F.broadcast(centers_df), "cluster", how="inner").withColumn(
        "distance",
        F.sqrt(
            F.aggregate(
                F.zip_with("fvec", "center", lambda a, b: (a - b) * (a - b)),
                F.lit(0.0),
                lambda acc, x: acc + x,
            )
        ),
    )


# Health features and the smallest increase over the baseline mean that can raise an alert,
# so a near constant baseline (for example no errors at all) does not alert on noise.
MIN_INCREASE = {"p95_ms": 100.0, "error_rate": 0.05}


# Scales the median absolute deviation to a standard deviation for normal data.
MAD_SCALE = 1.4826


def z_score(train: DataFrame, recent: DataFrame) -> DataFrame:
    """Score each point by its largest upward robust z-score on the health features.

    The baseline is the median and the median absolute deviation of the training minutes,
    not the mean and standard deviation: the history holds earlier incidents (for example
    past chaos runs), and a few minutes at 2 seconds would raise the mean and the deviation
    enough to hide the next incident. Only increases count, and only when they reach
    MIN_INCREASE: lower latency or fewer errors are not anomalies, and traffic volume alone
    is not a health problem.
    """
    centers = train.groupBy("service").agg(
        F.count("*").alias("sample_count"),
        *[F.percentile_approx(name, 0.5).alias(f"median_{name}") for name in MIN_INCREASE],
    )
    spreads = (
        train.join(centers, "service", how="inner")
        .groupBy("service")
        .agg(
            *[
                F.percentile_approx(F.abs(F.col(name) - F.col(f"median_{name}")), 0.5).alias(
                    f"mad_{name}"
                )
                for name in MIN_INCREASE
            ]
        )
    )
    stats = centers.join(spreads, "service", how="inner").where(F.col("sample_count") >= 2)
    distances = []
    for name, minimum in MIN_INCREASE.items():
        increase = F.col(name) - F.col(f"median_{name}")
        z = increase / F.greatest(F.col(f"mad_{name}") * MAD_SCALE, F.lit(1e-9))
        distances.append(F.when(increase >= minimum, z).otherwise(F.lit(0.0)))
    return recent.join(stats, "service", how="inner").withColumn("distance", F.greatest(*distances))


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
    p.add_argument("--output", default=ANOMALIES_PATH)
    p.add_argument("--hive-metastore-uri", help="Register the Gold table in Hive over Thrift")
    args = p.parse_args()
    if args.k < 2 or args.train_days < 1:
        p.error("--k must be at least 2 and --train-days must be positive")
    return args


def score_end(red: DataFrame, now: datetime) -> datetime:
    """End (exclusive) of the scoring window: the latest Gold minute, which may still be filling.

    Silver and Gold run behind real time, so a window ending at the wall clock would score
    minutes that have no data yet. Capped at the current minute.
    """
    latest = red.agg(F.max("minute")).first()[0]
    current = now.astimezone(timezone.utc).replace(second=0, microsecond=0, tzinfo=None)
    return min(latest, current) if latest else current


def detect(
    red: DataFrame,
    model_path: str,
    train_days: int,
    k: int,
    threshold: float,
    z_threshold: float,
    now: datetime | None = None,
) -> DataFrame:
    """Train on the history before the scoring window and return the alert rows."""
    now = now or datetime.now(timezone.utc)
    red = red.dropna(subset=["service", *FEATURES])
    end = score_end(red, now)
    score_start = end - timedelta(minutes=SCORE_WINDOW_MINUTES)
    train_start = end - timedelta(days=train_days)
    minute = F.col("minute")
    train = red.where((minute >= train_start) & (minute < score_start)).cache()
    recent = red.where((minute >= score_start) & (minute < end)).cache()

    health = z_score(train, recent)
    anomalies = alert_rows(health, z_threshold, "zscore")
    # KMeans alerts only on minutes whose health is also worse (see the module docstring).
    degraded = health.where(F.col("distance") > z_threshold).select("service", "minute")
    for row in recent.select("service").distinct().collect():
        service = row.service
        history = train.where(F.col("service") == service)
        if history.select(*FEATURES).distinct().limit(k).count() < k:
            continue
        model = build_pipeline(k).fit(history)
        model.write().overwrite().save(f"{model_path.rstrip('/')}/{service}")
        scored = score(model, recent.where(F.col("service") == service)).join(
            degraded, ["service", "minute"], "left_semi"
        )
        anomalies = anomalies.unionByName(alert_rows(scored, threshold, "kmeans"))
    return anomalies.withColumn("detected_at", F.lit(now.astimezone(timezone.utc).isoformat()))


def publish(alerts: DataFrame, bootstrap: str, topic: str) -> int:
    """Write alerts to Kafka, keyed by service. Returns how many were written."""
    rows = alerts.select(
        F.col("service").alias("key"),
        F.to_json(
            F.struct("service", "minute", "distance", *FEATURES, "detector", "detected_at")
        ).alias("value"),
    ).cache()
    rows.write.format("kafka").option("kafka.bootstrap.servers", bootstrap).option(
        "topic", topic
    ).save()
    count = rows.count()
    rows.unpersist()
    return count


def write_gold_and_publish(
    alerts: DataFrame,
    bootstrap: str,
    topic: str,
    output: str,
    hive_metastore_uri: str | None,
) -> int:
    """Upsert alerts into Gold before publishing the existing Kafka payload."""
    alerts = alerts.persist()
    try:
        table_options = trino_table_options(alerts.sparkSession, output, hive_metastore_uri)
        sync_options = hive_sync_options(hive_metastore_uri, "gold", "anomalies")
        gold_rows(alerts).write.format("hudi").options(
            **HUDI_OPTIONS, **table_options, **sync_options
        ).mode("append").save(output)
        return publish(alerts, bootstrap, topic)
    finally:
        alerts.unpersist()


def gold_rows(alerts: DataFrame) -> DataFrame:
    return alerts.select(
        "service",
        "minute",
        "detector",
        F.col("distance").alias("score"),
        F.date_format("minute", "yyyy-MM-dd").alias("date"),
    )


def main() -> None:
    args = parse_args()
    spark = get_spark("anomaly_detection")
    red = spark.read.format("hudi").load(args.red)
    alerts = detect(red, args.model_path, args.train_days, args.k, args.threshold, args.z_threshold)
    count = write_gold_and_publish(
        alerts, args.bootstrap, args.alerts_topic, args.output, args.hive_metastore_uri
    )
    print(f"alerts published: {count}")
    # TODO: tune threshold per cluster (for example p99.5 of training distances).


if __name__ == "__main__":
    main()
