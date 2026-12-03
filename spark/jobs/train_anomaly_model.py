"""Save dated KMeans models from a fixed window of Gold RED metrics."""

from __future__ import annotations

import argparse
import re
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.spark_session import get_spark
from jobs.anomaly_detection import FEATURES, build_pipeline


def train_models(
    red: DataFrame, output: str, training_end: datetime, train_days: int, k: int
) -> int:
    end = training_end.astimezone(timezone.utc).replace(tzinfo=None)
    start = end - timedelta(days=train_days)
    version = f"{output.rstrip('/')}/{end.strftime('%Y-%m-%dT%H%M%S%fZ')}"
    history = (
        red.dropna(subset=["service", *FEATURES])
        .where((F.col("minute") >= start) & (F.col("minute") < end))
        .cache()
    )
    trained = 0
    try:
        for row in history.select("service").distinct().collect():
            service = row.service
            if not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", service):
                raise ValueError(f"Service name is not a valid model path component: {service!r}")
            samples = history.where(F.col("service") == service)
            if samples.select(*FEATURES).distinct().limit(k).count() < k:
                print(f"Skipping {service}: fewer than {k} distinct training rows.")
                continue
            model = build_pipeline(k).fit(samples)
            path = f"{version}/{service}"
            model.write().overwrite().save(path)
            print(f"Saved {service} model to {path}")
            trained += 1
    finally:
        history.unpersist()
    if not trained:
        raise RuntimeError(
            f"No service has {k} distinct training rows between {start} and {end} UTC"
        )
    return trained


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--red", default="s3a://gold/red_metrics")
    parser.add_argument("--output", default="s3a://gold/models/red_kmeans_versions")
    parser.add_argument("--training-end", required=True, help="ISO timestamp with a UTC offset")
    parser.add_argument("--train-days", type=int, default=7)
    parser.add_argument("--k", type=int, default=4)
    args = parser.parse_args()
    training_end = datetime.fromisoformat(args.training_end.replace("Z", "+00:00"))
    if training_end.tzinfo is None or args.train_days < 1 or args.k < 2:
        parser.error("training-end needs a UTC offset, train-days must be positive, and k >= 2")

    spark = get_spark("train_anomaly_model")
    try:
        red = spark.read.format("hudi").load(args.red)
        count = train_models(red, args.output, training_end, args.train_days, args.k)
        print(f"Saved {count} dated model(s).")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
