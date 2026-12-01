"""Rank anomalous downstream services using recent Silver call edges."""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.spark_session import get_spark


def edge_changes(calls: DataFrame, start: datetime, split: datetime, end: datetime) -> DataFrame:
    """Compare recent and baseline call metrics for each directed edge."""
    ts = F.col("start_ts")
    metrics = (
        calls.where((ts >= start) & (ts < end))
        .withColumn("recent", ts >= split)
        .groupBy("caller", "callee", "recent")
        .agg(
            F.count("*").alias("calls"),
            F.percentile_approx("duration_ms", 0.95).alias("latency"),
            F.percentile_approx("overhead_ms", 0.95).alias("overhead"),
            F.avg(F.col("is_error").cast("double")).alias("error_rate"),
        )
    )
    recent = metrics.where("recent").alias("r")
    baseline = metrics.where("NOT recent").alias("b")
    return recent.join(baseline, ["caller", "callee"], "left").select(
        "caller",
        "callee",
        F.col("r.calls").alias("recent_calls"),
        F.col("b.calls").alias("baseline_calls"),
        (F.col("r.latency") - F.col("b.latency")).alias("latency_increase_ms"),
        (F.col("r.overhead") - F.col("b.overhead")).alias("overhead_increase_ms"),
        (F.col("r.error_rate") - F.col("b.error_rate")).alias("error_rate_increase"),
    )


def downstream(service: str, graph: dict[str, set[str]]) -> set[str]:
    """Find reachable callees without revisiting services in cycles."""
    seen = {service}
    pending = [service]
    while pending:
        caller = pending.pop()
        new = graph.get(caller, set()) - seen
        seen.update(new)
        pending.extend(new)
    return seen - {service}


def rank_candidates(
    changes: DataFrame, min_calls: int, latency_ms: float, error_rate: float
) -> list[dict]:
    """Prefer candidates with no other anomalous service farther downstream."""
    graph = defaultdict(set)
    evidence = {}
    for row in changes.collect():
        graph[row.caller].add(row.callee)
        if row.recent_calls < min_calls or (row.baseline_calls or 0) < min_calls:
            continue
        strength = max(
            (row.latency_increase_ms or 0) / latency_ms,
            (row.overhead_increase_ms or 0) / latency_ms,
            (row.error_rate_increase or 0) / error_rate,
        )
        previous = evidence.get(row.callee)
        if strength >= 1 and (
            previous is None or (strength, row.caller) > (previous["strength"], previous["caller"])
        ):
            evidence[row.callee] = {**row.asDict(), "strength": strength}

    reachable = {service: downstream(service, graph) for service in evidence}
    # Mutually reachable services form a cycle. Neither outranks the other by depth.
    return sorted(
        evidence.values(),
        key=lambda item: (
            sum(
                item["callee"] not in reachable[other]
                for other in reachable[item["callee"]] & evidence.keys()
            ),
            -item["strength"],
            item["callee"],
        ),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--calls", default="s3a://silver/service_calls")
    parser.add_argument("--end", help="Timezone-aware ISO timestamp for replay; defaults to now")
    parser.add_argument("--recent-minutes", type=int, default=1)
    parser.add_argument("--baseline-minutes", type=int, default=15)
    parser.add_argument("--min-calls", type=int, default=3)
    parser.add_argument("--latency-increase-ms", type=float, default=500.0)
    parser.add_argument("--error-rate-increase", type=float, default=0.2)
    args = parser.parse_args()
    if min(args.recent_minutes, args.baseline_minutes, args.min_calls) < 1:
        parser.error("window lengths and --min-calls must be positive")
    if not (args.latency_increase_ms > 0 and 0 < args.error_rate_increase <= 1):
        parser.error("latency threshold must be positive and error threshold must be in (0, 1]")
    try:
        end = datetime.fromisoformat(args.end.replace("Z", "+00:00")) if args.end else None
        if end is not None and end.tzinfo is None:
            raise ValueError
    except ValueError:
        parser.error("--end must include a timezone, for example 2026-11-29T12:00:00Z")
    end = end.astimezone(timezone.utc) if end else datetime.now(timezone.utc)
    split = end - timedelta(minutes=args.recent_minutes)
    start = split - timedelta(minutes=args.baseline_minutes)

    spark = get_spark("root_cause")
    try:
        calls = spark.read.format("hudi").load(args.calls)
        changes = edge_changes(calls, start, split, end)
        candidates = rank_candidates(
            changes, args.min_calls, args.latency_increase_ms, args.error_rate_increase
        )
        result = {
            "detected_at": datetime.now(timezone.utc).isoformat(),
            "window_start": split.isoformat(),
            "window_end": end.isoformat(),
            "root_cause": candidates[0]["callee"] if candidates else None,
            "candidates": candidates,
        }
        print(json.dumps(result))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
