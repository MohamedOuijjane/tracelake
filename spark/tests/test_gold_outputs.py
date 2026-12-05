from datetime import datetime

from jobs.anomaly_detection import gold_rows
from jobs.gold_dependency_graph import aggregate


def test_anomaly_gold_rows_preserve_both_detectors(spark):
    minute = datetime(2026, 12, 5, 12)
    alerts = spark.createDataFrame(
        [("payments", minute, "kmeans", 5.0), ("payments", minute, "zscore", 7.0)],
        ["service", "minute", "detector", "distance"],
    )
    rows = gold_rows(alerts).collect()
    assert {(row.service, row.detector, row.score, row.date) for row in rows} == {
        ("payments", "kmeans", 5.0, "2026-12-05"),
        ("payments", "zscore", 7.0, "2026-12-05"),
    }


def test_dependency_graph_preserves_day_and_direction(spark):
    calls = spark.createDataFrame(
        [
            ("2026-12-05", "orders", "payments", False, 20.0),
            ("2026-12-05", "orders", "payments", True, 100.0),
            ("2026-12-05", "payments", "orders", False, 15.0),
            ("2026-12-04", "orders", "payments", False, 12.0),
        ],
        ["date", "caller", "callee", "is_error", "duration_ms"],
    )
    rows = {(r.date, r.caller, r.callee): r for r in aggregate(calls).collect()}
    assert len(rows) == 3
    payment = rows["2026-12-05", "orders", "payments"]
    assert (payment.call_count, payment.error_rate, payment.p95_ms) == (2, 0.5, 100.0)
