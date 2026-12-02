from datetime import datetime, timedelta, timezone

from jobs.anomaly_detection import FEATURES, alert_rows, z_score
from jobs.root_cause import edge_changes, rank_candidates

END = datetime(2026, 11, 9, 12, 0, tzinfo=timezone.utc)
SPLIT = END - timedelta(minutes=1)
START = SPLIT - timedelta(minutes=15)


def _calls(spark, edges):
    """5 baseline and 5 recent calls per (caller, callee, baseline_ms, recent_ms, recent_error)."""
    rows = []
    for caller, callee, baseline_ms, recent_ms, recent_error in edges:
        for i in range(5):
            ts = (START + timedelta(minutes=1 + i)).replace(tzinfo=None)
            rows.append((caller, callee, ts, float(baseline_ms), 0.0, False))
            ts = (SPLIT + timedelta(seconds=5 + i)).replace(tzinfo=None)
            rows.append((caller, callee, ts, float(recent_ms), 0.0, recent_error))
    return spark.createDataFrame(
        rows, ["caller", "callee", "start_ts", "duration_ms", "overhead_ms", "is_error"]
    )


def test_root_cause_names_the_deepest_slow_service(spark):
    # gateway -> orders -> payments, payments slow: every caller up the chain gets slower.
    calls = _calls(
        spark,
        [
            ("gateway", "orders", 200, 2200, False),
            ("orders", "payments", 90, 2090, False),
            ("orders", "restaurants", 10, 10, False),
        ],
    )
    ranked = rank_candidates(edge_changes(calls, START, SPLIT, END), 3, 500.0, 0.2)
    assert [c["callee"] for c in ranked] == ["payments", "orders"]


def test_root_cause_names_the_failing_service(spark):
    calls = _calls(
        spark,
        [
            ("gateway", "orders", 200, 200, True),
            ("orders", "restaurants", 10, 10, True),
            ("orders", "payments", 90, 90, False),
        ],
    )
    ranked = rank_candidates(edge_changes(calls, START, SPLIT, END), 3, 500.0, 0.2)
    assert ranked[0]["callee"] == "restaurants"


def test_root_cause_is_empty_without_change(spark):
    calls = _calls(spark, [("gateway", "orders", 200, 210, False)])
    assert rank_candidates(edge_changes(calls, START, SPLIT, END), 3, 500.0, 0.2) == []


def test_z_score_flags_only_the_outlier_minute(spark):
    base = datetime(2026, 11, 9, 10, 0)
    train = [
        ("payments", base + timedelta(minutes=i), 1.0 + 0.1 * (i % 3), 0.0, 40.0, 90.0, 120.0)
        for i in range(30)
    ]
    recent = [
        ("payments", base + timedelta(minutes=40), 1.1, 0.0, 40.0, 90.0, 120.0),
        ("payments", base + timedelta(minutes=41), 1.1, 0.0, 40.0, 2100.0, 2200.0),
    ]
    columns = ["service", "minute", *FEATURES]
    scores = z_score(spark.createDataFrame(train, columns), spark.createDataFrame(recent, columns))
    alerts = alert_rows(scores, 3.0, "zscore").collect()
    assert [a.minute for a in alerts] == [base + timedelta(minutes=41)]
