"""Incremental windows (--since-minutes) and detection windows aligned to the data."""

from datetime import date, datetime, timezone

from jobs.anomaly_detection import score_end
from jobs.gold_red_metrics import spans_since
from jobs.root_cause import data_end
from jobs.silver_service_calls import service_calls
from jobs.silver_spans import bronze_since

SINCE = datetime(2026, 11, 9, 10, 30, 20, tzinfo=timezone.utc)
NOW = datetime(2026, 11, 9, 10, 40, 5, tzinfo=timezone.utc)


def test_bronze_since_keeps_recent_messages_and_prunes_old_partitions(spark):
    rows = [
        (date(2026, 11, 8), 23, datetime(2026, 11, 8, 23, 59), "old day"),
        (date(2026, 11, 9), 9, datetime(2026, 11, 9, 9, 59), "old hour"),
        (date(2026, 11, 9), 10, datetime(2026, 11, 9, 10, 30), "before since"),
        (date(2026, 11, 9), 10, datetime(2026, 11, 9, 10, 31), "kept"),
        (date(2026, 11, 9), 11, datetime(2026, 11, 9, 11, 0), "kept next hour"),
    ]
    bronze = spark.createDataFrame(rows, ["date", "hour", "kafka_ts", "payload"])
    kept = {r.payload for r in bronze_since(bronze, SINCE).collect()}
    assert kept == {"kept", "kept next hour"}


def test_gold_since_starts_on_a_whole_minute(spark):
    spans = spark.createDataFrame(
        [
            ("2026-11-09", datetime(2026, 11, 9, 10, 29, 59), "a"),
            ("2026-11-09", datetime(2026, 11, 9, 10, 30, 1), "b"),
        ],
        ["date", "start_ts", "span_id"],
    )
    # since is 10:30:20, so the whole 10:30 minute is rebuilt, not only its last 40 seconds.
    assert [r.span_id for r in spans_since(spans, SINCE).collect()] == ["b"]


def test_service_calls_since_keeps_the_client_of_a_recent_server(spark):
    def span(span_id, parent, service, kind, start):
        return ("t1", span_id, parent, service, kind, "op", start, start, 5.0, "OK", "2026-11-09")

    spans = spark.createDataFrame(
        [
            # client starts before since, its server after: the call is kept
            span("c1", None, "orders", "CLIENT", datetime(2026, 11, 9, 10, 30, 19)),
            span("s1", "c1", "payments", "SERVER", datetime(2026, 11, 9, 10, 30, 21)),
            # older call: dropped
            span("c2", None, "orders", "CLIENT", datetime(2026, 11, 9, 10, 20)),
            span("s2", "c2", "payments", "SERVER", datetime(2026, 11, 9, 10, 20)),
        ],
        "trace_id string, span_id string, parent_span_id string, service string, kind string, "
        "operation string, start_ts timestamp, end_ts timestamp, duration_ms double, "
        "status_code string, date string",
    )
    calls = service_calls(spans, since=SINCE).collect()
    assert [(c.span_id, c.caller, c.callee) for c in calls] == [("s1", "orders", "payments")]


def test_root_cause_window_ends_at_the_latest_complete_minute(spark):
    calls = spark.createDataFrame(
        [(datetime(2026, 11, 9, 10, 35, 10),), (datetime(2026, 11, 9, 10, 36, 40),)], ["start_ts"]
    )
    assert data_end(calls, NOW) == datetime(2026, 11, 9, 10, 36, tzinfo=timezone.utc)
    empty = spark.createDataFrame([], "start_ts timestamp")
    assert data_end(empty, NOW) == datetime(2026, 11, 9, 10, 40, tzinfo=timezone.utc)


def test_anomaly_window_ends_at_the_latest_gold_minute(spark):
    red = spark.createDataFrame(
        [(datetime(2026, 11, 9, 10, 35),), (datetime(2026, 11, 9, 10, 36),)], ["minute"]
    )
    assert score_end(red, NOW) == datetime(2026, 11, 9, 10, 36)
