import json
from datetime import datetime
from pathlib import Path

from jobs.bronze_ingest import to_bronze, to_dlq

SAMPLE = Path(__file__).resolve().parents[2] / "kafka" / "samples" / "otel-traces-sample.jsonl"
TS = datetime(2026, 11, 9, 10, 15, 30)


def _kafka_rows(spark, values):
    """Rows shaped like the Kafka source: binary key and value plus source position."""
    rows = [
        (None, None if v is None else bytearray(v.encode()), "otel.traces", 2, 100 + i, TS)
        for i, v in enumerate(values)
    ]
    schema = (
        "key binary, value binary, topic string, partition int, offset long, timestamp timestamp"
    )
    return spark.createDataFrame(rows, schema)


def test_bad_messages_go_to_the_dlq_and_not_to_bronze(spark):
    good = SAMPLE.read_text().splitlines()[0]
    values = [
        good,
        'not json: {"resourceSpans": [',  # what make bad-message sends
        '{"resourceMetrics": []}',
        "",
        None,
    ]
    raw = _kafka_rows(spark, values)

    bronze = to_bronze(raw).collect()
    assert [r.kafka_offset for r in bronze] == [100]
    assert bronze[0].payload == good
    assert (bronze[0].date, bronze[0].hour) == ("2026-11-09", "10")

    dlq = sorted(
        (json.loads(r.value) for r in to_dlq(raw).collect()), key=lambda d: d["source_offset"]
    )
    assert [(d["source_offset"], d["error"]) for d in dlq] == [
        (101, "not valid JSON"),
        (102, "no resourceSpans array"),
        (103, "empty message"),
        (104, "empty message"),
    ]
    first = dlq[0]
    assert first["value"] == values[1]
    assert first["source_topic"] == "otel.traces"
    assert first["source_partition"] == 2
    assert set(first) == {
        "value",
        "error",
        "source_topic",
        "source_partition",
        "source_offset",
        "timestamp",
    }
    assert datetime.fromisoformat(first["timestamp"].replace("Z", "+00:00")).tzinfo is not None


def test_every_sample_message_is_kept_in_bronze(spark):
    lines = SAMPLE.read_text().splitlines()
    raw = _kafka_rows(spark, lines)
    assert to_bronze(raw).count() == len(lines)
    assert to_dlq(raw).count() == 0
