import json
from datetime import datetime

from jobs.gold_red_metrics import red_metrics
from jobs.silver_spans import deduplicate_spans, flatten_spans, split_valid


def _payload(
    trace_id, span_id, start_ns, end_ns, status=1, parent="", kind=2, service="orders"
):
    return json.dumps(
        {
            "resourceSpans": [
                {
                    "resource": {
                        "attributes": [
                            {"key": "service.name", "value": {"stringValue": service}}
                        ]
                    },
                    "scopeSpans": [
                        {
                            "spans": [
                                {
                                    "traceId": trace_id,
                                    "spanId": span_id,
                                    "parentSpanId": parent,
                                    "name": "POST /orders",
                                    "kind": kind,
                                    "startTimeUnixNano": str(start_ns),
                                    "endTimeUnixNano": str(end_ns),
                                    "attributes": [
                                        {
                                            "key": "http.response.status_code",
                                            "value": {"intValue": "201"},
                                        }
                                    ],
                                    "status": {"code": status},
                                }
                            ]
                        }
                    ],
                }
            ]
        }
    )


def test_flatten_spans_matches_contract(spark):
    start = 1_762_646_400_000_000_000  # 2025-11-09T00:00:00Z
    ingested_at = datetime(2025, 11, 9, 0, 1)
    bronze = spark.createDataFrame(
        [(_payload("a" * 32, "b" * 16, start, start + 25_000_000), ingested_at)],
        ["payload", "ingested_at"],
    )
    row = flatten_spans(bronze).collect()[0]
    assert row.trace_id == "a" * 32
    assert row.parent_span_id is None
    assert row.service == "orders"
    assert row.duration_ms == 25.0
    assert row.status_code == "OK"
    assert row.kind == "SERVER"
    assert row.attributes["http.response.status_code"] == "201"
    assert row.http_status == 201
    assert row.ingest_ts == ingested_at
    assert row.date == "2025-11-09"


def test_split_valid_quarantines_invalid_spans(spark):
    start = 1_762_646_400_000_000_000
    payloads = [
        _payload("valid-trace", "valid-span", start, start + 1_000_000),
        _payload("negative-trace", "negative-span", start, start - 1_000_000),
        _payload("", "empty-trace-span", start, start + 1_000_000),
        _payload("unknown-trace", "unknown-span", start, start + 1_000_000, service="unknown"),
    ]
    bronze = spark.createDataFrame([(payload,) for payload in payloads], ["payload"])

    valid, quarantine = split_valid(flatten_spans(bronze))

    assert [row.span_id for row in valid.collect()] == ["valid-span"]
    assert {row.span_id for row in quarantine.collect()} == {
        "negative-span",
        "empty-trace-span",
        "unknown-span",
    }


def test_deduplicate_spans_removes_duplicate_record_keys(spark):
    start = 1_762_646_400_000_000_000
    payload = _payload("same-trace", "same-span", start, start + 1_000_000)
    bronze = spark.createDataFrame([(payload,), (payload,)], ["payload"])

    assert deduplicate_spans(flatten_spans(bronze)).count() == 1


def test_flatten_spans_maps_span_kind(spark):
    start = 1_762_646_400_000_000_000
    rows = [
        (_payload("a" * 32, f"{i:016x}", start, start + 1_000_000, kind=k),)
        for i, k in enumerate([1, 2, 3, 4, 5, 0])
    ]
    out = flatten_spans(spark.createDataFrame(rows, ["payload"])).orderBy("span_id").collect()
    expected = ["INTERNAL", "SERVER", "CLIENT", "INTERNAL", "INTERNAL", "INTERNAL"]
    assert [r.kind for r in out] == expected


def test_red_metrics_per_minute(spark):
    t = datetime(2026, 11, 9, 10, 0, 5)
    rows = [("orders", "SERVER", t, float(d), "ERROR" if d == 100 else "OK") for d in range(1, 101)]
    client = [("orders", "CLIENT", t, 500.0, "ERROR")]
    spans = spark.createDataFrame(
        rows + client, ["service", "kind", "start_ts", "duration_ms", "status_code"]
    )
    out = red_metrics(spans).collect()
    assert len(out) == 1
    r = out[0]
    assert r.request_count == 100
    assert r.error_count == 1
    assert abs(r.error_rate - 0.01) < 1e-9
    assert r.p50_ms == 50.0
    assert r.p99_ms == 99.0
