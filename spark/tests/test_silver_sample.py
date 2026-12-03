"""Silver and Gold on real collector output: kafka/samples/otel-traces-sample.jsonl."""

import json
import re
from pathlib import Path

import pytest

from jobs.gold_red_metrics import red_metrics
from jobs.silver_spans import deduplicate_spans, flatten_spans, split_valid

ROOT = Path(__file__).resolve().parents[2]
SAMPLE = ROOT / "kafka" / "samples" / "otel-traces-sample.jsonl"
CONTRACT = json.loads((ROOT / "contracts" / "span.avsc").read_text())
SERVICES = {"gateway", "orders", "restaurants", "payments", "delivery"}


def _raw_spans():
    """Every span of the sample, parsed with plain json, as (service, span)."""
    for line in SAMPLE.read_text().splitlines():
        for rs in json.loads(line)["resourceSpans"]:
            attrs = {a["key"]: a["value"] for a in rs["resource"]["attributes"]}
            for ss in rs["scopeSpans"]:
                for span in ss["spans"]:
                    yield attrs["service.name"]["stringValue"], span


@pytest.fixture(scope="module")
def silver(spark):
    bronze = spark.createDataFrame(
        [(line,) for line in SAMPLE.read_text().splitlines()], ["payload"]
    )
    return flatten_spans(bronze).cache()


def test_every_sample_span_reaches_silver(silver):
    raw = list(_raw_spans())
    valid, quarantine = split_valid(silver)
    assert silver.count() == len(raw)
    assert quarantine.count() == 0
    assert deduplicate_spans(valid).count() == len({(s["traceId"], s["spanId"]) for _, s in raw})


def test_sample_spans_match_the_contract(silver):
    fields = {f["name"]: f for f in CONTRACT["fields"]}
    enum = {name: set(fields[name]["type"]["symbols"]) for name in ("status_code", "kind")}
    rows = silver.collect()
    assert set(fields) <= set(silver.columns)
    for row in rows:
        assert re.fullmatch(r"[0-9a-f]{32}", row.trace_id)
        assert re.fullmatch(r"[0-9a-f]{16}", row.span_id)
        assert row.parent_span_id is None or re.fullmatch(r"[0-9a-f]{16}", row.parent_span_id)
        assert row.service in SERVICES
        assert row.operation
        assert row.start_ts is not None
        assert row.duration_ms >= 0
        assert row.status_code in enum["status_code"]
        assert row.kind in enum["kind"]
        assert all(isinstance(v, str) for v in row.attributes.values() if v is not None)


def test_sample_has_all_services_and_kinds(silver):
    assert {r.service for r in silver.select("service").distinct().collect()} == SERVICES
    kinds = {r.kind: r["count"] for r in silver.groupBy("kind").count().collect()}
    assert kinds.keys() >= {"SERVER", "CLIENT"}
    raw_kinds = [span.get("kind") for _, span in _raw_spans()]
    assert kinds["SERVER"] == raw_kinds.count(2)
    assert kinds["CLIENT"] == raw_kinds.count(3)


def test_gold_counts_server_spans_only(silver):
    red = red_metrics(silver).collect()
    server = silver.where("kind = 'SERVER'").count()
    assert sum(r.request_count for r in red) == server
    assert len({(r.service, r.minute) for r in red}) == len(red)
    assert all(r.p50_ms <= r.p95_ms <= r.p99_ms for r in red)
