"""Exercise existing transformations and Hive registration on isolated table paths.

Run initial, update, repeat, compact in order with the same LAKEHOUSE_RUN_ID.
The target metastore must be disposable: canonical silver/gold names are used.
"""

import argparse
import json
import os

from jobs.gold_red_metrics import HUDI_OPTIONS as GOLD_OPTIONS
from jobs.gold_red_metrics import red_metrics
from jobs.silver_service_calls import HUDI_OPTIONS as CALL_OPTIONS
from jobs.silver_service_calls import service_calls
from jobs.silver_spans import (
    HUDI_OPTIONS as SPAN_OPTIONS,
)
from jobs.silver_spans import (
    deduplicate_spans,
    flatten_spans,
    split_valid,
)

from common.hudi import hive_sync_options, trino_table_options
from common.spark_session import get_spark

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("phase", choices=["initial", "update", "repeat", "compact", "finish"])
args = parser.parse_args()
run_id = os.environ["LAKEHOUSE_RUN_ID"]
assert run_id.replace("_", "").isalnum(), "Use an alphanumeric run identifier"
uri = os.environ["HIVE_METASTORE_URI"]
spark = get_spark(
    "lakehouse-integration",
    master="local[2]",
    include_packages=False,
    extra_conf={"spark.ui.enabled": "false", "spark.sql.shuffle.partitions": "2"},
)
spark.sparkContext.setLogLevel("WARN")


def path(db, table):
    return f"s3a://{db}/lakehouse_test_{run_id}/{table}"


def write(frame, db, options):
    table = options["hoodie.table.name"]
    output = path(db, table)
    opts = {
        **options,
        **trino_table_options(spark, output, uri),
        **hive_sync_options(uri, db, table, read_optimized=db == "silver"),
        "hoodie.metadata.enable": "false",
        "hoodie.upsert.shuffle.parallelism": "2",
        "hoodie.insert.shuffle.parallelism": "2",
    }
    frame.write.format("hudi").options(**opts).mode("append").save(output)
    actual = spark.read.format("hudi").load(output).count()
    print("SNAPSHOT_ROWS", db, table, actual, flush=True)
    return actual


def payload(trace, span, parent, service, kind, start, duration):
    return json.dumps(
        {
            "resourceSpans": [
                {
                    "resource": {
                        "attributes": [{"key": "service.name", "value": {"stringValue": service}}]
                    },
                    "scopeSpans": [
                        {
                            "spans": [
                                {
                                    "traceId": trace,
                                    "spanId": span,
                                    "parentSpanId": parent,
                                    "name": "POST /test",
                                    "kind": kind,
                                    "startTimeUnixNano": str(start),
                                    "endTimeUnixNano": str(start + duration * 1000000),
                                    "attributes": [],
                                    "status": {"code": 1},
                                }
                            ]
                        }
                    ],
                }
            ]
        }
    )


def run_phase(phase):
    if phase == "compact":
        for table in ("spans", "service_calls"):
            output = path("silver", table)
            version_options = "hoodie.write.table.version=6,hoodie.write.auto.upgrade=false"
            schedule_options = "hoodie.compact.inline.max.delta.commits=1," + version_options
            spark.sql(
                f"CALL run_compaction(op => 'schedule', path => '{output}', "
                f"options => '{schedule_options}')"
            ).show()
            spark.sql(
                f"CALL run_compaction(op => 'run', path => '{output}', "
                f"options => '{version_options}')"
            ).show()
            print("COMPACTION_DONE", table, flush=True)
    else:
        duration = 100 if phase == "initial" else 200
        days = 1 if phase == "initial" else 2
        rows = []
        for day in range(days):
            start = 1796256000000000000 + day * 86400000000000
            rows.extend(
                [
                    (payload(f"trace{day}", "client", "", "orders", 3, start, duration),),
                    (
                        payload(
                            f"trace{day}", "server", "client", "payments", 2, start, duration - 20
                        ),
                    ),
                ]
            )
        valid, quarantine = split_valid(flatten_spans(spark.createDataFrame(rows, ["payload"])))
        assert quarantine.count() == 0
        spans = deduplicate_spans(valid)
        assert write(spans, "silver", SPAN_OPTIONS) == days * 2
        assert write(service_calls(spans), "silver", CALL_OPTIONS) == days
        assert write(red_metrics(spans), "gold", GOLD_OPTIONS) == days

    for table in ("spans", "service_calls"):
        output = path("silver", table)
        snapshot = spark.read.format("hudi").load(output)
        ro = (
            spark.read.format("hudi")
            .option("hoodie.datasource.query.type", "read_optimized")
            .load(output)
        )
        key = "client" if table == "spans" else "server"
        snap_value = (
            snapshot.where(f"trace_id = 'trace0' AND span_id = '{key}'").first().duration_ms
        )
        ro_value = ro.where(f"trace_id = 'trace0' AND span_id = '{key}'").first().duration_ms
        print(
            "VISIBILITY",
            phase,
            table,
            "snapshot",
            snap_value,
            "read_optimized",
            ro_value,
            flush=True,
        )
        assert snap_value == (100 if phase == "initial" else 200)
        if phase in ("initial", "compact"):
            assert ro_value == snap_value
    print("PHASE_PASSED", phase, flush=True)


if args.phase == "finish":
    for phase in ("repeat", "compact"):
        run_phase(phase)
else:
    run_phase(args.phase)
spark.stop()
