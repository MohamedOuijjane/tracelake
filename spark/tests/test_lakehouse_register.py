"""Fail-closed policy and metadata-only orchestration for canonical registration."""

import sys
from unittest.mock import MagicMock

import pytest
from jobs import lakehouse_register as registration


@pytest.fixture
def properties():
    table = registration.TABLES[0]
    return {
        "hoodie.table.name": table.name,
        "hoodie.table.type": table.kind,
        "hoodie.table.version": "6",
        "hoodie.timeline.layout.version": "1",
        "hoodie.table.recordkey.fields": table.keys,
        "hoodie.table.partition.fields": "date",
    }


@pytest.mark.parametrize(
    "field,value",
    [
        ("hoodie.table.version", "8"),
        ("hoodie.table.version", "5"),
        ("hoodie.timeline.layout.version", "2"),
        ("hoodie.table.type", "COPY_ON_WRITE"),
        ("hoodie.table.name", "other"),
        ("hoodie.table.recordkey.fields", "span_id"),
        ("hoodie.table.partition.fields", "other"),
        ("hoodie.table.version", None),
    ],
)
def test_incompatible_properties_fail_closed(properties, field, value):
    properties[field] = value
    with pytest.raises(ValueError, match="refusing registration"):
        registration.validate_properties(registration.TABLES[0], properties)


def test_valid_existing_format_is_accepted_without_changing_properties(properties):
    before = dict(properties)
    registration.validate_properties(registration.TABLES[0], properties)
    assert properties == before


@pytest.fixture
def existing():
    table = registration.TABLES[0]
    return {
        "location": table.path,
        "type": "EXTERNAL_TABLE",
        "input_format": registration.INPUT_FORMAT,
        "schema": {"trace_id": "string", "date": "string"},
        "partition_keys": [("date", "string")],
        "partitions": {("2026-12-03",): table.path + "/date=2026-12-03"},
    }


def test_repeat_matches_and_missing_partition_can_be_added(existing):
    table = registration.TABLES[0]
    desired = registration.partition_locations(table, ["date=2026-12-03", "date=2026-12-04"])
    registration.validate_catalog(table, existing, existing["schema"], desired)
    with pytest.raises(ValueError, match="Incomplete"):
        registration.validate_catalog(table, existing, existing["schema"], desired, complete=True)
    existing["partitions"] = desired
    registration.validate_catalog(table, existing, existing["schema"], desired, complete=True)


@pytest.mark.parametrize(
    "field,value",
    [
        ("location", "s3a://silver/other"),
        ("type", "MANAGED_TABLE"),
        ("input_format", "org.apache.hudi.hadoop.realtime.HoodieParquetRealtimeInputFormat"),
        ("partition_keys", [("other", "string")]),
        ("schema", {"date": "int"}),
        ("partitions", {("2026-12-03",): "s3a://silver/other/date=2026-12-03"}),
        ("partitions", {("2026-11-01",): "s3a://silver/spans/date=2026-11-01"}),
    ],
)
def test_existing_conflicts_are_rejected_instead_of_recreating(existing, field, value):
    table = registration.TABLES[0]
    schema, partitions = existing["schema"], existing["partitions"]
    existing[field] = value
    with pytest.raises(ValueError, match="Conflicting"):
        registration.validate_catalog(table, existing, schema, partitions)


@pytest.mark.parametrize(
    "paths",
    [[], ["date=invalid"], ["date=20261203"], ["other=2026-12-03"], ["date=2026-12-03/nested"]],
)
def test_partition_paths_are_strictly_canonical(paths):
    with pytest.raises(ValueError):
        registration.partition_locations(registration.TABLES[0], paths)


def test_apply_requires_operator_acknowledgement_before_starting_spark(monkeypatch):
    spark = MagicMock()
    monkeypatch.setattr(registration, "get_spark", spark)
    monkeypatch.setattr(sys, "argv", ["lakehouse_register", "--apply"])
    with pytest.raises(SystemExit):
        registration.main()
    spark.assert_not_called()


def test_all_tables_preflight_before_any_sync(monkeypatch):
    spark = MagicMock()
    jvm = spark.sparkContext._jvm
    protection = jvm.java.lang.Class.forName.return_value.getProtectionDomain.return_value
    code = protection.getCodeSource.return_value
    code.getLocation.return_value.getPath.return_value = "/deps/hudi-spark3.5-bundle_2.12-1.0.2.jar"
    inspect = MagicMock(
        side_effect=[MagicMock(), MagicMock(), ValueError("last table incompatible")]
    )
    monkeypatch.setattr(registration, "inspect_table", inspect)
    with pytest.raises(ValueError, match="last table incompatible"):
        registration.register(spark, apply=True)
    assert inspect.call_count == 3
    spark.sparkContext._jsc.hadoopConfiguration.return_value.set.assert_called_once_with(
        "hive.metastore.uris", registration.METASTORE
    )
    jvm.org.apache.hudi.hive.HiveSyncTool.assert_not_called()
    jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient.return_value.close.assert_called_once()


def test_unpinned_runtime_is_rejected_before_opening_hive():
    spark = MagicMock()
    with pytest.raises(ValueError, match="pinned Hudi 1.0.2"):
        registration.register(spark)
    spark.sparkContext._jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient.assert_not_called()


@pytest.mark.parametrize("completed", [True, False])
def test_only_logical_pending_instants_block_registration(completed):
    meta = MagicMock()
    iterator = (
        meta.getActiveTimeline.return_value.getInstantsAsStream.return_value.iterator.return_value
    )
    iterator.hasNext.side_effect = [True, False]
    iterator.next.return_value.isCompleted.return_value = completed
    if completed:
        registration.validate_idle(meta, registration.TABLES[0])
    else:
        with pytest.raises(ValueError, match="Pending active Hudi instant"):
            registration.validate_idle(meta, registration.TABLES[0])
